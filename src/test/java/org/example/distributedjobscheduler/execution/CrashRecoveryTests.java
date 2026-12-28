package org.example.distributedjobscheduler.execution;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.example.distributedjobscheduler.IntegrationTest;
import org.example.distributedjobscheduler.execution.ActiveJob.Interruption;
import org.example.distributedjobscheduler.job.JobRepository;
import org.example.distributedjobscheduler.job.JobStatus;
import org.example.distributedjobscheduler.job.NewJob;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import tools.jackson.databind.json.JsonMapper;

@IntegrationTest
class CrashRecoveryTests {

    private static final Duration LEASE = Duration.ofSeconds(1);

    @Autowired
    JobRepository jobs;

    @Autowired
    ExecutionRepository executions;

    @Autowired
    NodeRepository nodes;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    JsonMapper json;

    @Autowired
    MockMvcTester mvc;

    private final List<JobWorker> started = new ArrayList<>();

    @BeforeEach
    void clear() {
        jdbc.sql("DELETE FROM jobs").update();
    }

    @AfterEach
    void stopWorkers() {
        started.forEach(JobWorker::stop);
    }

    @Test
    void anotherNodeFinishesJobOfDeadNodeAndLateResultIsRejected() {
        UUID id = createJob();
        // A node that claims a job and is never heard from again.
        ClaimedJob deadClaim = executions.claim("dead-node", Set.of("work"), Set.of(), 1, LEASE).getFirst();
        List<Long> tokens = new CopyOnWriteArrayList<>();

        JobWorker survivor = startWorker(Duration.ofSeconds(5), context -> tokens.add(context.fencingToken()));
        awaitStatus(id, JobStatus.SUCCEEDED);

        assertThat(executions.finish(deadClaim, ExecutionStatus.FAILED, "late", Duration.ZERO)).isEmpty();
        assertThat(executions.renewLeases(List.of(deadClaim), LEASE)).isEmpty();
        assertThat(status(id)).isEqualTo(JobStatus.SUCCEEDED);
        assertThat(tokens).containsExactly(deadClaim.fencingToken() + 1);
        List<JobExecution> history = executions.findByJobId(id);
        assertThat(history).extracting(JobExecution::status)
                .containsExactly(ExecutionStatus.LOST, ExecutionStatus.SUCCEEDED);
        assertThat(history).extracting(JobExecution::nodeId).containsExactly("dead-node", survivor.nodeId());
    }

    @Test
    void lateResultIsRejectedWhileNewOwnerIsStillRunning() {
        UUID id = createJob();
        ClaimedJob oldClaim = executions.claim("old", Set.of("work"), Set.of(), 1, Duration.ZERO).getFirst();
        await().atMost(Duration.ofSeconds(5)).until(() -> {
            executions.recoverExpired();
            return status(id) == JobStatus.PENDING;
        });
        ClaimedJob newClaim = executions.claim("new", Set.of("work"), Set.of(), 1, Duration.ofMinutes(1)).getFirst();

        assertThat(executions.finish(oldClaim, ExecutionStatus.SUCCEEDED, null, Duration.ZERO)).isEmpty();
        assertThat(status(id)).isEqualTo(JobStatus.RUNNING);
        assertThat(executions.finish(newClaim, ExecutionStatus.SUCCEEDED, null, Duration.ZERO))
                .contains(JobStatus.SUCCEEDED);
        assertThat(status(id)).isEqualTo(JobStatus.SUCCEEDED);
    }

    @Test
    void jobLongerThanItsLeaseRunsOnce() {
        AtomicInteger runs = new AtomicInteger();
        Handler slow = context -> {
            runs.incrementAndGet();
            Thread.sleep(LEASE.multipliedBy(3));
        };
        startWorker(Duration.ofSeconds(5), slow);
        startWorker(Duration.ofSeconds(5), slow);

        UUID id = createJob();
        awaitStatus(id, JobStatus.SUCCEEDED);

        assertThat(runs).hasValue(1);
        assertThat(executions.findByJobId(id)).hasSize(1);
    }

    @Test
    void nodeThatLostItsJobInterruptsTheHandler() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        startWorker(Duration.ofSeconds(5), context -> {
            running.countDown();
            try {
                Thread.sleep(20_000);
            } catch (InterruptedException e) {
                interrupted.countDown();
                throw e;
            }
        });
        UUID id = createJob();
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();

        // What a claim by another node does to the row.
        jdbc.sql("""
                UPDATE jobs SET fencing_token = fencing_token + 1, lease_expires_at = now() + interval '1 minute'
                WHERE id = :id""").param("id", id).update();

        assertThat(interrupted.await(5, TimeUnit.SECONDS)).isTrue();
        started.getFirst().stop();
        assertThat(status(id)).isEqualTo(JobStatus.RUNNING);
    }

    @Test
    void stopPutsUnfinishedJobBackInTheQueue() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        JobWorker worker = startWorker(Duration.ofMillis(100), context -> {
            running.countDown();
            Thread.sleep(20_000);
        });
        UUID id = createJob();
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();

        worker.stop();

        assertThat(status(id)).isEqualTo(JobStatus.PENDING);
        assertThat(jobs.findById(id).orElseThrow().attempts()).isZero();
        assertThat(executions.findByJobId(id)).singleElement()
                .extracting(JobExecution::status).isEqualTo(ExecutionStatus.INTERRUPTED);
        startWorker(Duration.ofSeconds(5), context -> {
        });
        awaitStatus(id, JobStatus.SUCCEEDED);
    }

    @Test
    void leaseIsRenewedWhileStopWaitsForAJob() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        AtomicInteger runs = new AtomicInteger();
        Handler slow = context -> {
            runs.incrementAndGet();
            running.countDown();
            Thread.sleep(LEASE.multipliedBy(3));
        };
        JobWorker stopping = startWorker(Duration.ofSeconds(10), slow);
        UUID id = createJob();
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();
        startWorker(Duration.ofSeconds(5), slow);

        stopping.stop();

        assertThat(status(id)).isEqualTo(JobStatus.SUCCEEDED);
        assertThat(runs).hasValue(1);
    }

    @Test
    void interruptDoesNotLeakIntoTheNextJobOfTheThread() {
        ActiveJob activeJob = new ActiveJob(new ClaimedJob(UUID.randomUUID(), UUID.randomUUID(), 1, 1, 60, Duration.ZERO, "work", "{}"), 0);
        activeJob.handlerStarts();
        assertThat(activeJob.interrupt(Interruption.TIMEOUT)).isTrue();

        assertThat(activeJob.handlerEnds()).isEqualTo(Interruption.TIMEOUT);

        assertThat(Thread.currentThread().isInterrupted()).isFalse();
        assertThat(activeJob.interrupt(Interruption.TIMEOUT)).isFalse();
        assertThat(Thread.currentThread().isInterrupted()).isFalse();
    }

    @Test
    void workerIsHealthyOnlyWhileItRuns() {
        JobWorker worker = startWorker(Duration.ofSeconds(5), context -> {
        });
        assertThat(worker.isHealthy()).isTrue();

        worker.stop();

        assertThat(worker.isHealthy()).isFalse();
    }

    @Test
    void registryShowsAliveStoppedAndDeadNodes() {
        JobWorker alive = startWorker(Duration.ofSeconds(5), context -> {
        });
        JobWorker stopped = startWorker(Duration.ofSeconds(5), context -> {
        });
        String dead = "dead-" + UUID.randomUUID();
        jdbc.sql("INSERT INTO nodes (id, last_heartbeat_at) VALUES (:id, now() - interval '1 hour')")
                .param("id", dead).update();
        await().atMost(Duration.ofSeconds(5)).until(() -> nodeStatus(stopped.nodeId()) == Node.Status.ALIVE);
        stopped.stop();

        await().atMost(Duration.ofSeconds(5)).until(() -> nodeStatus(alive.nodeId()) == Node.Status.ALIVE);
        assertThat(nodeStatus(stopped.nodeId())).isEqualTo(Node.Status.STOPPED);
        assertThat(nodeStatus(dead)).isEqualTo(Node.Status.DEAD);
        assertThat(mvc.get().uri("/nodes")).hasStatusOk().bodyText().contains(alive.nodeId(), dead);
    }

    private interface Handler {
        void handle(JobContext context) throws Exception;
    }

    private JobWorker startWorker(Duration shutdownTimeout, Handler action) {
        JobHandler handler = new JobHandler() {
            @Override
            public String type() {
                return "work";
            }

            @Override
            public void handle(JobContext context) throws Exception {
                action.handle(context);
            }
        };
        JobWorker worker = new JobWorker(executions, nodes, new JobHandlerRegistry(List.of(handler)),
                new WorkerProperties(2, Set.of(), Duration.ofMillis(50), LEASE, shutdownTimeout,
                        Duration.ofMillis(100), Duration.ofSeconds(1)), json,
                new JobMetrics(new SimpleMeterRegistry()));
        started.add(worker);
        worker.start();
        return worker;
    }

    private UUID createJob() {
        return jobs.insert(new NewJob("work", "{}", null, 5, 60, NewJob.DEFAULT_QUEUE, NewJob.DEFAULT_PRIORITY, null)).orElseThrow().id();
    }

    private JobStatus status(UUID id) {
        return jobs.findById(id).orElseThrow().status();
    }

    private Node.Status nodeStatus(String id) {
        return nodes.list(Duration.ofSeconds(30)).stream()
                .filter(node -> node.id().equals(id)).map(Node::status).findFirst().orElse(null);
    }

    private void awaitStatus(UUID id, JobStatus status) {
        await().atMost(Duration.ofSeconds(15)).until(() -> status(id) == status);
    }

}
