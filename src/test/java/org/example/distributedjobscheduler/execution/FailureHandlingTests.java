package org.example.distributedjobscheduler.execution;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.example.distributedjobscheduler.IntegrationTest;
import org.example.distributedjobscheduler.job.Job;
import org.example.distributedjobscheduler.job.JobRepository;
import org.example.distributedjobscheduler.job.JobStatus;
import org.example.distributedjobscheduler.job.NewJob;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import tools.jackson.databind.json.JsonMapper;

@IntegrationTest
class FailureHandlingTests {

    private static final Duration LEASE = Duration.ofSeconds(1);
    private static final Duration RETRY_BASE = Duration.ofMillis(200);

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
    void retriesWithGrowingDelayUntilItSucceeds() {
        AtomicInteger runs = new AtomicInteger();
        startWorker(context -> {
            if (runs.incrementAndGet() < 3) {
                throw new IllegalStateException("not yet");
            }
        });

        UUID id = createJob(5, 60);
        awaitStatus(id, JobStatus.SUCCEEDED);

        assertThat(job(id).attempts()).isEqualTo(3);
        List<JobExecution> history = executions.findByJobId(id);
        assertThat(history).extracting(JobExecution::status)
                .containsExactly(ExecutionStatus.FAILED, ExecutionStatus.FAILED, ExecutionStatus.SUCCEEDED);
        assertThat(pause(history, 0)).isGreaterThanOrEqualTo(RETRY_BASE.dividedBy(2));
        assertThat(pause(history, 1)).isGreaterThanOrEqualTo(RETRY_BASE);
    }

    @Test
    void jobOutOfAttemptsIsDeadAndCanBeReplayed() {
        AtomicBoolean broken = new AtomicBoolean(true);
        startWorker(context -> {
            if (broken.get()) {
                throw new IllegalStateException("broken");
            }
        });
        UUID id = createJob(2, 60);
        awaitStatus(id, JobStatus.DEAD);
        assertThat(executions.findByJobId(id)).hasSize(2);
        assertThat(mvc.get().uri("/jobs?status=DEAD")).hasStatusOk().bodyText().contains(id.toString());

        broken.set(false);
        assertThat(mvc.post().uri("/jobs/{id}/replay", id)).hasStatusOk();
        awaitStatus(id, JobStatus.SUCCEEDED);

        assertThat(job(id).attempts()).isEqualTo(1);
        assertThat(executions.findByJobId(id)).hasSize(3);
        assertThat(mvc.post().uri("/jobs/{id}/replay", id)).hasStatus(409);
        assertThat(mvc.post().uri("/jobs/{id}/replay", UUID.randomUUID())).hasStatus(404);
    }

    @Test
    void permanentFailureIsNotRetried() {
        startWorker(context -> {
            throw new PermanentFailureException("pointless");
        });

        UUID id = createJob(5, 60);
        awaitStatus(id, JobStatus.DEAD);

        assertThat(executions.findByJobId(id)).singleElement().satisfies(execution -> {
            assertThat(execution.status()).isEqualTo(ExecutionStatus.FAILED);
            assertThat(execution.error()).contains("pointless");
        });
    }

    @Test
    void timedOutAttemptIsInterruptedAndRetried() {
        AtomicInteger runs = new AtomicInteger();
        startWorker(context -> {
            if (runs.incrementAndGet() == 1) {
                Thread.sleep(30_000);
            }
        });

        UUID id = createJob(2, 1);
        awaitStatus(id, JobStatus.SUCCEEDED);

        List<JobExecution> history = executions.findByJobId(id);
        assertThat(history).extracting(JobExecution::status)
                .containsExactly(ExecutionStatus.TIMED_OUT, ExecutionStatus.SUCCEEDED);
        assertThat(history.getFirst().error()).startsWith("Timed out after 1 s");
    }

    @Test
    void handlerIgnoringItsTimeoutLosesTheJob() {
        AtomicInteger runs = new AtomicInteger();
        AtomicBoolean release = new AtomicBoolean();
        startWorker(context -> {
            if (runs.incrementAndGet() == 1) {
                while (!release.get()) {
                    Thread.onSpinWait();
                }
            }
        });

        UUID id = createJob(2, 1);
        try {
            awaitStatus(id, JobStatus.SUCCEEDED);
        } finally {
            release.set(true);
        }
        started.getFirst().stop();

        assertThat(executions.findByJobId(id)).extracting(JobExecution::status)
                .containsExactly(ExecutionStatus.LOST, ExecutionStatus.SUCCEEDED);
    }

    @Test
    void cancelledPendingJobNeverRuns() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        UUID id = createJob(5, 60);

        assertThat(mvc.post().uri("/jobs/{id}/cancel", id)).hasStatusOk();
        assertThat(mvc.post().uri("/jobs/{id}/cancel", id)).hasStatusOk();
        startWorker(context -> runs.incrementAndGet());
        awaitStatus(createJob(5, 60), JobStatus.SUCCEEDED);

        assertThat(job(id).status()).isEqualTo(JobStatus.CANCELLED);
        assertThat(runs).hasValue(1);
    }

    @Test
    void cancelInterruptsRunningJobWithoutRetry() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        startWorker(context -> {
            running.countDown();
            Thread.sleep(30_000);
        });
        UUID id = createJob(5, 60);
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();

        assertThat(mvc.post().uri("/jobs/{id}/cancel", id)).hasStatus(202);
        awaitStatus(id, JobStatus.CANCELLED);

        assertThat(executions.findByJobId(id)).singleElement()
                .extracting(JobExecution::status).isEqualTo(ExecutionStatus.CANCELLED);
    }

    @Test
    void onlyUnfinishedJobsCanBeCancelled() {
        startWorker(context -> {
        });
        UUID id = createJob(5, 60);
        awaitStatus(id, JobStatus.SUCCEEDED);

        assertThat(mvc.post().uri("/jobs/{id}/cancel", id)).hasStatus(409);
        assertThat(mvc.post().uri("/jobs/{id}/cancel", UUID.randomUUID())).hasStatus(404);
    }

    @Test
    void failureAfterCancelRequestIsNotRetried() {
        UUID id = createJob(5, 60);
        ClaimedJob claim = claim(Duration.ofMinutes(1));
        jobs.cancel(id);

        assertThat(executions.finish(claim, ExecutionStatus.FAILED, "failed", Duration.ZERO))
                .contains(JobStatus.CANCELLED);
    }

    @Test
    void jobThatKeepsCrashingItsNodeEndsDead() {
        UUID id = createJob(2, 60);

        claim(Duration.ZERO);
        awaitRecovered(id);
        assertThat(job(id).status()).isEqualTo(JobStatus.PENDING);
        claim(Duration.ZERO);
        awaitRecovered(id);

        assertThat(job(id).status()).isEqualTo(JobStatus.DEAD);
        assertThat(executions.findByJobId(id)).extracting(JobExecution::status)
                .containsExactly(ExecutionStatus.LOST, ExecutionStatus.LOST);
    }

    @Test
    void cancelledJobOfDeadNodeIsNotRunAgain() {
        UUID id = createJob(5, 60);
        claim(Duration.ofMillis(500));
        jobs.cancel(id);
        awaitRecovered(id);

        assertThat(job(id).status()).isEqualTo(JobStatus.CANCELLED);
    }

    @Test
    void repeatedRequestStillMatchesAfterARetry() {
        String request = "{\"type\":\"flaky\",\"runAt\":\"2020-01-01T00:00:00Z\"}";
        assertThat(submit(request)).isEqualTo(201);
        ClaimedJob claim = executions.claim("node", Set.of("flaky"), Set.of(), 1, LEASE).getFirst();
        executions.finish(claim, ExecutionStatus.FAILED, "failed", Duration.ofHours(1));

        assertThat(submit(request)).isEqualTo(200);
        assertThat(job(claim.jobId()).nextAttemptAt()).isAfter(Instant.now().plus(Duration.ofMinutes(50)));
        assertThat(executions.claim("node", Set.of("flaky"), Set.of(), 1, LEASE)).isEmpty();
    }

    @Test
    void retryDelayDoublesUpToTheMaximum() {
        WorkerProperties properties = properties(Duration.ofSeconds(4), Duration.ofSeconds(60));
        for (int i = 0; i < 200; i++) {
            assertThat(properties.retryDelay(1)).isBetween(Duration.ofSeconds(2), Duration.ofSeconds(4));
            assertThat(properties.retryDelay(3)).isBetween(Duration.ofSeconds(8), Duration.ofSeconds(16));
            assertThat(properties.retryDelay(100)).isBetween(Duration.ofSeconds(30), Duration.ofSeconds(60));
        }
    }

    private interface Action {
        void run(JobContext context) throws Exception;
    }

    private void startWorker(Action action) {
        JobHandler handler = new JobHandler() {
            @Override
            public String type() {
                return "work";
            }

            @Override
            public void handle(JobContext context) throws Exception {
                action.run(context);
            }
        };
        JobWorker worker = new JobWorker(executions, nodes, new JobHandlerRegistry(List.of(handler)),
                properties(RETRY_BASE, Duration.ofSeconds(1)), json,
                new JobMetrics(new SimpleMeterRegistry()));
        started.add(worker);
        worker.start();
    }

    private static WorkerProperties properties(Duration retryBase, Duration retryMax) {
        return new WorkerProperties(2, Set.of(), Duration.ofMillis(50), LEASE, Duration.ofSeconds(5), retryBase, retryMax);
    }

    private UUID createJob(int maxAttempts, int timeoutSeconds) {
        return jobs.insert(new NewJob("work", "{}", null, maxAttempts, timeoutSeconds, NewJob.DEFAULT_QUEUE, NewJob.DEFAULT_PRIORITY, null)).orElseThrow().id();
    }

    private int submit(String request) {
        return mvc.post().uri("/jobs").contentType(MediaType.APPLICATION_JSON).content(request)
                .header("Idempotency-Key", "retried").exchange().getResponse().getStatus();
    }

    /** Claims the only due job for a node that will never report back. */
    private ClaimedJob claim(Duration lease) {
        return executions.claim("dead-node", Set.of("work"), Set.of(), 1, lease).getFirst();
    }

    private void awaitRecovered(UUID id) {
        await().atMost(Duration.ofSeconds(5)).until(() -> {
            executions.recoverExpired();
            return job(id).status() != JobStatus.RUNNING;
        });
    }

    private static Duration pause(List<JobExecution> history, int index) {
        return Duration.between(history.get(index).finishedAt(), history.get(index + 1).startedAt());
    }

    private Job job(UUID id) {
        return jobs.findById(id).orElseThrow();
    }

    private void awaitStatus(UUID id, JobStatus status) {
        await().atMost(Duration.ofSeconds(15)).until(() -> job(id).status() == status);
    }

}
