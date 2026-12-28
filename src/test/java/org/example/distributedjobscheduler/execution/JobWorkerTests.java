package org.example.distributedjobscheduler.execution;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.example.distributedjobscheduler.IntegrationTest;
import org.example.distributedjobscheduler.job.Job;
import org.example.distributedjobscheduler.job.JobRepository;
import org.example.distributedjobscheduler.job.JobStatus;
import org.example.distributedjobscheduler.job.NewJob;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import tools.jackson.databind.json.JsonMapper;

/** Most tests start their own workers, with job types the application's own worker does not handle. */
@IntegrationTest
class JobWorkerTests {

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
    void clearJobs() {
        jdbc.sql("DELETE FROM jobs").update();
    }

    @AfterEach
    void stopWorkers() {
        started.forEach(JobWorker::stop);
    }

    @Test
    void twoNodesRunEachOfThousandJobsOnce() {
        jdbc.sql("INSERT INTO jobs (id, type) SELECT gen_random_uuid(), 'count' FROM generate_series(1, 1000)").update();
        Map<UUID, AtomicInteger> runs = new ConcurrentHashMap<>();
        JobHandler handler = handler("count", context -> {
            runs.computeIfAbsent(context.jobId(), id -> new AtomicInteger()).incrementAndGet();
            Thread.sleep(5);
        });

        JobWorker first = startWorker(10, handler);
        JobWorker second = startWorker(10, handler);

        await().atMost(Duration.ofSeconds(30)).until(() -> count("jobs WHERE status = 'SUCCEEDED'") == 1000);
        assertThat(runs).hasSize(1000);
        assertThat(runs.values()).allMatch(count -> count.get() == 1);
        assertThat(count("job_executions")).isEqualTo(1000);
        assertThat(count("job_executions WHERE status = 'SUCCEEDED' AND finished_at IS NOT NULL")).isEqualTo(1000);
        assertThat(jdbc.sql("SELECT DISTINCT node_id FROM job_executions").query(String.class).list())
                .containsExactlyInAnyOrder(first.nodeId(), second.nodeId());
    }

    @Test
    void failedJobRecordsErrorAndWorkerContinues() {
        startWorker(1, handler("fail", context -> {
            throw new IllegalStateException("bad\u0000 thing");
        }), handler("ok", context -> {
        }));

        UUID failing = createJob("fail", null);
        awaitStatus(failing, JobStatus.DEAD);
        UUID working = createJob("ok", null);
        awaitStatus(working, JobStatus.SUCCEEDED);

        assertThat(executions.findByJobId(failing)).singleElement().satisfies(execution -> {
            assertThat(execution.status()).isEqualTo(ExecutionStatus.FAILED);
            assertThat(execution.error()).isEqualTo("java.lang.IllegalStateException: bad thing");
            assertThat(execution.finishedAt()).isNotNull();
        });
    }

    @Test
    void handlerGetsPayloadAndLoggingIds() {
        Map<String, String> seen = new ConcurrentHashMap<>();
        startWorker(1, handler("inspect", context -> {
            seen.put("payload", context.payload().get("n").asString());
            seen.put("jobId", MDC.get("jobId"));
            seen.put("executionId", MDC.get("executionId"));
        }));

        UUID id = jobs.insert(new NewJob("inspect", "{\"n\":7}", null, 1, 60, NewJob.DEFAULT_QUEUE, NewJob.DEFAULT_PRIORITY, null)).orElseThrow().id();
        awaitStatus(id, JobStatus.SUCCEEDED);

        assertThat(seen).containsEntry("payload", "7").containsEntry("jobId", id.toString())
                .containsEntry("executionId", executions.findByJobId(id).getFirst().id().toString());
    }

    @Test
    void leavesFutureJobsAndUnknownTypesPending() {
        startWorker(2, handler("known", context -> {
        }));
        UUID future = createJob("known", Instant.now().plus(Duration.ofHours(1)));
        UUID unknown = createJob("no-such-handler", null);
        UUID soon = createJob("known", Instant.now().plus(Duration.ofSeconds(1)));

        awaitStatus(soon, JobStatus.SUCCEEDED);

        assertThat(status(future)).isEqualTo(JobStatus.PENDING);
        assertThat(status(unknown)).isEqualTo(JobStatus.PENDING);
        Job ran = jobs.findById(soon).orElseThrow();
        assertThat(executions.findByJobId(soon).getFirst().startedAt()).isAfterOrEqualTo(ran.runAt());
    }

    @Test
    void neverRunsMoreJobsThanItsConcurrency() {
        AtomicInteger current = new AtomicInteger();
        AtomicInteger highest = new AtomicInteger();
        AtomicInteger claimedAhead = new AtomicInteger();
        for (int i = 0; i < 30; i++) {
            createJob("slow", null);
        }
        startWorker(3, handler("slow", context -> {
            highest.accumulateAndGet(current.incrementAndGet(), Math::max);
            claimedAhead.accumulateAndGet(count("jobs WHERE status = 'RUNNING'"), Math::max);
            Thread.sleep(20);
            current.decrementAndGet();
        }));

        await().atMost(Duration.ofSeconds(15)).until(() -> count("jobs WHERE status = 'SUCCEEDED'") == 30);

        assertThat(highest).hasValue(3);
        assertThat(claimedAhead.get()).isLessThanOrEqualTo(3);
    }

    @Test
    void stopWaitsForRunningJob() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        JobWorker worker = startWorker(1, handler("slow", context -> {
            running.countDown();
            Thread.sleep(500);
        }));
        UUID id = createJob("slow", null);
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();
        UUID waiting = createJob("slow", null);

        worker.stop();

        assertThat(status(id)).isEqualTo(JobStatus.SUCCEEDED);
        assertThat(status(waiting)).isEqualTo(JobStatus.PENDING);
    }

    @Test
    void rejectsTwoHandlersForOneType() {
        JobHandler handler = handler("same", context -> {
        });

        assertThatThrownBy(() -> new JobHandlerRegistry(List.of(handler, handler)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("'same'");
    }

    @Test
    void applicationRunsJobAndServesItsHistory() {
        UUID id = createJob("log", null);

        awaitStatus(id, JobStatus.SUCCEEDED);

        assertThat(mvc.get().uri("/jobs/{id}/executions", id)).hasStatusOk().bodyJson()
                .hasPathSatisfying("$.length()", length -> assertThat(length).isEqualTo(1))
                .hasPathSatisfying("$[0].status", status -> assertThat(status).isEqualTo("SUCCEEDED"));
        assertThat(mvc.get().uri("/jobs/{id}/executions", UUID.randomUUID())).hasStatus(404);
    }

    private JobWorker startWorker(int concurrency, JobHandler... handlers) {
        JobWorker worker = new JobWorker(executions, nodes, new JobHandlerRegistry(List.of(handlers)),
                new WorkerProperties(concurrency, Set.of(), Duration.ofMillis(50), Duration.ofSeconds(30), Duration.ofSeconds(20),
                        Duration.ofMillis(100), Duration.ofSeconds(1)), json,
                new JobMetrics(new SimpleMeterRegistry()));
        started.add(worker);
        worker.start();
        return worker;
    }

    private UUID createJob(String type, Instant runAt) {
        return jobs.insert(new NewJob(type, "{}", runAt, 1, 60, NewJob.DEFAULT_QUEUE, NewJob.DEFAULT_PRIORITY, null)).orElseThrow().id();
    }

    private JobStatus status(UUID id) {
        return jobs.findById(id).orElseThrow().status();
    }

    private void awaitStatus(UUID id, JobStatus status) {
        await().atMost(Duration.ofSeconds(10)).until(() -> status(id) == status);
    }

    private int count(String from) {
        return jdbc.sql("SELECT count(*) FROM " + from).query(Integer.class).single();
    }

    private interface Action {
        void run(JobContext context) throws Exception;
    }

    private static JobHandler handler(String type, Action action) {
        return new JobHandler() {
            @Override
            public String type() {
                return type;
            }

            @Override
            public void handle(JobContext context) throws Exception {
                action.run(context);
            }
        };
    }

}
