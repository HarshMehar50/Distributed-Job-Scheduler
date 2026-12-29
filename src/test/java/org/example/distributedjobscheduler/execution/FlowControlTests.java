package org.example.distributedjobscheduler.execution;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.example.distributedjobscheduler.IntegrationTest;
import org.example.distributedjobscheduler.job.JobRepository;
import org.example.distributedjobscheduler.job.NewJob;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

@IntegrationTest
class FlowControlTests {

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
    TransactionTemplate transaction;

    @Autowired
    MockMvcTester mvc;

    private final List<JobWorker> started = new ArrayList<>();

    @BeforeEach
    void clear() {
        jdbc.sql("DELETE FROM jobs").update();
    }

    @AfterEach
    void cleanUp() {
        started.forEach(JobWorker::stop);
        jdbc.sql("DELETE FROM concurrency_limits").update();
    }

    @Test
    void limitsHoldAcrossAllNodesTogether() {
        limit("queues", "small", 3);
        limit("types", "b", 2);
        for (int i = 0; i < 30; i++) {
            create("a", "small", 5);
            create("b", "small", 5);
            create("b", "big", 5);
            create("a", "big", 5);
        }
        Peak small = new Peak();
        Peak typeB = new Peak();
        Peak all = new Peak();
        Map<UUID, String> queues = new ConcurrentHashMap<>();
        jobs.list(null, null, "small", null, null, 200).forEach(job -> queues.put(job.id(), "small"));

        for (int node = 0; node < 3; node++) {
            Action count = context -> {
                all.enter();
                boolean inSmall = queues.containsKey(context.jobId());
                if (inSmall) {
                    small.enter();
                }
                Thread.sleep(20);
                if (inSmall) {
                    small.leave();
                }
                all.leave();
            };
            startWorker(Duration.ofMillis(50), Set.of(), handler("a", count), handler("b", context -> {
                typeB.enter();
                count.run(context);
                typeB.leave();
            }));
        }

        await().atMost(Duration.ofSeconds(30)).until(() -> countSucceeded() == 120);
        assertThat(small.highest).hasValue(3);
        assertThat(typeB.highest).hasValue(2);
        // Jobs without a limit still used the rest of the workers.
        assertThat(all.highest.get()).isGreaterThan(5);
    }

    @Test
    void fullQueueOrTypeDoesNotHoldUpJobsBehindIt() {
        limit("queues", "q", 1);
        limit("types", "blocked", 0);
        create("blocked", "q", 9);
        create("blocked", "other", 9);
        UUID first = create("ok", "q", 8);
        create("ok", "q", 7);
        UUID behind = create("ok", "other", 0);

        assertThat(claim(Set.of("ok", "blocked"), Set.of(), 2)).containsExactlyInAnyOrder(first, behind);
        assertThat(claim(Set.of("ok", "blocked"), Set.of(), 10)).isEmpty();
    }

    @Test
    void jobsBehindLongBacklogsAreFound() {
        limit("queues", "full", 2);
        // More than one round looks at, so that several are needed.
        for (int i = 0; i < 100; i++) {
            create("a", "full", 9);
            create("a", "later", 9, Instant.now().plus(Duration.ofMinutes(30)));
            create("unhandled", "other", 9);
        }
        for (int i = 0; i < 60; i++) {
            create("a", "open", 0);
        }

        List<UUID> claimed = claim(Set.of("a"), Set.of(), 50);

        assertThat(claimed).hasSize(50).doesNotHaveDuplicates();
        assertThat(claim(Set.of("a"), Set.of(), 50)).hasSize(12).doesNotContainAnyElementsOf(claimed);
    }

    @Test
    void jobsLockedByAnotherNodeAreSkipped() {
        for (int i = 0; i < 100; i++) {
            create("a", "default", 5);
        }

        transaction.executeWithoutResult(status -> {
            jdbc.sql("""
                    SELECT id FROM jobs ORDER BY next_attempt_at LIMIT 95 FOR UPDATE""").query(UUID.class).list();
            // On another connection, like another node.
            assertThat(CompletableFuture.supplyAsync(() -> claim(Set.of("a"), Set.of(), 10)).join()).hasSize(5);
        });
    }

    @Test
    void finishedJobMakesRoomAtOnce() {
        limit("queues", "single", 1);
        for (int i = 0; i < 20; i++) {
            create("a", "single", 5);
        }

        // With one job per poll this would take more than three minutes.
        startWorker(Duration.ofSeconds(10), Set.of(), handler("a", context -> {
        }));

        await().atMost(Duration.ofSeconds(8)).until(() -> countSucceeded() == 20);
    }

    @Test
    void higherPriorityGoesFirst() {
        UUID low = create("a", "default", 0);
        UUID normal = create("a", "default", 5);
        UUID high = create("a", "default", 9);

        assertThat(claim(Set.of("a"), Set.of(), 1)).containsExactly(high);
        assertThat(claim(Set.of("a"), Set.of(), 1)).containsExactly(normal);
        assertThat(claim(Set.of("a"), Set.of(), 1)).containsExactly(low);
    }

    @Test
    void longWaitBeatsPriority() {
        UUID waiting = create("a", "default", 0, Instant.now().minus(Duration.ofMinutes(46)));
        UUID urgent = create("a", "default", 9);

        assertThat(claim(Set.of("a"), Set.of(), 1)).containsExactly(waiting);
        assertThat(claim(Set.of("a"), Set.of(), 1)).containsExactly(urgent);
    }

    @Test
    void priorityDoesNotStartJobsEarly() {
        create("a", "default", 9, Instant.now().plus(Duration.ofMinutes(1)));

        assertThat(claim(Set.of("a"), Set.of(), 1)).isEmpty();
    }

    @Test
    void nodeTakesJobsOnlyFromItsQueues() {
        UUID mail = create("a", "mail", 0);
        create("a", "reports", 9);

        assertThat(claim(Set.of("a"), Set.of("mail", "unused"), 10)).containsExactly(mail);
    }

    @Test
    void limitsCanBeListedChangedAndDeleted() {
        limit("queues", "mail", 0);
        create("a", "mail", 5);
        assertThat(claim(Set.of("a"), Set.of(), 1)).isEmpty();

        limit("queues", "mail", 4);
        assertThat(claim(Set.of("a"), Set.of(), 1)).hasSize(1);
        assertThat(mvc.get().uri("/limits")).hasStatusOk().bodyJson().isStrictlyEqualTo("""
                [{"scope":"QUEUE","name":"mail","maxRunning":4,"running":1}]""");

        assertThat(mvc.delete().uri("/limits/queues/mail")).hasStatus(204);
        assertThat(mvc.delete().uri("/limits/queues/mail")).hasStatus(404);
    }

    @Test
    void invalidLimitsAreRejected() {
        assertThat(putLimit("queues", "mail", "{\"maxRunning\":-1}")).hasStatus(400);
        assertThat(putLimit("queues", "mail", "{}")).hasStatus(400);
        assertThat(putLimit("queues", "has space", "{\"maxRunning\":1}")).hasStatus(400);
        assertThat(putLimit("nodes", "mail", "{\"maxRunning\":1}")).hasStatus(404);
    }

    private static class Peak {
        final AtomicInteger current = new AtomicInteger();
        final AtomicInteger highest = new AtomicInteger();

        void enter() {
            highest.accumulateAndGet(current.incrementAndGet(), Math::max);
        }

        void leave() {
            current.decrementAndGet();
        }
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

    private void startWorker(Duration pollInterval, Set<String> queues, JobHandler... handlers) {
        JobWorker worker = new JobWorker(executions, nodes, new JobHandlerRegistry(List.of(handlers)),
                new WorkerProperties(5, queues, pollInterval, Duration.ofSeconds(30), Duration.ofSeconds(5),
                        Duration.ofMillis(100), Duration.ofSeconds(1)), json,
                new JobMetrics(new SimpleMeterRegistry()));
        started.add(worker);
        worker.start();
    }

    private List<UUID> claim(Set<String> types, Set<String> queues, int limit) {
        return executions.claim("node", types, queues, limit, Duration.ofMinutes(1)).stream()
                .map(ClaimedJob::jobId).toList();
    }

    private UUID create(String type, String queue, int priority) {
        return create(type, queue, priority, null);
    }

    private UUID create(String type, String queue, int priority, Instant runAt) {
        return jobs.insert(new NewJob(type, "{}", runAt, 1, 60, queue, priority, null)).orElseThrow().id();
    }

    private void limit(String scope, String name, int maxRunning) {
        assertThat(putLimit(scope, name, "{\"maxRunning\":" + maxRunning + "}")).hasStatus(204);
    }

    private MvcTestResult putLimit(String scope, String name, String body) {
        return mvc.put().uri("/limits/{scope}/{name}", scope, name)
                .contentType(MediaType.APPLICATION_JSON).content(body).exchange();
    }

    private int countSucceeded() {
        return jdbc.sql("SELECT count(*) FROM jobs WHERE status = 'SUCCEEDED'").query(Integer.class).single();
    }

}
