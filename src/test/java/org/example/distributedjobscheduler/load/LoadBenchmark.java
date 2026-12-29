package org.example.distributedjobscheduler.load;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/*
  Measures real nodes on one computer. Not part of the normal build, because of its name. Takes about
  six minutes: ./mvnw test -Dtest=LoadBenchmark

  Every job and claim waits for the disk, whose speed can change a lot within a minute on a laptop. So
  each throughput is measured several times, in turns with the others, next to the speed of the disk.
 */
class LoadBenchmark {

    private static final int ROUNDS = 3;
    private static final List<String> report = new ArrayList<>();

    private static Cluster cluster;

    private interface Preparation {
        void run() throws Exception;
    }

    @BeforeAll
    static void startCluster() {
        cluster = new Cluster();
    }

    @AfterAll
    static void stopCluster() throws Exception {
        cluster.close();
        System.out.println("\n=== Load test results ===");
        report.forEach(System.out::println);
    }

    @AfterEach
    void killNodes() throws Exception {
        cluster.killAll();
        clear();
    }

    @Test
    void throughput() throws Exception {
        for (int nodes = 1; nodes <= 2; nodes++) {
            cluster.start(1);
            measure(Map.of(nodes + " node(s)", () -> { }));
        }
        cluster.start(1);
        Map<String, Preparation> scenarios = new LinkedHashMap<>();
        scenarios.put("3 node(s)", () -> { });
        scenarios.put("3 nodes, a limit", LoadBenchmark::limitBlockedQueue);
        scenarios.put("3 nodes, a limit, 200,000 older jobs in a full queue", () -> {
            limitBlockedQueue();
            insert(200_000, "'blocked'", 5, "now() - interval '1 hour'", 0);
        });
        scenarios.put("3 nodes, 200,000 urgent jobs that are not due yet",
                () -> insert(200_000, "'default'", 9, "now() + interval '40 minutes'", 0));
        scenarios.put("3 nodes, 1,000 more queues", () -> insert(1000, "'q' || i", 5, "now() + interval '1 day'", 0));
        measure(scenarios);
    }

    @Test
    void startDelay() throws Exception {
        cluster.start(3);
        try (ExecutorService clients = Executors.newFixedThreadPool(16)) {
            List<Future<Integer>> responses = new ArrayList<>();
            long start = System.nanoTime();
            for (int i = 0; i < 3000; i++) {
                int number = i;
                long wait = start + i * 5_000_000L - System.nanoTime();
                if (wait > 0) {
                    Thread.sleep(Duration.ofNanos(wait));
                }
                responses.add(clients.submit(() -> cluster.post(cluster.nodes().get(number % 3), "/jobs",
                        "delay-" + number, "{\"type\":\"sleep\",\"payload\":{\"millis\":20}}").statusCode()));
            }
            for (Future<Integer> response : responses) {
                assertThat(response.get()).isEqualTo(201);
            }
        }
        await().atMost(Duration.ofSeconds(60)).until(() -> unfinished() == 0);
        report.add("Start delay, 200 jobs/s sent to 3 nodes: " + cluster.jdbc().sql("""
                        SELECT percentile_cont(ARRAY[0.5, 0.95, 0.99, 1]) WITHIN GROUP (
                            ORDER BY extract(epoch FROM started_at - created_at) * 1000) AS delays
                        FROM jobs JOIN job_executions ON job_id = jobs.id""")
                .query((rs, rowNum) -> "median %.0f ms, 95%% %.0f ms, 99%% %.0f ms, max %.0f ms"
                        .formatted((Object[]) rs.getArray("delays").getArray())).single());
    }

    @Test
    void killedNodes() throws Exception {
        String[] settings = {"--scheduler.worker.lease-duration=10s"};
        int jobs = 4000;
        int kills = 5;
        cluster.start(3, settings);
        insert(jobs, "'default'", 5, "now()", 200);
        for (int i = 0; i < kills; i++) {
            Thread.sleep(2000);
            cluster.kill(cluster.nodes().getFirst());
            cluster.start(1, settings);
        }
        await().atMost(Duration.ofSeconds(120)).until(() -> unfinished() == 0);
        int succeeded = count("SELECT count(*) FROM jobs WHERE status = 'SUCCEEDED'");
        report.add("%d kills during %d jobs: %d succeeded, %d runs lost and repeated".formatted(kills, jobs, succeeded,
                count("SELECT count(*) FROM job_executions WHERE status = 'LOST'")));
        assertThat(succeeded).isEqualTo(jobs);
        assertThat(count("SELECT count(*) FROM job_executions WHERE status = 'SUCCEEDED'")).isEqualTo(jobs);
    }

    // Counts the jobs that the running nodes finish in five seconds while there are always more to do.
    private static void measure(Map<String, Preparation> scenarios) throws Exception {
        Map<String, List<String>> results = new LinkedHashMap<>();
        for (int round = 0; round < ROUNDS; round++) {
            for (Map.Entry<String, Preparation> scenario : scenarios.entrySet()) {
                clear();
                scenario.getValue().run();
                cluster.jdbc().sql("VACUUM ANALYZE jobs").update();
                // Otherwise Postgres is still writing the new rows to disk during the measurement.
                cluster.jdbc().sql("CHECKPOINT").update();
                double flush = flushMillis();
                insert(40_000, "'default'", 5, "now()", 0);
                Thread.sleep(2000);
                int before = finished();
                long start = System.nanoTime();
                Thread.sleep(5000);
                int done = finished() - before;
                double seconds = (System.nanoTime() - start) / 1e9;
                assertThat(count("""
                        SELECT count(*) FROM jobs
                        WHERE status = 'PENDING' AND queue = 'default' AND next_attempt_at <= now()""")).isPositive();
                results.computeIfAbsent(scenario.getKey(), name -> new ArrayList<>())
                        .add("%.0f (flush %.1f ms)".formatted(done / seconds, flush));
            }
        }
        results.forEach((name, values) -> report.add(name + ", jobs/s: " + String.join(", ", values)));
    }

    // How long Postgres needs to get one small change onto the disk.
    private static double flushMillis() throws SQLException {
        try (Connection connection = cluster.connect(); Statement statement = connection.createStatement()) {
            long start = System.nanoTime();
            for (int i = 0; i < 100; i++) {
                statement.execute("INSERT INTO nodes (id) VALUES ('flush-" + i + "')");
            }
            double millis = (System.nanoTime() - start) / 1e6 / 100;
            statement.execute("DELETE FROM nodes WHERE id LIKE 'flush-%'");
            return millis;
        }
    }

    // The queue is an SQL expression that can use the number i of the job.
    private static void insert(int count, String queue, int priority, String dueAt, int millis) {
        cluster.jdbc().sql("""
                        INSERT INTO jobs (id, type, payload, queue, priority, run_at, next_attempt_at, max_attempts)
                        SELECT gen_random_uuid(), 'sleep', jsonb_build_object('millis', :millis), %s, :priority,
                               due_at, due_at, 20
                        FROM (SELECT i, %s AS due_at FROM generate_series(1, :count) AS i) AS new_jobs
                        """.formatted(queue, dueAt))
                .param("millis", millis).param("priority", priority).param("count", count)
                .update();
    }

    private static void limitBlockedQueue() {
        cluster.jdbc().sql("INSERT INTO concurrency_limits (scope, name, max_running) VALUES ('QUEUE', 'blocked', 0)")
                .update();
    }

    // Locks the tables in the same order as running nodes do, which avoids deadlocks.
    private static void clear() {
        cluster.jdbc().sql("TRUNCATE concurrency_limits, jobs, job_executions").update();
    }

    private static int finished() {
        return count("SELECT count(*) FROM job_executions WHERE status = 'SUCCEEDED'");
    }

    private static int unfinished() {
        return count("SELECT count(*) FROM jobs WHERE status IN ('PENDING', 'RUNNING')");
    }

    private static int count(String sql) {
        return cluster.jdbc().sql(sql).query(Integer.class).single();
    }

}
