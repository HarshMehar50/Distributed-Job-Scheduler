package org.example.distributedjobscheduler.load;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.example.distributedjobscheduler.load.Cluster.Node;
import org.junit.jupiter.api.Test;

// Kills real nodes while they accept and run jobs.
class NodeKillTests {

    private static final int JOBS = 400;

    @Test
    void everyAcceptedJobFinishesAlthoughNodesAreKilled() throws Exception {
        String[] settings = {"--scheduler.worker.lease-duration=3s"};
        try (Cluster cluster = new Cluster()) {
            cluster.start(3, settings);

            Set<String> accepted = new HashSet<>();
            for (int i = 0; i < JOBS; i++) {
                if (i == 150 || i == 300) {
                    killWhileBusy(cluster);
                }
                accepted.add(submit(cluster, i));
            }
            cluster.start(1, settings);

            // Resent requests did not create a second job.
            assertThat(accepted).hasSize(JOBS);
            assertThat(count(cluster, "SELECT count(*) FROM jobs")).isEqualTo(JOBS);
            await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                    assertThat(count(cluster, "SELECT count(*) FROM jobs WHERE status <> 'SUCCEEDED'")).isZero());
            // Each job has exactly one successful run, and the killed nodes really were running some.
            assertThat(count(cluster, """
                    SELECT count(*) FROM (SELECT job_id FROM job_executions WHERE status = 'SUCCEEDED'
                                          GROUP BY job_id HAVING count(*) = 1) AS once""")).isEqualTo(JOBS);
            assertThat(count(cluster, "SELECT count(*) FROM job_executions WHERE status = 'LOST'")).isPositive();
            assertThat(count(cluster, "SELECT count(*) FROM job_executions WHERE status = 'RUNNING'")).isZero();
        }
    }

    // Sends the job to one node after the other, like a client behind a load balancer.
    private static String submit(Cluster cluster, int number) throws InterruptedException {
        List<Node> nodes = cluster.nodes();
        for (int attempt = 0; attempt < 10; attempt++) {
            try {
                HttpResponse<String> response = cluster.post(nodes.get((number + attempt) % nodes.size()), "/jobs",
                        "job-" + number, "{\"type\":\"sleep\",\"payload\":{\"millis\":500}}");
                if (response.statusCode() == 200 || response.statusCode() == 201) {
                    return response.body().replaceAll("(?s).*\"id\":\"([^\"]+)\".*", "$1");
                }
            } catch (IOException e) {
                // Another node will take it.
            }
        }
        throw new AssertionError("No node accepted job " + number);
    }

    // Waits until every node has just started a job, so that the killed one certainly loses some. The jobs
    // take long enough for a backlog to build up, so there are always more to start.
    private static void killWhileBusy(Cluster cluster) throws InterruptedException {
        int nodes = cluster.nodes().size();
        await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(5)).until(() -> count(cluster, """
                SELECT count(DISTINCT node_id) FROM job_executions
                WHERE status = 'RUNNING' AND started_at > now() - interval '250 milliseconds'""") == nodes);
        cluster.kill(cluster.nodes().getFirst());
    }

    private static int count(Cluster cluster, String sql) {
        return cluster.jdbc().sql(sql).query(Integer.class).single();
    }

}
