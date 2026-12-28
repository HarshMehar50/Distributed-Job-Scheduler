package org.example.distributedjobscheduler.stats;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import org.example.distributedjobscheduler.IntegrationTest;
import org.example.distributedjobscheduler.job.JobRepository;
import org.example.distributedjobscheduler.job.NewJob;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;

@IntegrationTest
class OperationsTests {

    @Autowired
    JobRepository jobs;

    @Autowired
    StatsRepository stats;

    @Autowired
    QueueMetrics metrics;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    MockMvcTester mvc;

    @BeforeEach
    void clear() {
        jdbc.sql("DELETE FROM jobs").update();
    }

    @ParameterizedTest
    @ValueSource(strings = {"/actuator/health", "/actuator/health/liveness", "/actuator/health/readiness"})
    void healthChecksReportNothingButTheStatus(String path) {
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(mvc.get().uri(path)).hasStatusOk().bodyJson().extractingPath("$.status").isEqualTo("UP"));
        assertThat(mvc.get().uri(path)).bodyText().doesNotContain("components", "PostgreSQL");
    }

    @ParameterizedTest
    @ValueSource(strings = {"/actuator/env", "/actuator/heapdump", "/actuator/beans"})
    void otherManagementEndpointsAreOff(String path) {
        assertThat(mvc.get().uri(path)).hasStatus(404);
    }

    @Test
    void statsCountUnfinishedAndDeadJobs() {
        create("mail", null);
        create("mail", Instant.now().minusSeconds(100));
        create("mail", Instant.now().plusSeconds(3600));
        create("done", null);
        jdbc.sql("UPDATE jobs SET status = 'SUCCEEDED' WHERE queue = 'done'").update();
        create("broken", null);
        jdbc.sql("UPDATE jobs SET status = 'DEAD' WHERE queue = 'broken'").update();
        create("busy", null);
        jdbc.sql("UPDATE jobs SET status = 'RUNNING', lease_expires_at = now() + interval '1 hour' WHERE queue = 'busy'")
                .update();

        Stats result = stats.load();

        assertThat(result.deadJobs()).isEqualTo(1);
        assertThat(result.queues()).extracting(QueueStats::queue).containsExactly("mail", "busy");
        QueueStats mail = result.queues().getFirst();
        assertThat(mail.due()).isEqualTo(2);
        assertThat(mail.scheduled()).isEqualTo(1);
        assertThat(mail.oldestDueSeconds()).isBetween(99.0, 160.0);
        assertThat(result.queues().getLast().running()).isEqualTo(1);
        assertThat(mvc.get().uri("/stats")).hasStatusOk().bodyJson().extractingPath("$.deadJobs").isEqualTo(1);
    }

    @Test
    void metricsCoverQueuesAndExecutions() {
        create("mail", null);
        jobs.insert(new NewJob("log", "{}", null, 1, 60, "default", 5, null));
        metrics.refresh();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(mvc.get().uri("/actuator/prometheus")).hasStatusOk().bodyText().contains(
                        "scheduler_queue_jobs{queue=\"mail\",state=\"due\"} 1",
                        "scheduler_queue_oldest_due_seconds{queue=\"mail\"}",
                        "scheduler_dead_jobs 0",
                        "scheduler_job_duration_seconds_count{outcome=\"SUCCEEDED\",type=\"log\"}",
                        "scheduler_job_start_delay_seconds_bucket{type=\"log\",le=\"1.0\"}",
                        "scheduler_worker_concurrency 10",
                        "scheduler_worker_active"));

        // A queue without jobs disappears instead of keeping its last value.
        clear();
        metrics.refresh();
        assertThat(mvc.get().uri("/actuator/prometheus")).bodyText().doesNotContain("queue=\"mail\"");
    }

    @Test
    void dashboardIsServedWithAStrictPolicy() {
        MvcTestResult page = mvc.get().uri("/index.html").exchange();
        assertThat(page).hasStatusOk();
        assertThat(page.getResponse().getHeader("Content-Security-Policy")).startsWith("default-src 'self'");
        assertThat(mvc.get().uri("/dashboard.js")).hasStatusOk();
        assertThat(mvc.get().uri("/dashboard.css")).hasStatusOk();
    }

    // No node handles this type, so the jobs stay as they are.
    private void create(String queue, Instant runAt) {
        jobs.insert(new NewJob("unhandled", "{}", runAt, 1, 60, queue, 5, null));
    }

}
