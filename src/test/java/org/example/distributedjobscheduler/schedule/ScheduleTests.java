package org.example.distributedjobscheduler.schedule;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.example.distributedjobscheduler.IntegrationTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/*
  The application's own runner is active too, as one more node. The job type has no handler, so
  created jobs stay pending.
 */
@IntegrationTest
class ScheduleTests {

    @Autowired
    ScheduleRepository schedules;

    @Autowired
    ScheduleProperties properties;

    @Autowired
    TransactionTemplate transaction;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    MockMvcTester mvc;

    @Autowired
    JsonMapper json;

    @BeforeEach
    @AfterEach
    void clear() {
        jdbc.sql("DELETE FROM jobs").update();
        jdbc.sql("DELETE FROM schedules").update();
    }

    @Test
    void threeNodesCreateExactlyOneJobPerTick() throws Exception {
        UUID id = create("""
                {"name":"every-second","cron":"* * * * * *","type":"tick","payload":{"n":1},"maxAttempts":2,
                 "queue":"ticks","priority":7}""");
        Instant first = schedules.now().truncatedTo(ChronoUnit.SECONDS).minusSeconds(40);
        makeDue(id, first);

        try (var pool = Executors.newFixedThreadPool(3)) {
            List<Future<?>> nodes = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                ScheduleRunner node = newNode();
                nodes.add(pool.submit(() -> {
                    long end = System.nanoTime() + Duration.ofSeconds(3).toNanos();
                    while (System.nanoTime() < end) {
                        node.runDue();
                        Thread.sleep(10);
                    }
                    return null;
                }));
            }
            for (Future<?> node : nodes) {
                node.get();
            }
        }

        List<Instant> ticks = ticks(id);
        assertThat(ticks).hasSizeGreaterThanOrEqualTo(43);
        for (int i = 0; i < ticks.size(); i++) {
            assertThat(ticks.get(i)).isEqualTo(first.plusSeconds(i));
        }
        JsonNode job = body(mvc.get().uri("/jobs?limit=1&scheduleId=" + id).exchange()).get("jobs").get(0);
        assertThat(job.get("type").asString()).isEqualTo("tick");
        assertThat(job.get("payload").get("n").asInt()).isEqualTo(1);
        assertThat(job.get("maxAttempts").asInt()).isEqualTo(2);
        assertThat(job.get("queue").asString()).isEqualTo("ticks");
        assertThat(job.get("priority").asInt()).isEqualTo(7);
        assertThat(job.get("scheduleId").asString()).isEqualTo(id.toString());
    }

    @Test
    void missedRunsAreRunOnceByDefault() throws Exception {
        UUID id = create("{\"name\":\"hourly\",\"cron\":\"0 * * * *\",\"type\":\"tick\"}");
        Instant firstMissed = schedules.now().truncatedTo(ChronoUnit.HOURS).minus(Duration.ofHours(5));
        makeDue(id, firstMissed);

        awaitMovedOn(id);

        assertThat(ticks(id)).containsExactly(firstMissed);
        assertThat(schedule(id).nextRunAt()).isAfter(schedules.now());
    }

    @Test
    void missedRunsCanBeSkipped() throws Exception {
        UUID id = create("""
                {"name":"yearly","cron":"0 0 1 1 *","type":"tick","missedRunPolicy":"SKIP"}""");
        makeDue(id, Instant.parse("2020-01-01T00:00:00Z"));

        awaitMovedOn(id);

        assertThat(ticks(id)).noneMatch(tick -> tick.isBefore(Instant.parse("2021-01-01T00:00:00Z")));
        assertThat(schedule(id).nextRunAt()).isAfter(schedules.now());
    }

    @Test
    void overlappingRunsCanBeSkipped() throws Exception {
        UUID id = create("""
                {"name":"no-overlap","cron":"* * * * * *","type":"tick","overlapPolicy":"SKIP"}""");
        Instant first = schedules.now().truncatedTo(ChronoUnit.SECONDS).minusSeconds(10);
        makeDue(id, first);

        awaitMovedOn(id);
        assertThat(ticks(id)).containsExactly(first);

        jdbc.sql("UPDATE jobs SET status = 'SUCCEEDED' WHERE schedule_id = :id").param("id", id).update();
        await().atMost(Duration.ofSeconds(5)).until(() -> ticks(id).size() == 2);
    }

    @Test
    void pausedScheduleDoesNotRunAndResumeForgetsThePause() throws Exception {
        UUID id = create("{\"name\":\"paused\",\"cron\":\"0 0 1 1 *\",\"type\":\"tick\"}");
        assertThat(body(post("/schedules/" + id + "/pause", "")).get("paused").asBoolean()).isTrue();
        makeDue(id, Instant.parse("2020-01-01T00:00:00Z"));

        newNode().runDue();
        assertThat(ticks(id)).isEmpty();

        JsonNode resumed = body(post("/schedules/" + id + "/resume", ""));
        assertThat(resumed.get("paused").asBoolean()).isFalse();
        assertThat(Instant.parse(resumed.get("nextRunAt").asString())).isAfter(schedules.now());
        newNode().runDue();
        assertThat(ticks(id)).isEmpty();
    }

    @Test
    void resumingAnActiveScheduleKeepsItsDueTick() throws Exception {
        UUID id = create("{\"name\":\"active\",\"cron\":\"0 0 1 1 *\",\"type\":\"tick\"}");
        Instant next = schedule(id).nextRunAt().plus(Duration.ofHours(1));
        makeDue(id, next);

        post("/schedules/" + id + "/resume", "");

        assertThat(schedule(id).nextRunAt()).isEqualTo(next);
    }

    @Test
    void scheduleThatCannotBeCalculatedDoesNotBlockOthers() throws Exception {
        UUID broken = create("{\"name\":\"broken\",\"cron\":\"0 * * * *\",\"type\":\"tick\"}");
        UUID healthy = create("{\"name\":\"healthy\",\"cron\":\"0 * * * *\",\"type\":\"tick\"}");
        jdbc.sql("UPDATE schedules SET time_zone = 'Mars/Base' WHERE id = :id").param("id", broken).update();
        Instant tick = schedules.now().truncatedTo(ChronoUnit.HOURS);
        makeDue(broken, tick.minusSeconds(3600));
        makeDue(healthy, tick);

        awaitMovedOn(healthy);

        assertThat(ticks(healthy)).containsExactly(tick);
        assertThat(schedule(broken).paused()).isTrue();
    }

    @Test
    void deletingAScheduleKeepsItsJobs() throws Exception {
        UUID id = create("{\"name\":\"deleted\",\"cron\":\"0 * * * *\",\"type\":\"tick\"}");
        makeDue(id, schedules.now().truncatedTo(ChronoUnit.HOURS));
        awaitMovedOn(id);

        assertThat(mvc.delete().uri("/schedules/{id}", id)).hasStatus(204);

        assertThat(mvc.get().uri("/schedules/{id}", id)).hasStatus(404);
        assertThat(mvc.delete().uri("/schedules/{id}", id)).hasStatus(404);
        assertThat(post("/schedules/" + id + "/pause", "")).hasStatus(404);
        assertThat(jdbc.sql("SELECT count(*) FROM jobs WHERE type = 'tick' AND schedule_id IS NULL")
                .query(Integer.class).single()).isEqualTo(1);
    }

    @Test
    void createsWithDefaultsAndRejectsDuplicateNames() throws Exception {
        String request = "{\"name\":\"report\",\"cron\":\"0 0 9 * * MON\",\"timeZone\":\"Asia/Kolkata\",\"type\":\"tick\"}";
        MvcTestResult created = post("/schedules", request);

        assertThat(created).hasStatus(201);
        JsonNode schedule = body(created);
        assertThat(created).hasHeader("Location", "/schedules/" + schedule.get("id").asString());
        assertThat(schedule.get("missedRunPolicy").asString()).isEqualTo("RUN_ONCE");
        assertThat(schedule.get("overlapPolicy").asString()).isEqualTo("ALLOW");
        // 09:00 in India is 03:30 UTC.
        assertThat(schedule.get("nextRunAt").asString()).endsWith("T03:30:00Z");
        assertThat(post("/schedules", request)).hasStatus(409);
        assertThat(body(mvc.get().uri("/schedules").exchange()).size()).isEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"cron\":\"0 * * * *\",\"type\":\"tick\"}",
            "{\"name\":\"x\",\"type\":\"tick\"}",
            "{\"name\":\"x\",\"cron\":\"0 * * * *\"}",
            "{\"name\":\"x\",\"cron\":\"\",\"type\":\"tick\"}",
            "{\"name\":\"x\",\"cron\":\"99 * * * *\",\"type\":\"tick\"}",
            "{\"name\":\"x\",\"cron\":\"0 0 30 2 *\",\"type\":\"tick\"}",
            "{\"name\":\"x\",\"cron\":\"0 * * * *\",\"timeZone\":\"Mars/Base\",\"type\":\"tick\"}",
            "{\"name\":\"x\",\"cron\":\"0 * * * *\",\"type\":\"tick\",\"overlapPolicy\":\"MAYBE\"}",
            "{\"name\":\"x\",\"cron\":\"0 * * * *\",\"type\":\"tick\",\"payload\":{\"a\":\"\\u0000\"}}"})
    void invalidScheduleIsRejected(String request) {
        assertThat(post("/schedules", request)).hasStatus(400);
    }

    @Test
    void followsLocalTimeAcrossClockChanges() {
        CronTicks nineInNewYork = new CronTicks("0 9 * * *", "America/New_York");
        // Clocks go forward on 2026-03-08.
        Instant saturday = nineInNewYork.after(Instant.parse("2026-03-07T00:00:00Z"));
        assertThat(saturday).isEqualTo("2026-03-07T14:00:00Z");
        assertThat(nineInNewYork.after(saturday)).isEqualTo("2026-03-08T13:00:00Z");

        // 02:30 does not exist that day and is left out.
        CronTicks halfPastTwo = new CronTicks("30 2 * * *", "America/New_York");
        assertThat(halfPastTwo.after(Instant.parse("2026-03-08T00:00:00Z"))).isEqualTo("2026-03-09T06:30:00Z");

        // 01:30 happens twice on 2026-11-01, and so does the run.
        CronTicks halfPastOne = new CronTicks("30 1 * * *", "America/New_York");
        Instant firstTime = halfPastOne.after(Instant.parse("2026-11-01T00:00:00Z"));
        assertThat(firstTime).isEqualTo("2026-11-01T05:30:00Z");
        assertThat(halfPastOne.after(firstTime)).isEqualTo("2026-11-01T06:30:00Z");
    }

    private ScheduleRunner newNode() {
        return new ScheduleRunner(schedules, properties, transaction, new SimpleMeterRegistry());
    }

    private UUID create(String request) throws Exception {
        return UUID.fromString(body(post("/schedules", request)).get("id").asString());
    }

    private void makeDue(UUID id, Instant tick) {
        jdbc.sql("DELETE FROM jobs WHERE schedule_id = :id").param("id", id).update();
        jdbc.sql("UPDATE schedules SET next_run_at = :tick WHERE id = :id")
                .param("tick", tick.atOffset(ZoneOffset.UTC)).param("id", id).update();
    }

    // Runs due ticks until this schedule has none left, whichever node handles them.
    private void awaitMovedOn(UUID id) {
        await().atMost(Duration.ofSeconds(5)).until(() -> {
            newNode().runDue();
            return schedule(id).nextRunAt().isAfter(schedules.now());
        });
    }

    private Schedule schedule(UUID id) {
        return schedules.findById(id).orElseThrow();
    }

    private List<Instant> ticks(UUID id) {
        return jdbc.sql("SELECT run_at FROM jobs WHERE schedule_id = :id ORDER BY run_at")
                .param("id", id).query(OffsetDateTime.class).list().stream().map(OffsetDateTime::toInstant).toList();
    }

    private MvcTestResult post(String uri, String request) {
        return mvc.post().uri(uri).contentType(MediaType.APPLICATION_JSON).content(request).exchange();
    }

    private JsonNode body(MvcTestResult result) throws Exception {
        return json.readTree(result.getResponse().getContentAsString());
    }

}
