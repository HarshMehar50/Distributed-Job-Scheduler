package org.example.distributedjobscheduler.schedule;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
class ScheduleRepository {

    private final JdbcClient jdbc;

    ScheduleRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    // All nodes go by the database's clock, so it does not matter if their own clocks differ.
    Instant now() {
        return jdbc.sql("SELECT now()").query(OffsetDateTime.class).single().toInstant();
    }

    // Stores a schedule, or returns empty if the name is already taken.
    Optional<Schedule> insert(CreateScheduleRequest request, String payload, Instant nextRunAt) {
        return jdbc.sql("""
                        INSERT INTO schedules (id, name, cron, time_zone, type, payload, max_attempts,
                                               timeout_seconds, queue, priority, missed_run_policy, overlap_policy,
                                               next_run_at)
                        VALUES (:id, :name, :cron, :timeZone, :type, CAST(:payload AS jsonb), :maxAttempts,
                                :timeoutSeconds, :queue, :priority, :missedRunPolicy, :overlapPolicy, :nextRunAt)
                        ON CONFLICT (name) DO NOTHING
                        RETURNING *
                        """)
                .param("id", UUID.randomUUID())
                .param("name", request.name())
                .param("cron", request.cron())
                .param("timeZone", request.timeZone())
                .param("type", request.type())
                .param("payload", payload)
                .param("maxAttempts", request.maxAttempts())
                .param("timeoutSeconds", request.timeoutSeconds())
                .param("queue", request.queue())
                .param("priority", request.priority())
                .param("missedRunPolicy", request.missedRunPolicy().name())
                .param("overlapPolicy", request.overlapPolicy().name())
                .param("nextRunAt", nextRunAt.atOffset(ZoneOffset.UTC))
                .query(ScheduleRepository::mapSchedule)
                .optional();
    }

    Optional<Schedule> findById(UUID id) {
        return jdbc.sql("SELECT * FROM schedules WHERE id = :id")
                .param("id", id)
                .query(ScheduleRepository::mapSchedule)
                .optional();
    }

    List<Schedule> list() {
        return jdbc.sql("SELECT * FROM schedules ORDER BY name").query(ScheduleRepository::mapSchedule).list();
    }

    boolean delete(UUID id) {
        return jdbc.sql("DELETE FROM schedules WHERE id = :id").param("id", id).update() == 1;
    }

    void pause(UUID id) {
        jdbc.sql("UPDATE schedules SET paused = true, updated_at = now() WHERE id = :id AND NOT paused")
                .param("id", id)
                .update();
    }

    // Does nothing if the schedule is not paused, so a due tick cannot get lost.
    void resume(UUID id, Instant nextRunAt) {
        jdbc.sql("""
                        UPDATE schedules SET paused = false, next_run_at = :nextRunAt, updated_at = now()
                        WHERE id = :id AND paused
                        """)
                .param("id", id)
                .param("nextRunAt", nextRunAt.atOffset(ZoneOffset.UTC))
                .update();
    }

    /*
      Finds a schedule with a due tick and locks it until the transaction ends. Schedules that another
      node has locked are passed over, so each tick is handled by one node only.
     */
    Optional<Schedule> lockNextDue() {
        return jdbc.sql("""
                        SELECT * FROM schedules
                        WHERE NOT paused AND next_run_at <= now()
                        ORDER BY next_run_at
                        LIMIT 1
                        FOR UPDATE SKIP LOCKED
                        """)
                .query(ScheduleRepository::mapSchedule)
                .optional();
    }

    /*
      Creates the job for the schedule's due tick. Returns false if there is none to create because an
      earlier job is unfinished and the schedule does not allow overlaps.
     */
    boolean createJob(Schedule schedule) {
        return jdbc.sql("""
                        INSERT INTO jobs (id, type, payload, run_at, next_attempt_at,
                                          max_attempts, timeout_seconds, queue, priority, schedule_id)
                        SELECT gen_random_uuid(), type, payload, next_run_at, next_run_at,
                               max_attempts, timeout_seconds, queue, priority, id
                        FROM schedules
                        WHERE id = :id
                          AND (overlap_policy = 'ALLOW' OR NOT EXISTS (
                              SELECT 1 FROM jobs
                              WHERE jobs.schedule_id = schedules.id AND jobs.status IN ('PENDING', 'RUNNING')))
                        ON CONFLICT DO NOTHING
                        """)
                .param("id", schedule.id())
                .update() == 1;
    }

    void setNextRun(UUID id, Instant nextRunAt) {
        jdbc.sql("UPDATE schedules SET next_run_at = :nextRunAt WHERE id = :id")
                .param("id", id)
                .param("nextRunAt", nextRunAt.atOffset(ZoneOffset.UTC))
                .update();
    }

    private static Schedule mapSchedule(ResultSet rs, int rowNum) throws SQLException {
        return new Schedule(
                rs.getObject("id", UUID.class),
                rs.getString("name"),
                rs.getString("cron"),
                rs.getString("time_zone"),
                rs.getString("type"),
                rs.getString("payload"),
                rs.getInt("max_attempts"),
                rs.getInt("timeout_seconds"),
                rs.getString("queue"),
                rs.getInt("priority"),
                MissedRunPolicy.valueOf(rs.getString("missed_run_policy")),
                OverlapPolicy.valueOf(rs.getString("overlap_policy")),
                rs.getBoolean("paused"),
                rs.getObject("next_run_at", OffsetDateTime.class).toInstant(),
                rs.getObject("created_at", OffsetDateTime.class).toInstant(),
                rs.getObject("updated_at", OffsetDateTime.class).toInstant());
    }

}
