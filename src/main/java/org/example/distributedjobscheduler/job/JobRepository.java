package org.example.distributedjobscheduler.job;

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
public class JobRepository {

    private final JdbcClient jdbc;

    JobRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    // Inserts a job, or returns empty if the idempotency key is already used.
    public Optional<Job> insert(NewJob job) {
        return jdbc.sql("""
                        INSERT INTO jobs (id, type, payload, run_at, next_attempt_at,
                                          max_attempts, timeout_seconds, queue, priority, idempotency_key)
                        VALUES (:id, :type, CAST(:payload AS jsonb),
                                COALESCE(CAST(:runAt AS timestamptz), now()),
                                COALESCE(CAST(:runAt AS timestamptz), now()),
                                :maxAttempts, :timeoutSeconds, :queue, :priority, :key)
                        ON CONFLICT (idempotency_key) DO NOTHING
                        RETURNING *
                        """)
                .param("id", UUID.randomUUID())
                .param("type", job.type())
                .param("payload", job.payload())
                .param("runAt", toTimestamp(job.runAt()))
                .param("maxAttempts", job.maxAttempts())
                .param("timeoutSeconds", job.timeoutSeconds())
                .param("queue", job.queue())
                .param("priority", job.priority())
                .param("key", job.idempotencyKey())
                .query(JobRepository::mapJob)
                .optional();
    }

    /*
      Finds the job created with this key, if it was created by the same request. A request without
      runAt stores the same now() in run_at and created_at, which is how it is recognised here.
     */
    public Optional<Job> findByIdenticalRequest(NewJob job) {
        return jdbc.sql("""
                        SELECT * FROM jobs
                        WHERE idempotency_key = :key
                          AND type = :type
                          AND payload = CAST(:payload AS jsonb)
                          AND run_at = COALESCE(CAST(:runAt AS timestamptz), created_at)
                          AND max_attempts = :maxAttempts
                          AND timeout_seconds = :timeoutSeconds
                          AND queue = :queue
                          AND priority = :priority
                        """)
                .param("key", job.idempotencyKey())
                .param("type", job.type())
                .param("payload", job.payload())
                .param("runAt", toTimestamp(job.runAt()))
                .param("maxAttempts", job.maxAttempts())
                .param("timeoutSeconds", job.timeoutSeconds())
                .param("queue", job.queue())
                .param("priority", job.priority())
                .query(JobRepository::mapJob)
                .optional();
    }

    /*
      Cancels a pending job, or asks the node that runs it to stop it. Returns empty if there is no
      such job or it has already ended.
     */
    public Optional<Job> cancel(UUID id) {
        return jdbc.sql("""
                        UPDATE jobs SET cancel_requested = true, updated_at = now(),
                            status = CASE WHEN status = 'PENDING' THEN 'CANCELLED' ELSE status END
                        WHERE id = :id AND status IN ('PENDING', 'RUNNING')
                        RETURNING *
                        """)
                .param("id", id)
                .query(JobRepository::mapJob)
                .optional();
    }

    /** Makes a dead job due now with all its attempts back. Returns empty if the job is not dead. */
    public Optional<Job> replay(UUID id) {
        return jdbc.sql("""
                        UPDATE jobs SET status = 'PENDING', attempts = 0, next_attempt_at = now(), updated_at = now()
                        WHERE id = :id AND status = 'DEAD'
                        RETURNING *
                        """)
                .param("id", id)
                .query(JobRepository::mapJob)
                .optional();
    }

    public Optional<Job> findById(UUID id) {
        return jdbc.sql("SELECT * FROM jobs WHERE id = :id")
                .param("id", id)
                .query(JobRepository::mapJob)
                .optional();
    }

    /** Lists jobs newest first. Null filters match everything; {@code before} is the last job already seen. */
    public List<Job> list(JobStatus status, String type, String queue, UUID scheduleId, UUID before, int limit) {
        return jdbc.sql("""
                        SELECT * FROM jobs
                        WHERE (CAST(:status AS text) IS NULL OR status = :status)
                          AND (CAST(:type AS text) IS NULL OR type = :type)
                          AND (CAST(:queue AS text) IS NULL OR queue = :queue)
                          AND (CAST(:scheduleId AS uuid) IS NULL OR schedule_id = :scheduleId)
                          AND (CAST(:before AS uuid) IS NULL
                               OR (created_at, id) < (SELECT created_at, id FROM jobs WHERE id = :before))
                        ORDER BY created_at DESC, id DESC
                        LIMIT :limit
                        """)
                .param("status", status == null ? null : status.name())
                .param("type", type)
                .param("queue", queue)
                .param("scheduleId", scheduleId)
                .param("before", before)
                .param("limit", limit)
                .query(JobRepository::mapJob)
                .list();
    }

    private static OffsetDateTime toTimestamp(Instant instant) {
        return instant == null ? null : instant.atOffset(ZoneOffset.UTC);
    }

    private static Job mapJob(ResultSet rs, int rowNum) throws SQLException {
        JobStatus status = JobStatus.valueOf(rs.getString("status"));
        return new Job(
                rs.getObject("id", UUID.class),
                rs.getString("type"),
                rs.getString("payload"),
                status,
                rs.getObject("run_at", OffsetDateTime.class).toInstant(),
                status == JobStatus.PENDING ? rs.getObject("next_attempt_at", OffsetDateTime.class).toInstant() : null,
                rs.getInt("attempts"),
                rs.getInt("max_attempts"),
                rs.getInt("timeout_seconds"),
                rs.getString("queue"),
                rs.getInt("priority"),
                rs.getBoolean("cancel_requested"),
                rs.getString("idempotency_key"),
                rs.getObject("schedule_id", UUID.class),
                rs.getObject("created_at", OffsetDateTime.class).toInstant(),
                rs.getObject("updated_at", OffsetDateTime.class).toInstant());
    }

}
