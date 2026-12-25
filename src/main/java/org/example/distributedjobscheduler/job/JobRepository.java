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

    /** Inserts a job, or returns empty if the idempotency key is already used. */
    public Optional<Job> insert(String type, String payload, Instant runAt, String idempotencyKey) {
        return jdbc.sql("""
                        INSERT INTO jobs (id, type, payload, run_at, idempotency_key)
                        VALUES (:id, :type, CAST(:payload AS jsonb),
                                COALESCE(CAST(:runAt AS timestamptz), now()), :key)
                        ON CONFLICT (idempotency_key) DO NOTHING
                        RETURNING *
                        """)
                .param("id", UUID.randomUUID())
                .param("type", type)
                .param("payload", payload)
                .param("runAt", toTimestamp(runAt))
                .param("key", idempotencyKey)
                .query(JobRepository::mapJob)
                .optional();
    }

    /**
     * Finds the job created with this key, if it was created by the same request. A request without
     * runAt stores the same now() in run_at and created_at, which is how it is recognised here.
     */
    public Optional<Job> findByIdenticalRequest(String type, String payload, Instant runAt, String idempotencyKey) {
        return jdbc.sql("""
                        SELECT * FROM jobs
                        WHERE idempotency_key = :key
                          AND type = :type
                          AND payload = CAST(:payload AS jsonb)
                          AND run_at = COALESCE(CAST(:runAt AS timestamptz), created_at)
                        """)
                .param("key", idempotencyKey)
                .param("type", type)
                .param("payload", payload)
                .param("runAt", toTimestamp(runAt))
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
    public List<Job> list(JobStatus status, String type, UUID before, int limit) {
        return jdbc.sql("""
                        SELECT * FROM jobs
                        WHERE (CAST(:status AS text) IS NULL OR status = :status)
                          AND (CAST(:type AS text) IS NULL OR type = :type)
                          AND (CAST(:before AS uuid) IS NULL
                               OR (created_at, id) < (SELECT created_at, id FROM jobs WHERE id = :before))
                        ORDER BY created_at DESC, id DESC
                        LIMIT :limit
                        """)
                .param("status", status == null ? null : status.name())
                .param("type", type)
                .param("before", before)
                .param("limit", limit)
                .query(JobRepository::mapJob)
                .list();
    }

    private static OffsetDateTime toTimestamp(Instant instant) {
        return instant == null ? null : instant.atOffset(ZoneOffset.UTC);
    }

    private static Job mapJob(ResultSet rs, int rowNum) throws SQLException {
        return new Job(
                rs.getObject("id", UUID.class),
                rs.getString("type"),
                rs.getString("payload"),
                JobStatus.valueOf(rs.getString("status")),
                rs.getObject("run_at", OffsetDateTime.class).toInstant(),
                rs.getString("idempotency_key"),
                rs.getObject("created_at", OffsetDateTime.class).toInstant(),
                rs.getObject("updated_at", OffsetDateTime.class).toInstant());
    }

}
