package org.example.distributedjobscheduler.execution;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
class ExecutionRepository {

    private final JdbcClient jdbc;

    ExecutionRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Marks up to {@code limit} due jobs of the given types as running and records an execution for
     * each. It is one statement, so it happens completely or not at all. SKIP LOCKED makes nodes that
     * claim at the same time pass over each other's rows instead of waiting or claiming them twice.
     */
    List<ClaimedJob> claim(String nodeId, Set<String> types, int limit) {
        return jdbc.sql("""
                        WITH due AS (
                            SELECT id FROM jobs
                            WHERE status = 'PENDING' AND run_at <= now() AND type = ANY (:types)
                            ORDER BY run_at
                            LIMIT :limit
                            FOR UPDATE SKIP LOCKED
                        ), claimed AS (
                            UPDATE jobs SET status = 'RUNNING', updated_at = now()
                            FROM due WHERE jobs.id = due.id
                            RETURNING jobs.id, jobs.type, jobs.payload
                        ), started AS (
                            INSERT INTO job_executions (id, job_id, node_id)
                            SELECT gen_random_uuid(), id, :nodeId FROM claimed
                            RETURNING id, job_id
                        )
                        SELECT claimed.id AS job_id, started.id AS execution_id, claimed.type, claimed.payload
                        FROM claimed JOIN started ON started.job_id = claimed.id
                        """)
                .param("types", types.toArray(String[]::new))
                .param("limit", limit)
                .param("nodeId", nodeId)
                .query((rs, rowNum) -> new ClaimedJob(
                        rs.getObject("job_id", UUID.class),
                        rs.getObject("execution_id", UUID.class),
                        rs.getString("type"),
                        rs.getString("payload")))
                .list();
    }

    /** Records the result of an execution on both the execution and its job. */
    void finish(ClaimedJob job, ExecutionStatus status, String error) {
        jdbc.sql("""
                        WITH finished AS (
                            UPDATE job_executions SET status = :status, error = :error, finished_at = now()
                            WHERE id = :executionId AND status = 'RUNNING'
                            RETURNING job_id
                        )
                        UPDATE jobs SET status = :status, updated_at = now()
                        FROM finished WHERE jobs.id = finished.job_id
                        """)
                .param("status", status.name())
                .param("error", error)
                .param("executionId", job.executionId())
                .update();
    }

    List<JobExecution> findByJobId(UUID jobId) {
        return jdbc.sql("SELECT * FROM job_executions WHERE job_id = :jobId ORDER BY started_at, id")
                .param("jobId", jobId)
                .query(ExecutionRepository::mapExecution)
                .list();
    }

    private static JobExecution mapExecution(ResultSet rs, int rowNum) throws SQLException {
        OffsetDateTime finishedAt = rs.getObject("finished_at", OffsetDateTime.class);
        return new JobExecution(
                rs.getObject("id", UUID.class),
                rs.getObject("job_id", UUID.class),
                rs.getString("node_id"),
                ExecutionStatus.valueOf(rs.getString("status")),
                rs.getString("error"),
                rs.getObject("started_at", OffsetDateTime.class).toInstant(),
                finishedAt == null ? null : finishedAt.toInstant());
    }

}
