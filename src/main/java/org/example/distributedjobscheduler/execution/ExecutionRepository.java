package org.example.distributedjobscheduler.execution;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.example.distributedjobscheduler.job.JobStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
class ExecutionRepository {

    private final JdbcClient jdbc;

    ExecutionRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Marks up to {@code limit} due jobs of the given types as running, leases them to this node and
     * records an execution for each. It is one statement, so it happens completely or not at all. SKIP
     * LOCKED makes nodes that claim at the same time pass over each other's rows instead of waiting or
     * claiming them twice.
     */
    List<ClaimedJob> claim(String nodeId, Set<String> types, int limit, Duration lease) {
        return jdbc.sql("""
                        WITH due AS (
                            SELECT id FROM jobs
                            WHERE status = 'PENDING' AND next_attempt_at <= now() AND type = ANY (:types)
                            ORDER BY next_attempt_at
                            LIMIT :limit
                            FOR UPDATE SKIP LOCKED
                        ), claimed AS (
                            UPDATE jobs SET status = 'RUNNING', updated_at = now(),
                                fencing_token = fencing_token + 1,
                                attempts = attempts + 1,
                                lease_expires_at = now() + :leaseMillis * interval '1 millisecond'
                            FROM due WHERE jobs.id = due.id
                            RETURNING jobs.id, jobs.fencing_token, jobs.attempts, jobs.timeout_seconds,
                                      jobs.type, jobs.payload
                        ), started AS (
                            INSERT INTO job_executions (id, job_id, node_id)
                            SELECT gen_random_uuid(), id, :nodeId FROM claimed
                            RETURNING id, job_id
                        )
                        SELECT claimed.id AS job_id, started.id AS execution_id,
                               claimed.fencing_token, claimed.attempts, claimed.timeout_seconds,
                               claimed.type, claimed.payload
                        FROM claimed JOIN started ON started.job_id = claimed.id
                        """)
                .param("types", types.toArray(String[]::new))
                .param("limit", limit)
                .param("leaseMillis", lease.toMillis())
                .param("nodeId", nodeId)
                .query((rs, rowNum) -> new ClaimedJob(
                        rs.getObject("job_id", UUID.class),
                        rs.getObject("execution_id", UUID.class),
                        rs.getLong("fencing_token"),
                        rs.getInt("attempts"),
                        rs.getInt("timeout_seconds"),
                        rs.getString("type"),
                        rs.getString("payload")))
                .list();
    }

    /** Extends the leases of these jobs and returns the ids of those this claim still owns. */
    Set<UUID> renewLeases(Collection<ClaimedJob> claimed, Duration lease) {
        return new HashSet<>(jdbc.sql("""
                        UPDATE jobs SET lease_expires_at = now() + :leaseMillis * interval '1 millisecond'
                        FROM unnest(CAST(:ids AS uuid[]), CAST(:tokens AS bigint[])) AS mine (id, token)
                        WHERE jobs.id = mine.id AND jobs.fencing_token = mine.token AND jobs.status = 'RUNNING'
                        RETURNING jobs.id
                        """)
                .param("leaseMillis", lease.toMillis())
                .param("ids", claimed.stream().map(job -> job.jobId().toString()).toArray(String[]::new))
                .param("tokens", claimed.stream().map(ClaimedJob::fencingToken).toArray(Long[]::new))
                .query(UUID.class)
                .list());
    }

    /** Returns the ids of those running jobs that a client has asked to cancel. */
    Set<UUID> findCancelRequested(Collection<ClaimedJob> claimed) {
        return new HashSet<>(jdbc.sql("""
                        SELECT id FROM jobs
                        WHERE id = ANY (CAST(:ids AS uuid[])) AND status = 'RUNNING' AND cancel_requested
                        """)
                .param("ids", claimed.stream().map(job -> job.jobId().toString()).toArray(String[]::new))
                .query(UUID.class)
                .list());
    }

    /**
     * Records how an execution ended and decides what happens to its job. An interrupted execution does
     * not count as an attempt. Like every other statement here, this locks the job before its execution
     * to avoid deadlocks.
     *
     * @param retryDelay how long to wait before the next attempt, if there is one
     * @return the job's new status, or empty if the job no longer belongs to this claim, in which case
     *     nothing is changed
     */
    Optional<JobStatus> finish(ClaimedJob job, ExecutionStatus outcome, String error, Duration retryDelay) {
        return jdbc.sql("""
                        WITH job AS (
                            UPDATE jobs SET lease_expires_at = NULL, updated_at = now(),
                                status = CASE
                                    WHEN :outcome = 'SUCCEEDED' THEN 'SUCCEEDED'
                                    WHEN :outcome = 'CANCELLED' OR cancel_requested THEN 'CANCELLED'
                                    WHEN :outcome = 'INTERRUPTED' OR attempts < max_attempts THEN 'PENDING'
                                    ELSE 'DEAD' END,
                                attempts = CASE WHEN :outcome = 'INTERRUPTED' THEN attempts - 1 ELSE attempts END,
                                next_attempt_at = now() + :delayMillis * interval '1 millisecond'
                            WHERE id = :jobId AND fencing_token = :token AND status = 'RUNNING'
                            RETURNING id, status
                        ), execution AS (
                            UPDATE job_executions SET status = :outcome, error = :error, finished_at = now()
                            FROM job WHERE job_executions.id = :executionId
                        )
                        SELECT status FROM job
                        """)
                .param("outcome", outcome.name())
                .param("delayMillis", retryDelay.toMillis())
                .param("jobId", job.jobId())
                .param("token", job.fencingToken())
                .param("error", error)
                .param("executionId", job.executionId())
                .query((rs, rowNum) -> JobStatus.valueOf(rs.getString("status")))
                .optional();
    }

    /**
     * Ends up to 100 executions whose lease has expired, and returns how many. Their jobs are due again
     * at once unless they are out of attempts, which stops a job that crashes every node it runs on.
     */
    int recoverExpired() {
        return jdbc.sql("""
                        WITH expired AS (
                            SELECT id FROM jobs
                            WHERE status = 'RUNNING' AND lease_expires_at < now()
                            ORDER BY lease_expires_at
                            LIMIT 100
                            FOR UPDATE SKIP LOCKED
                        ), recovered AS (
                            UPDATE jobs SET lease_expires_at = NULL, updated_at = now(),
                                status = CASE
                                    WHEN cancel_requested THEN 'CANCELLED'
                                    WHEN attempts < max_attempts THEN 'PENDING'
                                    ELSE 'DEAD' END
                            FROM expired WHERE jobs.id = expired.id
                            RETURNING jobs.id
                        )
                        UPDATE job_executions
                        SET status = 'LOST', error = 'The node stopped renewing its lease', finished_at = now()
                        FROM recovered
                        WHERE job_executions.job_id = recovered.id AND job_executions.status = 'RUNNING'
                        """)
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
