package org.example.distributedjobscheduler.execution;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.example.distributedjobscheduler.job.JobStatus;
import org.example.distributedjobscheduler.limit.LimitRepository;
import org.example.distributedjobscheduler.limit.LimitScope;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;

@Repository
class ExecutionRepository {

    private record Candidate(UUID id, String queue, String type) {
    }

    private final JdbcClient jdbc;
    private final LimitRepository limits;
    private final TransactionTemplate transaction;

    ExecutionRepository(JdbcClient jdbc, LimitRepository limits, TransactionTemplate transaction) {
        this.jdbc = jdbc;
        this.limits = limits;
        this.transaction = transaction;
    }

    /*
      Marks up to limit due jobs as running, leases them to this node and records an execution for each.
      Only jobs of the given types are claimed, and only from the given queues unless there are none
      given. It is one transaction, so it happens completely or not at all. SKIP LOCKED makes nodes that
      claim at the same time pass over each other's rows instead of waiting or claiming them twice.
     */
    List<ClaimedJob> claim(String nodeId, Set<String> types, Set<String> queues, int limit, Duration lease) {
        return transaction.execute(status -> {
            limits.lockAll();
            // A separate statement after the lock, so that it sees what the previous claim did.
            List<UUID> picked = pick(types, queues, limit, new LimitTracker(limits.list()));
            return picked.isEmpty() ? List.of() : start(nodeId, picked, lease);
        });
    }

    /*
      Chooses and locks jobs by rank. A job whose queue or type is full does not hold up those behind it:
      its queue or type is left out of the next round. A round can also come up short because other nodes
      have locked some of the jobs. Each round looks at jobs that no earlier one did, so this ends.
     */
    private List<UUID> pick(Set<String> types, Set<String> queues, int limit, LimitTracker tracker) {
        List<UUID> picked = new ArrayList<>();
        List<UUID> seen = new ArrayList<>();
        while (picked.size() < limit) {
            int missing = limit - picked.size();
            // Some more than needed, for those that other nodes are claiming right now.
            int wanted = 2 * missing + 20;
            List<UUID> due = findDue(types, queues, tracker, seen, wanted);
            List<Candidate> locked = due.isEmpty() ? List.of() : lock(due, missing);
            for (Candidate candidate : locked) {
                if (tracker.tryStart(candidate.queue(), candidate.type())) {
                    picked.add(candidate.id());
                }
            }
            if (locked.size() == missing) {
                locked.forEach(candidate -> seen.add(candidate.id()));
            } else if (due.size() == wanted) {
                seen.addAll(due);
            } else {
                break;
            }
        }
        return picked;
    }

    /*
      Returns the first due jobs by rank, without locking them. Jobs with the same queue, type and
      priority form a lane. The recursive part jumps from one lane to the next in the index, however many
      jobs each has. Within a lane, the rank has the same order as next_attempt_at.
     */
    private List<UUID> findDue(Set<String> types, Set<String> queues, LimitTracker tracker, List<UUID> seen, int limit) {
        return jdbc.sql("""
                        WITH RECURSIVE lanes AS (
                            (SELECT queue, type, priority FROM jobs WHERE status = 'PENDING'
                             ORDER BY queue, type, priority LIMIT 1)
                            UNION ALL
                            SELECT following.* FROM lanes CROSS JOIN LATERAL (
                                SELECT queue, type, priority FROM jobs
                                WHERE status = 'PENDING'
                                  AND (queue, type, priority) > (lanes.queue, lanes.type, lanes.priority)
                                ORDER BY queue, type, priority LIMIT 1
                            ) AS following
                        )
                        SELECT due.id FROM lanes CROSS JOIN LATERAL (
                            SELECT id, job_rank(next_attempt_at, priority) AS rank FROM jobs
                            WHERE status = 'PENDING' AND next_attempt_at <= now()
                              AND queue = lanes.queue AND type = lanes.type AND priority = lanes.priority
                              AND id <> ALL (CAST(:seen AS uuid[]))
                            ORDER BY next_attempt_at LIMIT :limit
                        ) AS due
                        WHERE lanes.type = ANY (:types)
                          AND (cardinality(CAST(:queues AS text[])) = 0 OR lanes.queue = ANY (:queues))
                          AND lanes.type <> ALL (:fullTypes)
                          AND lanes.queue <> ALL (:fullQueues)
                        ORDER BY due.rank LIMIT :limit
                        """)
                .param("types", types.toArray(String[]::new))
                .param("queues", queues.toArray(String[]::new))
                .param("fullTypes", tracker.full(LimitScope.TYPE))
                .param("fullQueues", tracker.full(LimitScope.QUEUE))
                .param("seen", toArray(seen))
                .param("limit", limit)
                .query(UUID.class)
                .list();
    }

    // Locks the first of these jobs that are still due and not locked by another node.
    private List<Candidate> lock(List<UUID> due, int limit) {
        return jdbc.sql("""
                        SELECT id, queue, type FROM jobs
                        WHERE id = ANY (CAST(:due AS uuid[])) AND status = 'PENDING' AND next_attempt_at <= now()
                        ORDER BY job_rank(next_attempt_at, priority)
                        LIMIT :limit
                        FOR UPDATE SKIP LOCKED
                        """)
                .param("due", toArray(due))
                .param("limit", limit)
                .query((rs, rowNum) -> new Candidate(
                        rs.getObject("id", UUID.class), rs.getString("queue"), rs.getString("type")))
                .list();
    }

    private List<ClaimedJob> start(String nodeId, List<UUID> picked, Duration lease) {
        return jdbc.sql("""
                        WITH claimed AS (
                            UPDATE jobs SET status = 'RUNNING', updated_at = now(),
                                fencing_token = fencing_token + 1,
                                attempts = attempts + 1,
                                lease_expires_at = now() + :leaseMillis * interval '1 millisecond'
                            WHERE id = ANY (CAST(:picked AS uuid[]))
                            RETURNING id, fencing_token, attempts, timeout_seconds, type, payload,
                                      extract(epoch FROM now() - next_attempt_at) * 1000 AS delay_millis
                        ), started AS (
                            INSERT INTO job_executions (id, job_id, node_id)
                            SELECT gen_random_uuid(), id, :nodeId FROM claimed
                            RETURNING id, job_id
                        )
                        SELECT claimed.id AS job_id, started.id AS execution_id,
                               claimed.fencing_token, claimed.attempts, claimed.timeout_seconds,
                               claimed.type, claimed.payload, claimed.delay_millis
                        FROM claimed JOIN started ON started.job_id = claimed.id
                        """)
                .param("picked", toArray(picked))
                .param("leaseMillis", lease.toMillis())
                .param("nodeId", nodeId)
                .query((rs, rowNum) -> new ClaimedJob(
                        rs.getObject("job_id", UUID.class),
                        rs.getObject("execution_id", UUID.class),
                        rs.getLong("fencing_token"),
                        rs.getInt("attempts"),
                        rs.getInt("timeout_seconds"),
                        Duration.ofMillis(rs.getLong("delay_millis")),
                        rs.getString("type"),
                        rs.getString("payload")))
                .list();
    }

    // Extends the leases of these jobs and returns the ids of those this claim still owns.
    Set<UUID> renewLeases(Collection<ClaimedJob> claimed, Duration lease) {
        return new HashSet<>(jdbc.sql("""
                        UPDATE jobs SET lease_expires_at = now() + :leaseMillis * interval '1 millisecond'
                        FROM unnest(CAST(:ids AS uuid[]), CAST(:tokens AS bigint[])) AS mine (id, token)
                        WHERE jobs.id = mine.id AND jobs.fencing_token = mine.token AND jobs.status = 'RUNNING'
                        RETURNING jobs.id
                        """)
                .param("leaseMillis", lease.toMillis())
                .param("ids", toArray(claimed.stream().map(ClaimedJob::jobId).toList()))
                .param("tokens", claimed.stream().map(ClaimedJob::fencingToken).toArray(Long[]::new))
                .query(UUID.class)
                .list());
    }

    // Returns the ids of those running jobs that a client has asked to cancel.
    Set<UUID> findCancelRequested(Collection<ClaimedJob> claimed) {
        return new HashSet<>(jdbc.sql("""
                        SELECT id FROM jobs
                        WHERE id = ANY (CAST(:ids AS uuid[])) AND status = 'RUNNING' AND cancel_requested
                        """)
                .param("ids", toArray(claimed.stream().map(ClaimedJob::jobId).toList()))
                .query(UUID.class)
                .list());
    }

    /**
     * Records how an execution ended and decides what happens to its job. An interrupted execution does
     * not count as an attempt. Like every other statement here, this locks the job before its execution
     * to avoid deadlocks.
     *
     * @param retryDelay how long to wait before the next attempt if there is one, or null to not try again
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
                                    WHEN :outcome = 'INTERRUPTED' THEN 'PENDING'
                                    WHEN attempts < max_attempts AND CAST(:delayMillis AS bigint) IS NOT NULL THEN 'PENDING'
                                    ELSE 'DEAD' END,
                                attempts = CASE WHEN :outcome = 'INTERRUPTED' THEN attempts - 1 ELSE attempts END,
                                next_attempt_at = now() + COALESCE(CAST(:delayMillis AS bigint), 0) * interval '1 millisecond'
                            WHERE id = :jobId AND fencing_token = :token AND status = 'RUNNING'
                            RETURNING id, status
                        ), execution AS (
                            UPDATE job_executions SET status = :outcome, error = :error, finished_at = now()
                            FROM job WHERE job_executions.id = :executionId
                        )
                        SELECT status FROM job
                        """)
                .param("outcome", outcome.name())
                .param("delayMillis", retryDelay == null ? null : retryDelay.toMillis())
                .param("jobId", job.jobId())
                .param("token", job.fencingToken())
                .param("error", error)
                .param("executionId", job.executionId())
                .query((rs, rowNum) -> JobStatus.valueOf(rs.getString("status")))
                .optional();
    }

    /*
      Ends up to 100 executions whose lease has expired, and returns how many. Their jobs are due again
      at once unless they are out of attempts, which stops a job that crashes every node it runs on.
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

    // The driver has no direct way to pass a uuid[], so the statements cast it from text.
    private static String[] toArray(List<UUID> ids) {
        return ids.stream().map(UUID::toString).toArray(String[]::new);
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
