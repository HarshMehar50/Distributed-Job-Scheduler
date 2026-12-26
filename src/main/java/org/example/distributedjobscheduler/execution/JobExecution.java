package org.example.distributedjobscheduler.execution;

import java.time.Instant;
import java.util.UUID;

/** One run of a job on one node. {@code finishedAt} is null while it runs, {@code error} unless it failed. */
public record JobExecution(
        UUID id,
        UUID jobId,
        String nodeId,
        ExecutionStatus status,
        String error,
        Instant startedAt,
        Instant finishedAt) {
}
