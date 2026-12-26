package org.example.distributedjobscheduler.execution;

import java.util.UUID;

/** {@code attempt} is 1 for the first run of a job. */
record ClaimedJob(
        UUID jobId, UUID executionId, long fencingToken, int attempt, int timeoutSeconds, String type, String payload) {
}
