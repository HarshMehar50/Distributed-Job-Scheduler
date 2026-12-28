package org.example.distributedjobscheduler.execution;

import java.time.Duration;
import java.util.UUID;

// attempt is 1 for the first run of a job. startDelay is how long the job had been due when it was claimed.
record ClaimedJob(
        UUID jobId, UUID executionId, long fencingToken, int attempt, int timeoutSeconds, Duration startDelay,
        String type, String payload) {
}
