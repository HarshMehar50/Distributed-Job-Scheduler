package org.example.distributedjobscheduler.execution;

import java.util.UUID;

record ClaimedJob(UUID jobId, UUID executionId, long fencingToken, String type, String payload) {
}
