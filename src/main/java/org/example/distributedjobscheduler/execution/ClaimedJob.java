package org.example.distributedjobscheduler.execution;

import java.util.UUID;

record ClaimedJob(UUID jobId, UUID executionId, String type, String payload) {
}
