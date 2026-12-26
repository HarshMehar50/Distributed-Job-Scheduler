package org.example.distributedjobscheduler.execution;

import java.util.UUID;
import tools.jackson.databind.JsonNode;

/**
 * What a handler gets to work with. {@code jobId} stays the same if the job runs again, while
 * {@code fencingToken} goes up. A system the handler writes to can store the highest token it has seen
 * and refuse lower ones, which blocks late writes from a node that has lost the job.
 */
public record JobContext(UUID jobId, UUID executionId, long fencingToken, JsonNode payload) {
}
