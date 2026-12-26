package org.example.distributedjobscheduler.execution;

import java.util.UUID;
import tools.jackson.databind.JsonNode;

/** What a handler gets to work with. {@code jobId} stays the same if the job runs again. */
public record JobContext(UUID jobId, UUID executionId, JsonNode payload) {
}
