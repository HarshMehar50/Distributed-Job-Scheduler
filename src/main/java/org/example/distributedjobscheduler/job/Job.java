package org.example.distributedjobscheduler.job;

import com.fasterxml.jackson.annotation.JsonRawValue;
import java.time.Instant;
import java.util.UUID;

/*
  A stored job. {@code payload} is JSON text and is returned to clients as is. {@code nextAttemptAt} is
  set only while the job is pending.
 */
public record Job(
        UUID id,
        String type,
        @JsonRawValue String payload,
        JobStatus status,
        Instant runAt,
        Instant nextAttemptAt,
        int attempts,
        int maxAttempts,
        int timeoutSeconds,
        String queue,
        int priority,
        boolean cancelRequested,
        String idempotencyKey,
        UUID scheduleId,
        Instant createdAt,
        Instant updatedAt) {
}
