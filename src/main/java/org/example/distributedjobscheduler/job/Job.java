package org.example.distributedjobscheduler.job;

import com.fasterxml.jackson.annotation.JsonRawValue;
import java.time.Instant;
import java.util.UUID;

/** A stored job. {@code payload} is JSON text and is returned to clients as is. */
public record Job(
        UUID id,
        String type,
        @JsonRawValue String payload,
        JobStatus status,
        Instant runAt,
        String idempotencyKey,
        Instant createdAt,
        Instant updatedAt) {
}
