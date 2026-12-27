package org.example.distributedjobscheduler.schedule;

import com.fasterxml.jackson.annotation.JsonRawValue;
import java.time.Instant;
import java.util.UUID;

// A stored schedule. The payload is JSON text and is returned to clients as is.
public record Schedule(
        UUID id,
        String name,
        String cron,
        String timeZone,
        String type,
        @JsonRawValue String payload,
        int maxAttempts,
        int timeoutSeconds,
        String queue,
        int priority,
        MissedRunPolicy missedRunPolicy,
        OverlapPolicy overlapPolicy,
        boolean paused,
        Instant nextRunAt,
        Instant createdAt,
        Instant updatedAt) {
}
