package org.example.distributedjobscheduler.job;

import java.time.Instant;

/** A job to store. Without {@code runAt} it is due immediately. */
public record NewJob(
        String type, String payload, Instant runAt, int maxAttempts, int timeoutSeconds, String idempotencyKey) {
}
