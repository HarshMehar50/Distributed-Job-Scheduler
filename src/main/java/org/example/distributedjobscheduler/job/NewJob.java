package org.example.distributedjobscheduler.job;

import java.time.Instant;

// A job to store. Without {@code runAt} it is due immediately.
public record NewJob(
        String type, String payload, Instant runAt, int maxAttempts, int timeoutSeconds,
        String queue, int priority, String idempotencyKey) {

    public static final int DEFAULT_MAX_ATTEMPTS = 5;
    public static final int DEFAULT_TIMEOUT_SECONDS = 3600;
    public static final String DEFAULT_QUEUE = "default";
    public static final int DEFAULT_PRIORITY = 5;

}
