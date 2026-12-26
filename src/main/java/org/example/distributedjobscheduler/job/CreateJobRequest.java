package org.example.distributedjobscheduler.job;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import java.time.Instant;
import tools.jackson.databind.node.ObjectNode;

/**
 * {@code payload} defaults to an empty object; without {@code runAt} the job is due immediately.
 * {@code maxAttempts} counts the first run, and {@code timeoutSeconds} applies to each attempt.
 */
public record CreateJobRequest(
        @NotNull
        @Pattern(regexp = "[A-Za-z0-9._-]{1,100}",
                message = "must be 1-100 letters, digits, dots, underscores or hyphens")
        String type,
        ObjectNode payload,
        Instant runAt,
        @Min(1) @Max(100) Integer maxAttempts,
        @Min(1) @Max(604_800) Integer timeoutSeconds) {

    private static final int DEFAULT_MAX_ATTEMPTS = 5;
    private static final int DEFAULT_TIMEOUT_SECONDS = 3600;

    public CreateJobRequest {
        maxAttempts = maxAttempts == null ? DEFAULT_MAX_ATTEMPTS : maxAttempts;
        timeoutSeconds = timeoutSeconds == null ? DEFAULT_TIMEOUT_SECONDS : timeoutSeconds;
    }

}
