package org.example.distributedjobscheduler.job;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import java.time.Instant;
import tools.jackson.databind.node.ObjectNode;

/** {@code payload} defaults to an empty object; without {@code runAt} the job is due immediately. */
public record CreateJobRequest(
        @NotNull
        @Pattern(regexp = "[A-Za-z0-9._-]{1,100}",
                message = "must be 1-100 letters, digits, dots, underscores or hyphens")
        String type,
        ObjectNode payload,
        Instant runAt) {
}
