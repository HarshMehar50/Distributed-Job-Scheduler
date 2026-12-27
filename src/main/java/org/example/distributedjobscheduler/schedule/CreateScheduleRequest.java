package org.example.distributedjobscheduler.schedule;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import org.example.distributedjobscheduler.job.NewJob;
import tools.jackson.databind.node.ObjectNode;

// type, payload, maxAttempts, timeoutSeconds, queue and priority are used for every job the schedule creates.
public record CreateScheduleRequest(
        @NotNull @Pattern(regexp = NAME, message = NAME_MESSAGE) String name,
        @NotNull @Size(max = 200) String cron,
        @Size(max = 100) String timeZone,
        @NotNull @Pattern(regexp = NAME, message = NAME_MESSAGE) String type,
        ObjectNode payload,
        @Min(1) @Max(100) Integer maxAttempts,
        @Min(1) @Max(604_800) Integer timeoutSeconds,
        @Pattern(regexp = NAME, message = NAME_MESSAGE) String queue,
        @Min(0) @Max(9) Integer priority,
        MissedRunPolicy missedRunPolicy,
        OverlapPolicy overlapPolicy) {

    private static final String NAME = "[A-Za-z0-9._-]{1,100}";
    private static final String NAME_MESSAGE = "must be 1-100 letters, digits, dots, underscores or hyphens";

    public CreateScheduleRequest {
        timeZone = timeZone == null ? "UTC" : timeZone;
        maxAttempts = maxAttempts == null ? NewJob.DEFAULT_MAX_ATTEMPTS : maxAttempts;
        timeoutSeconds = timeoutSeconds == null ? NewJob.DEFAULT_TIMEOUT_SECONDS : timeoutSeconds;
        queue = queue == null ? NewJob.DEFAULT_QUEUE : queue;
        priority = priority == null ? NewJob.DEFAULT_PRIORITY : priority;
        missedRunPolicy = missedRunPolicy == null ? MissedRunPolicy.RUN_ONCE : missedRunPolicy;
        overlapPolicy = overlapPolicy == null ? OverlapPolicy.ALLOW : overlapPolicy;
    }

}
