package org.example.distributedjobscheduler.execution;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("scheduler.worker")
record WorkerProperties(
        @DefaultValue("10") int concurrency,
        @DefaultValue Set<String> queues,
        @DefaultValue("1s") Duration pollInterval,
        @DefaultValue("30s") Duration leaseDuration,
        @DefaultValue("20s") Duration shutdownTimeout,
        @DefaultValue("5s") Duration retryBaseDelay,
        @DefaultValue("1h") Duration retryMaxDelay) {

    WorkerProperties {
        require(concurrency >= 1, "concurrency must be at least 1");
        require(pollInterval.toMillis() >= 1, "poll-interval must be at least 1ms");
        require(leaseDuration.toMillis() >= 1000, "lease-duration must be at least 1s");
        require(!shutdownTimeout.isNegative(), "shutdown-timeout must not be negative");
        require(retryBaseDelay.toMillis() >= 1, "retry-base-delay must be at least 1ms");
        require(retryMaxDelay.compareTo(retryBaseDelay) >= 0, "retry-max-delay must not be below retry-base-delay");
    }

    /** Several heartbeats fit in one lease, so a single failed one does not cost a node its jobs. */
    Duration heartbeatInterval() {
        return leaseDuration.dividedBy(3);
    }

    /**
     * How long to wait after the given failed attempt (1 for the first). The delay doubles each time up
     * to the maximum, and a random part of up to half of it keeps jobs that failed together from all
     * retrying together.
     */
    Duration retryDelay(int failedAttempt) {
        long max = retryMaxDelay.toMillis();
        long delay = retryBaseDelay.toMillis();
        for (int i = 1; i < failedAttempt && delay < max; i++) {
            delay *= 2;
        }
        delay = Math.min(delay, max);
        return Duration.ofMillis(ThreadLocalRandom.current().nextLong(delay / 2, delay + 1));
    }

    private static void require(boolean valid, String message) {
        if (!valid) {
            throw new IllegalArgumentException("scheduler.worker." + message);
        }
    }

}
