package org.example.distributedjobscheduler.execution;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("scheduler.worker")
record WorkerProperties(
        @DefaultValue("10") int concurrency,
        @DefaultValue("1s") Duration pollInterval,
        @DefaultValue("30s") Duration leaseDuration,
        @DefaultValue("20s") Duration shutdownTimeout) {

    WorkerProperties {
        if (concurrency < 1) {
            throw new IllegalArgumentException("scheduler.worker.concurrency must be at least 1");
        }
        if (pollInterval.toMillis() < 1) {
            throw new IllegalArgumentException("scheduler.worker.poll-interval must be at least 1ms");
        }
        if (leaseDuration.toMillis() < 1000) {
            throw new IllegalArgumentException("scheduler.worker.lease-duration must be at least 1s");
        }
        if (shutdownTimeout.isNegative()) {
            throw new IllegalArgumentException("scheduler.worker.shutdown-timeout must not be negative");
        }
    }

    /** Several heartbeats fit in one lease, so a single failed one does not cost a node its jobs. */
    Duration heartbeatInterval() {
        return leaseDuration.dividedBy(3);
    }

}
