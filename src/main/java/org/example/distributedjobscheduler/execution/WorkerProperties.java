package org.example.distributedjobscheduler.execution;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("scheduler.worker")
record WorkerProperties(@DefaultValue("10") int concurrency, @DefaultValue("1s") Duration pollInterval) {

    WorkerProperties {
        if (concurrency < 1) {
            throw new IllegalArgumentException("scheduler.worker.concurrency must be at least 1");
        }
        if (pollInterval.toMillis() < 1) {
            throw new IllegalArgumentException("scheduler.worker.poll-interval must be at least 1ms");
        }
    }

}
