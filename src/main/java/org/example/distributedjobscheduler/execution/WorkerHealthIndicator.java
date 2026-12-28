package org.example.distributedjobscheduler.execution;

import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

// Reports a node as down if it no longer claims jobs or cannot renew its leases.
@Component
class WorkerHealthIndicator implements HealthIndicator {

    private final JobWorker worker;

    WorkerHealthIndicator(JobWorker worker) {
        this.worker = worker;
    }

    @Override
    public Health health() {
        return worker.isHealthy() ? Health.up().build() : Health.down().build();
    }

}
