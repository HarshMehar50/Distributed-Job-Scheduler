package org.example.distributedjobscheduler.execution;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.Map;
import org.springframework.stereotype.Component;

// Metrics about the jobs this node runs. Jobs are tagged by type only, because types are limited to the
// registered handlers.
@Component
class JobMetrics {

    private static final Duration[] DURATION_BUCKETS = seconds(0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30, 60, 300, 1800, 3600);
    private static final Duration[] DELAY_BUCKETS = seconds(0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 300, 900, 3600);

    private final MeterRegistry registry;
    private final Counter rejected;
    private final Counter recovered;

    JobMetrics(MeterRegistry registry) {
        this.registry = registry;
        rejected = Counter.builder("scheduler.results.rejected")
                .description("Results refused because the job belonged to another node by then").register(registry);
        recovered = Counter.builder("scheduler.executions.recovered")
                .description("Executions this node ended because their lease had expired").register(registry);
    }

    void registerWorker(Map<?, ?> activeJobs, int concurrency) {
        Gauge.builder("scheduler.worker.active", activeJobs, Map::size)
                .description("Jobs this node is running").register(registry);
        Gauge.builder("scheduler.worker.concurrency", () -> concurrency)
                .description("Jobs this node can run at once").register(registry);
    }

    void jobStarted(ClaimedJob job) {
        Timer.builder("scheduler.job.start.delay")
                .description("Time from when a job was due until it was claimed")
                .tag("type", job.type())
                .serviceLevelObjectives(DELAY_BUCKETS)
                .register(registry)
                .record(job.startDelay());
    }

    void jobEnded(ClaimedJob job, ExecutionStatus outcome, Duration duration) {
        Timer.builder("scheduler.job.duration")
                .description("Time a handler took")
                .tag("type", job.type())
                .tag("outcome", outcome.name())
                .serviceLevelObjectives(DURATION_BUCKETS)
                .register(registry)
                .record(duration);
    }

    void resultRejected() {
        rejected.increment();
    }

    void executionsRecovered(int count) {
        recovered.increment(count);
    }

    private static Duration[] seconds(double... seconds) {
        Duration[] durations = new Duration[seconds.length];
        for (int i = 0; i < seconds.length; i++) {
            durations[i] = Duration.ofMillis(Math.round(seconds[i] * 1000));
        }
        return durations;
    }

}
