package org.example.distributedjobscheduler.stats;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MultiGauge;
import io.micrometer.core.instrument.MultiGauge.Row;
import io.micrometer.core.instrument.Tags;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/*
  Publishes the state of the queues as metrics. The numbers cover the whole cluster and every node
  publishes the same ones, so queries must take their maximum and not their sum.
 */
@Component
class QueueMetrics {

    private final StatsRepository stats;
    private final MultiGauge jobs;
    private final MultiGauge oldestDue;
    private final AtomicLong deadJobs = new AtomicLong();

    QueueMetrics(StatsRepository stats, MeterRegistry registry) {
        this.stats = stats;
        jobs = MultiGauge.builder("scheduler.queue.jobs")
                .description("Unfinished jobs by queue and state").register(registry);
        oldestDue = MultiGauge.builder("scheduler.queue.oldest.due").baseUnit("seconds")
                .description("How long the longest-waiting due job has been due").register(registry);
        Gauge.builder("scheduler.dead.jobs", deadJobs, AtomicLong::get)
                .description("Jobs in the dead-letter state").register(registry);
    }

    @Scheduled(fixedDelayString = "${scheduler.metrics.refresh-interval:15s}")
    void refresh() {
        Stats current = stats.load();
        List<Row<?>> jobRows = new ArrayList<>();
        List<Row<?>> ageRows = new ArrayList<>();
        for (QueueStats queue : current.queues()) {
            jobRows.add(Row.of(Tags.of("queue", queue.queue(), "state", "due"), queue.due()));
            jobRows.add(Row.of(Tags.of("queue", queue.queue(), "state", "scheduled"), queue.scheduled()));
            jobRows.add(Row.of(Tags.of("queue", queue.queue(), "state", "running"), queue.running()));
            ageRows.add(Row.of(Tags.of("queue", queue.queue()), queue.oldestDueSeconds()));
        }
        jobs.register(jobRows, true);
        oldestDue.register(ageRows, true);
        deadJobs.set(current.deadJobs());
    }

}
