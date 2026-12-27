package org.example.distributedjobscheduler.schedule;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("scheduler.schedule")
record ScheduleProperties(@DefaultValue("1s") Duration pollInterval, @DefaultValue("1m") Duration missedAfter) {

    ScheduleProperties {
        if (pollInterval.toMillis() < 1) {
            throw new IllegalArgumentException("scheduler.schedule.poll-interval must be at least 1ms");
        }
        // Otherwise ticks would count as missed just because the last check was a moment too early.
        if (missedAfter.compareTo(pollInterval.multipliedBy(2)) < 0) {
            throw new IllegalArgumentException("scheduler.schedule.missed-after must be at least twice the poll-interval");
        }
    }

}
