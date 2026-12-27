package org.example.distributedjobscheduler.schedule;

import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/*
  Creates the jobs for due cron ticks. Every node does this. Creating a job and moving its schedule on
  to the next tick happen in one transaction, so a crash can neither lose a tick nor repeat it.
 */
@Component
class ScheduleRunner {

    private static final Logger log = LoggerFactory.getLogger(ScheduleRunner.class);

    private final ScheduleRepository schedules;
    private final ScheduleProperties properties;
    private final TransactionTemplate transaction;

    ScheduleRunner(ScheduleRepository schedules, ScheduleProperties properties, TransactionTemplate transaction) {
        this.schedules = schedules;
        this.properties = properties;
        this.transaction = transaction;
    }

    @Scheduled(fixedDelayString = "${scheduler.schedule.poll-interval:1s}")
    void runDue() {
        boolean more = true;
        while (more && !Thread.currentThread().isInterrupted()) {
            more = Boolean.TRUE.equals(transaction.execute(status -> runNextDue()));
        }
    }

    private boolean runNextDue() {
        Schedule schedule = schedules.lockNextDue().orElse(null);
        if (schedule == null) {
            return false;
        }
        Instant tick = schedule.nextRunAt();
        Instant now = schedules.now();
        Instant missedBefore = now.minus(properties.missedAfter());
        boolean missed = tick.isBefore(missedBefore);
        try {
            CronTicks ticks = new CronTicks(schedule.cron(), schedule.timeZone());
            Instant next;
            if (!missed) {
                // One tick at a time, so that a short delay does not drop any.
                next = ticks.after(tick);
            } else if (schedule.missedRunPolicy() == MissedRunPolicy.RUN_ONCE) {
                next = ticks.after(now);
            } else {
                next = ticks.after(missedBefore);
            }
            if (missed && schedule.missedRunPolicy() == MissedRunPolicy.SKIP) {
                log.warn("Schedule {} skipped its missed runs from {} until {}", schedule.name(), tick, missedBefore);
            } else if (!schedules.createJob(schedule)) {
                log.warn("Schedule {} skipped its run at {}: the previous job is unfinished", schedule.name(), tick);
            }
            schedules.setNextRun(schedule.id(), next);
        } catch (IllegalArgumentException e) {
            // Possible if this Java version does not know the time zone. It must not hold up other schedules.
            log.error("Pausing schedule {}: its next run cannot be calculated", schedule.name(), e);
            schedules.pause(schedule.id());
        }
        return true;
    }

}
