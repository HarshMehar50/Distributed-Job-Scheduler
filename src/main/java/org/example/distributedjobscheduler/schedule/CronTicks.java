package org.example.distributedjobscheduler.schedule;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import org.springframework.scheduling.support.CronExpression;

// The points in time a cron expression matches in a time zone.
class CronTicks {

    private final CronExpression cron;
    private final ZoneId zone;

    /*
      Accepts Spring's six fields, starting with seconds, and the usual five, which run at second 0.
      Throws IllegalArgumentException if the expression or the time zone is invalid.
     */
    CronTicks(String cron, String timeZone) {
        boolean fiveFields = cron.strip().split("\\s+").length == 5;
        this.cron = CronExpression.parse(fiveFields ? "0 " + cron : cron);
        try {
            this.zone = ZoneId.of(timeZone);
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("Unknown time zone '" + timeZone + "'", e);
        }
    }

    // Throws IllegalArgumentException if there is no later tick, as for February 30th.
    Instant after(Instant instant) {
        ZonedDateTime next = cron.next(instant.atZone(zone));
        if (next == null) {
            throw new IllegalArgumentException("The cron expression never matches a date");
        }
        return next.toInstant();
    }

}
