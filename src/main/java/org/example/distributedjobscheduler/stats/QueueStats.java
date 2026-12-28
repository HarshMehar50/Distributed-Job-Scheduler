package org.example.distributedjobscheduler.stats;

/*
  The unfinished jobs of one queue. Due jobs could start now, scheduled ones wait for their time or for a
  retry. oldestDueSeconds is how long the longest-waiting due job has been due.
 */
public record QueueStats(String queue, long due, long scheduled, long running, double oldestDueSeconds) {
}
