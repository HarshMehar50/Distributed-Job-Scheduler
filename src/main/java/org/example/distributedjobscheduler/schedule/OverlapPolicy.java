package org.example.distributedjobscheduler.schedule;

// What to do about a tick while an earlier job of the schedule is still pending or running.
public enum OverlapPolicy {
    ALLOW,
    SKIP
}
