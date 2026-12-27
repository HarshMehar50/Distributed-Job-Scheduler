package org.example.distributedjobscheduler.schedule;

// What to do about ticks that passed while no node was running.
public enum MissedRunPolicy {
    // Create one job for all of them together.
    RUN_ONCE,
    SKIP
}
