package org.example.distributedjobscheduler.job;

public enum JobStatus {
    /** Waiting for its first run or for a retry. */
    PENDING,
    RUNNING,
    SUCCEEDED,
    /** The dead-letter state: every attempt failed. Runs again only if it is replayed. */
    DEAD,
    CANCELLED
}
