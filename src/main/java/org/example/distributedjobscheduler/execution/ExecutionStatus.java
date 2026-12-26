package org.example.distributedjobscheduler.execution;

public enum ExecutionStatus {
    RUNNING,
    SUCCEEDED,
    FAILED,
    TIMED_OUT,
    CANCELLED,
    /** The node stopped renewing its lease, usually because it crashed. */
    LOST,
    /** The node gave the job up, usually because it was shutting down. Does not count as an attempt. */
    INTERRUPTED
}
