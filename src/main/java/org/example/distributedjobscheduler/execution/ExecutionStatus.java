package org.example.distributedjobscheduler.execution;

public enum ExecutionStatus {
    RUNNING,
    SUCCEEDED,
    FAILED,
    /** The node stopped renewing its lease, usually because it crashed. The job runs again. */
    LOST,
    /** The node gave the job up, usually because it was shutting down. The job runs again. */
    INTERRUPTED
}
