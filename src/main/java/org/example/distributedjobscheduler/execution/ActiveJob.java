package org.example.distributedjobscheduler.execution;

/** A job this node has claimed, and the thread running it. */
class ActiveJob {

    /** Why the worker interrupted a handler, and how that execution is recorded if the handler then fails. */
    enum Interruption {
        LEASE_LOST(ExecutionStatus.INTERRUPTED),
        SHUTDOWN(ExecutionStatus.INTERRUPTED),
        TIMEOUT(ExecutionStatus.TIMED_OUT),
        CANCELLED(ExecutionStatus.CANCELLED);

        final ExecutionStatus outcome;

        Interruption(ExecutionStatus outcome) {
            this.outcome = outcome;
        }
    }

    private final ClaimedJob job;
    private volatile long leaseEndNanos;
    private Thread thread;
    private Interruption interruption;
    private boolean handlerDone;

    ActiveJob(ClaimedJob job, long leaseEndNanos) {
        this.job = job;
        this.leaseEndNanos = leaseEndNanos;
    }

    ClaimedJob job() {
        return job;
    }

    void leaseRenewed(long leaseEndNanos) {
        this.leaseEndNanos = leaseEndNanos;
    }

    boolean leaseExpired() {
        return System.nanoTime() - leaseEndNanos > 0;
    }

    /**
     * An interrupted handler has the rest of its lease to stop. Not renewing it keeps a handler that
     * ignores interrupts from holding on to its job forever.
     */
    synchronized boolean shouldRenewLease() {
        return interruption == null || handlerDone;
    }

    /** Called by the worker thread just before the handler. */
    synchronized void handlerStarts() {
        thread = Thread.currentThread();
        if (interruption != null) {
            thread.interrupt();
        }
    }

    /**
     * Called by the worker thread right after the handler. Clears the interrupt flag so that it
     * affects neither saving the result nor the thread's next job.
     *
     * @return why the worker interrupted the handler, or null if it did not
     */
    synchronized Interruption handlerEnds() {
        handlerDone = true;
        thread = null;
        Thread.interrupted();
        return interruption;
    }

    /** Interrupts the handler, once. Returns false if that was already done or the handler has ended. */
    synchronized boolean interrupt(Interruption reason) {
        if (interruption != null || handlerDone) {
            return false;
        }
        interruption = reason;
        if (thread != null) {
            thread.interrupt();
        }
        return true;
    }

}
