package org.example.distributedjobscheduler.execution;

/** A job this node has claimed, and the thread running it. */
class ActiveJob {

    private final ClaimedJob job;
    private volatile long leaseEndNanos;
    private Thread thread;
    private boolean interrupted;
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

    /** Called by the worker thread just before the handler. */
    synchronized void handlerStarts() {
        thread = Thread.currentThread();
        if (interrupted) {
            thread.interrupt();
        }
    }

    /**
     * Called by the worker thread right after the handler. Clears the interrupt flag so that it
     * affects neither saving the result nor the thread's next job.
     *
     * @return whether the worker interrupted the handler
     */
    synchronized boolean handlerEnds() {
        handlerDone = true;
        thread = null;
        Thread.interrupted();
        return interrupted;
    }

    /** Interrupts the handler, once. Returns false if that was already done or the handler has ended. */
    synchronized boolean interrupt() {
        if (interrupted || handlerDone) {
            return false;
        }
        interrupted = true;
        if (thread != null) {
            thread.interrupt();
        }
        return true;
    }

}
