package org.example.distributedjobscheduler.execution;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.example.distributedjobscheduler.execution.ActiveJob.Interruption;
import org.example.distributedjobscheduler.job.JobStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/*
  Claims due jobs and runs them. One polling thread claims only as many jobs as there are idle worker
  threads, so jobs never wait on a busy node while another node could run them.

  <p>A claimed job is leased to this node. Heartbeats renew the lease while the job runs, and also put
  jobs whose lease has expired, on any node, back in the queue.
 */
@Component
class JobWorker implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(JobWorker.class);
    private static final int MAX_ERROR_LENGTH = 4000;
    private static final int INTERRUPT_GRACE_SECONDS = 5;

    private final ExecutionRepository executions;
    private final NodeRepository nodes;
    private final JobHandlerRegistry handlers;
    private final WorkerProperties properties;
    private final JsonMapper json;
    private final JobMetrics metrics;
    private final String nodeId = hostName() + "-" + UUID.randomUUID().toString().substring(0, 8);

    private final Map<UUID, ActiveJob> active = new ConcurrentHashMap<>();

    private volatile boolean running;
    private volatile long lastHeartbeatNanos;
    private volatile Thread poller;
    private ExecutorService workers;
    private ScheduledThreadPoolExecutor timers;

    JobWorker(ExecutionRepository executions, NodeRepository nodes, JobHandlerRegistry handlers,
            WorkerProperties properties, JsonMapper json, JobMetrics metrics) {
        this.executions = executions;
        this.nodes = nodes;
        this.handlers = handlers;
        this.properties = properties;
        this.json = json;
        this.metrics = metrics;
        metrics.registerWorker(active, properties.concurrency());
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        lastHeartbeatNanos = System.nanoTime();
        ExecutorService pool = Executors.newFixedThreadPool(
                properties.concurrency(), Thread.ofPlatform().name("job-worker-", 1).factory());
        workers = pool;
        // Heartbeats and cancellation checks can each block a thread while they wait for the database.
        // The third one makes sure that timeouts and expired leases are still noticed.
        timers = new ScheduledThreadPoolExecutor(3, Thread.ofPlatform().name("job-timer-", 1).factory());
        timers.setRemoveOnCancelPolicy(true);
        long interval = properties.heartbeatInterval().toMillis();
        long pollInterval = properties.pollInterval().toMillis();
        timers.scheduleWithFixedDelay(this::heartbeat, 0, interval, TimeUnit.MILLISECONDS);
        timers.scheduleWithFixedDelay(this::interruptExpired, interval, interval, TimeUnit.MILLISECONDS);
        timers.scheduleWithFixedDelay(this::interruptCancelled, pollInterval, pollInterval, TimeUnit.MILLISECONDS);
        poller = Thread.ofPlatform().name("job-poller").start(() -> poll(pool));
        log.info("Node {} runs up to {} jobs at once, of types {}, from {}", nodeId, properties.concurrency(),
                handlers.types(), properties.queues().isEmpty() ? "all queues" : "queues " + properties.queues());
    }

    /*
      Stops claiming, then gives running jobs a limited time to finish. Jobs that do not make it are
      interrupted and go back in the queue. Leases are renewed until then.
     */
    @Override
    public synchronized void stop() {
        if (!running) {
            return;
        }
        running = false;
        poller.interrupt();
        try {
            // The poller must be done first: it may still be handing over jobs it just claimed.
            poller.join();
            workers.shutdown();
            if (!workers.awaitTermination(properties.shutdownTimeout().toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("Interrupting {} jobs that are still running after {}", active.size(), properties.shutdownTimeout());
                active.values().forEach(job -> job.interrupt(Interruption.SHUTDOWN));
                if (!workers.awaitTermination(INTERRUPT_GRACE_SECONDS, TimeUnit.SECONDS)) {
                    // Not released: they may still be doing work. Another node takes over once the lease expires.
                    log.warn("{} jobs ignored the interrupt", active.size());
                }
            }
        } catch (InterruptedException e) {
            active.values().forEach(job -> job.interrupt(Interruption.SHUTDOWN));
            Thread.currentThread().interrupt();
        } finally {
            timers.shutdownNow();
        }
        try {
            // A heartbeat that is still under way would mark the node as alive again.
            timers.awaitTermination(INTERRUPT_GRACE_SECONDS, TimeUnit.SECONDS);
            nodes.markStopped(nodeId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            log.warn("Could not record that this node stopped", e);
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    // Whether this node still looks for jobs and has reached the database within the last lease.
    boolean isHealthy() {
        Thread currentPoller = poller;
        return running && currentPoller != null && currentPoller.isAlive()
                && System.nanoTime() - lastHeartbeatNanos < properties.leaseDuration().toNanos();
    }

    String nodeId() {
        return nodeId;
    }

    private void poll(ExecutorService pool) {
        Semaphore idle = new Semaphore(properties.concurrency());
        Semaphore finished = new Semaphore(0);
        try {
            while (running) {
                idle.acquire();
                int free = 1 + idle.drainPermits();
                finished.drainPermits();
                // Taken before the claim, so this node never believes in a lease longer than the database does.
                long leaseEnd = leaseEndFromNow();
                List<ClaimedJob> claimed = claim(free);
                idle.release(free - claimed.size());
                for (ClaimedJob job : claimed) {
                    ActiveJob activeJob = new ActiveJob(job, leaseEnd);
                    active.put(job.executionId(), activeJob);
                    pool.execute(() -> {
                        try {
                            run(activeJob);
                        } finally {
                            active.remove(job.executionId());
                            idle.release();
                            finished.release();
                        }
                    });
                }
                // Fewer jobs than asked for means nothing else can start yet. A job that finishes may
                // make room in a full queue, so that ends the wait early.
                if (claimed.size() < free) {
                    finished.tryAcquire(properties.pollInterval().toMillis(), TimeUnit.MILLISECONDS);
                }
            }
        } catch (InterruptedException e) {
            // stop() was called.
        }
    }

    private List<ClaimedJob> claim(int limit) {
        try {
            return executions.claim(nodeId, handlers.types(), properties.queues(), limit, properties.leaseDuration());
        } catch (RuntimeException e) {
            if (running) {
                log.error("Could not claim jobs, trying again in {}", properties.pollInterval(), e);
            }
            return List.of();
        }
    }

    private void heartbeat() {
        try {
            nodes.heartbeat(nodeId);
            renewLeases();
            lastHeartbeatNanos = System.nanoTime();
            int recovered = executions.recoverExpired();
            if (recovered > 0) {
                metrics.executionsRecovered(recovered);
                log.warn("Put {} jobs with an expired lease back in the queue", recovered);
            }
            nodes.deleteUnseenForAWeek();
        } catch (RuntimeException e) {
            if (running) {
                log.error("Heartbeat failed, trying again in {}", properties.heartbeatInterval(), e);
            }
        }
    }

    private void renewLeases() {
        List<ActiveJob> renewing = active.values().stream().filter(ActiveJob::shouldRenewLease).toList();
        if (renewing.isEmpty()) {
            return;
        }
        long leaseEnd = leaseEndFromNow();
        Set<UUID> owned = executions.renewLeases(
                renewing.stream().map(ActiveJob::job).toList(), properties.leaseDuration());
        for (ActiveJob activeJob : renewing) {
            if (owned.contains(activeJob.job().jobId())) {
                activeJob.leaseRenewed(leaseEnd);
            } else if (activeJob.interrupt(Interruption.LEASE_LOST)) {
                log.warn("Interrupting job {}: it no longer belongs to this node", activeJob.job().jobId());
            }
        }
    }

    /** If this node cannot reach the database, others may already have taken its jobs over. */
    private void interruptExpired() {
        for (ActiveJob activeJob : active.values()) {
            if (activeJob.leaseExpired() && activeJob.interrupt(Interruption.LEASE_LOST)) {
                log.warn("Interrupting job {}: its lease could not be renewed in time", activeJob.job().jobId());
            }
        }
    }

    private void interruptCancelled() {
        List<ActiveJob> checking = List.copyOf(active.values());
        if (checking.isEmpty()) {
            return;
        }
        try {
            Set<UUID> cancelled = executions.findCancelRequested(checking.stream().map(ActiveJob::job).toList());
            for (ActiveJob activeJob : checking) {
                if (cancelled.contains(activeJob.job().jobId())) {
                    activeJob.interrupt(Interruption.CANCELLED);
                }
            }
        } catch (RuntimeException e) {
            if (running) {
                log.error("Could not check for cancelled jobs, trying again in {}", properties.pollInterval(), e);
            }
        }
    }

    private long leaseEndFromNow() {
        return System.nanoTime() + properties.leaseDuration().toNanos();
    }

    private void run(ActiveJob activeJob) {
        ClaimedJob job = activeJob.job();
        MDC.put("jobId", job.jobId().toString());
        MDC.put("executionId", job.executionId().toString());
        try {
            long start = System.nanoTime();
            Throwable failure = null;
            metrics.jobStarted(job);
            activeJob.handlerStarts();
            Future<?> timeout = timers.schedule(
                    () -> activeJob.interrupt(Interruption.TIMEOUT), job.timeoutSeconds(), TimeUnit.SECONDS);
            try {
                handlers.get(job.type()).handle(new JobContext(
                        job.jobId(), job.executionId(), job.fencingToken(), json.readTree(job.payload())));
            } catch (Throwable e) {
                failure = e;
            }
            Interruption interruption = activeJob.handlerEnds();
            timeout.cancel(false);
            Duration duration = Duration.ofNanos(System.nanoTime() - start);

            ExecutionStatus outcome = outcome(failure, interruption);
            metrics.jobEnded(job, outcome, duration);
            Optional<JobStatus> jobStatus = executions.finish(job, outcome, describe(failure, interruption, job),
                    retryDelay(outcome, failure, job));
            if (outcome == ExecutionStatus.FAILED) {
                log.warn("Attempt {} of job type {} failed", job.attempt(), job.type(), failure);
            }
            if (jobStatus.isPresent()) {
                log.info("Attempt {} of job type {} ended {} after {} ms, job is now {}",
                        job.attempt(), job.type(), outcome, duration.toMillis(), jobStatus.get());
            } else {
                metrics.resultRejected();
                log.warn("Result {} rejected: the job no longer belongs to this node", outcome);
            }
        } catch (RuntimeException e) {
            log.error("Could not save the job's result, so it will run again once its lease expires", e);
        } finally {
            MDC.clear();
        }
    }

    /** A handler that completes counts as succeeded, even if it was interrupted just before. */
    private static ExecutionStatus outcome(Throwable failure, Interruption interruption) {
        if (failure == null) {
            return ExecutionStatus.SUCCEEDED;
        }
        return interruption == null ? ExecutionStatus.FAILED : interruption.outcome;
    }

    // Returns null if the job must not be tried again.
    private Duration retryDelay(ExecutionStatus outcome, Throwable failure, ClaimedJob job) {
        if (outcome == ExecutionStatus.FAILED && failure instanceof PermanentFailureException) {
            return null;
        }
        return outcome == ExecutionStatus.FAILED || outcome == ExecutionStatus.TIMED_OUT
                ? properties.retryDelay(job.attempt())
                : Duration.ZERO;
    }

    private static String describe(Throwable failure, Interruption interruption, ClaimedJob job) {
        if (failure == null) {
            return null;
        }
        String reason = switch (interruption) {
            case null -> "";
            case TIMEOUT -> "Timed out after " + job.timeoutSeconds() + " s: ";
            case CANCELLED -> "Cancelled: ";
            case LEASE_LOST -> "The node lost its lease: ";
            case SHUTDOWN -> "The node shut down: ";
        };
        // Postgres text cannot contain the null character.
        String error = (reason + failure).replace("\u0000", "");
        return error.length() <= MAX_ERROR_LENGTH ? error : error.substring(0, MAX_ERROR_LENGTH);
    }

    private static String hostName() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return "unknown-host";
        }
    }

}
