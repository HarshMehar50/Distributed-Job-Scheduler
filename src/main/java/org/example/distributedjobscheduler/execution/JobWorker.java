package org.example.distributedjobscheduler.execution;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Claims due jobs and runs them. One polling thread claims only as many jobs as there are idle worker
 * threads, so jobs never wait on a busy node while another node could run them.
 *
 * <p>A claimed job is leased to this node. Heartbeats renew the lease while the job runs, and also put
 * jobs whose lease has expired, on any node, back in the queue.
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
    private final String nodeId = hostName() + "-" + UUID.randomUUID().toString().substring(0, 8);

    private final Map<UUID, ActiveJob> active = new ConcurrentHashMap<>();

    private volatile boolean running;
    private Thread poller;
    private ExecutorService workers;
    private ScheduledExecutorService heartbeats;

    JobWorker(ExecutionRepository executions, NodeRepository nodes, JobHandlerRegistry handlers,
            WorkerProperties properties, JsonMapper json) {
        this.executions = executions;
        this.nodes = nodes;
        this.handlers = handlers;
        this.properties = properties;
        this.json = json;
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        ExecutorService pool = Executors.newFixedThreadPool(
                properties.concurrency(), Thread.ofPlatform().name("job-worker-", 1).factory());
        workers = pool;
        // Two threads, so leases that run out are noticed even while a heartbeat waits for the database.
        heartbeats = Executors.newScheduledThreadPool(2, Thread.ofPlatform().name("job-heartbeat-", 1).factory());
        long interval = properties.heartbeatInterval().toMillis();
        heartbeats.scheduleWithFixedDelay(this::heartbeat, 0, interval, TimeUnit.MILLISECONDS);
        heartbeats.scheduleWithFixedDelay(this::interruptExpired, interval, interval, TimeUnit.MILLISECONDS);
        poller = Thread.ofPlatform().name("job-poller").start(() -> poll(pool));
        log.info("Node {} runs up to {} jobs at once, of types {}", nodeId, properties.concurrency(), handlers.types());
    }

    /**
     * Stops claiming, then gives running jobs a limited time to finish. Jobs that do not make it are
     * interrupted and go back in the queue. Leases are renewed until the end.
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
                active.values().forEach(ActiveJob::interrupt);
                if (!workers.awaitTermination(INTERRUPT_GRACE_SECONDS, TimeUnit.SECONDS)) {
                    // Not released: they may still be doing work. Another node takes over once the lease expires.
                    log.warn("{} jobs ignored the interrupt", active.size());
                }
            }
        } catch (InterruptedException e) {
            active.values().forEach(ActiveJob::interrupt);
            Thread.currentThread().interrupt();
        } finally {
            heartbeats.shutdownNow();
        }
        try {
            // A heartbeat that is still under way would mark the node as alive again.
            heartbeats.awaitTermination(INTERRUPT_GRACE_SECONDS, TimeUnit.SECONDS);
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

    String nodeId() {
        return nodeId;
    }

    private void poll(ExecutorService pool) {
        Semaphore idle = new Semaphore(properties.concurrency());
        try {
            while (running) {
                idle.acquire();
                int free = 1 + idle.drainPermits();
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
                        }
                    });
                }
                // Fewer jobs than asked for means nothing else is due yet.
                if (claimed.size() < free) {
                    Thread.sleep(properties.pollInterval());
                }
            }
        } catch (InterruptedException e) {
            // stop() was called.
        }
    }

    private List<ClaimedJob> claim(int limit) {
        try {
            return executions.claim(nodeId, handlers.types(), limit, properties.leaseDuration());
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
            int recovered = executions.recoverExpired();
            if (recovered > 0) {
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
        List<ActiveJob> renewing = List.copyOf(active.values());
        if (renewing.isEmpty()) {
            return;
        }
        long leaseEnd = leaseEndFromNow();
        Set<UUID> owned = executions.renewLeases(
                renewing.stream().map(ActiveJob::job).toList(), properties.leaseDuration());
        for (ActiveJob activeJob : renewing) {
            if (owned.contains(activeJob.job().jobId())) {
                activeJob.leaseRenewed(leaseEnd);
            } else if (activeJob.interrupt()) {
                log.warn("Interrupting job {}: it no longer belongs to this node", activeJob.job().jobId());
            }
        }
    }

    /** If this node cannot reach the database, others may already have taken its jobs over. */
    private void interruptExpired() {
        for (ActiveJob activeJob : active.values()) {
            if (activeJob.leaseExpired() && activeJob.interrupt()) {
                log.warn("Interrupting job {}: its lease could not be renewed in time", activeJob.job().jobId());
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
            activeJob.handlerStarts();
            try {
                handlers.get(job.type()).handle(new JobContext(
                        job.jobId(), job.executionId(), job.fencingToken(), json.readTree(job.payload())));
            } catch (Throwable e) {
                failure = e;
            }
            boolean interrupted = activeJob.handlerEnds();
            long millis = (System.nanoTime() - start) / 1_000_000;

            boolean saved;
            if (failure == null) {
                saved = executions.finish(job, ExecutionStatus.SUCCEEDED, null);
                log.info("Job of type {} succeeded in {} ms", job.type(), millis);
            } else if (interrupted) {
                saved = executions.release(job, "The node gave the job up: " + describe(failure));
                log.warn("Job of type {} was interrupted after {} ms", job.type(), millis);
            } else {
                log.warn("Job of type {} failed after {} ms", job.type(), millis, failure);
                saved = executions.finish(job, ExecutionStatus.FAILED, describe(failure));
            }
            if (!saved) {
                log.warn("Result rejected: the job no longer belongs to this node");
            }
        } catch (RuntimeException e) {
            log.error("Could not save the job's result, so it will run again once its lease expires", e);
        } finally {
            MDC.clear();
        }
    }

    private static String describe(Throwable e) {
        // Postgres text cannot contain the null character.
        String error = e.toString().replace("\u0000", "");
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
