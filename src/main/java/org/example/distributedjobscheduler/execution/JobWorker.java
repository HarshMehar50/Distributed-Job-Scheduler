package org.example.distributedjobscheduler.execution;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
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
 */
@Component
class JobWorker implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(JobWorker.class);
    private static final int MAX_ERROR_LENGTH = 4000;
    // Below Spring's default limit of 30 seconds for stopping.
    private static final int STOP_TIMEOUT_SECONDS = 20;

    private final ExecutionRepository executions;
    private final JobHandlerRegistry handlers;
    private final WorkerProperties properties;
    private final JsonMapper json;
    private final String nodeId = hostName() + "-" + UUID.randomUUID().toString().substring(0, 8);

    private volatile boolean running;
    private Thread poller;
    private ExecutorService workers;

    JobWorker(ExecutionRepository executions, JobHandlerRegistry handlers, WorkerProperties properties, JsonMapper json) {
        this.executions = executions;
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
        poller = Thread.ofPlatform().name("job-poller").start(() -> poll(pool));
        log.info("Node {} runs up to {} jobs at once, of types {}", nodeId, properties.concurrency(), handlers.types());
    }

    /** Stops claiming, then gives running jobs a limited time to finish before interrupting them. */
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
            if (!workers.awaitTermination(STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                log.warn("Interrupting jobs that are still running after {} seconds", STOP_TIMEOUT_SECONDS);
                workers.shutdownNow();
                workers.awaitTermination(5, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            workers.shutdownNow();
            Thread.currentThread().interrupt();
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
                List<ClaimedJob> claimed = claim(free);
                idle.release(free - claimed.size());
                for (ClaimedJob job : claimed) {
                    pool.execute(() -> {
                        try {
                            run(job);
                        } finally {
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
            return executions.claim(nodeId, handlers.types(), limit);
        } catch (RuntimeException e) {
            if (running) {
                log.error("Could not claim jobs, trying again in {}", properties.pollInterval(), e);
            }
            return List.of();
        }
    }

    private void run(ClaimedJob job) {
        MDC.put("jobId", job.jobId().toString());
        MDC.put("executionId", job.executionId().toString());
        try {
            ExecutionStatus status = ExecutionStatus.SUCCEEDED;
            String error = null;
            long start = System.nanoTime();
            try {
                handlers.get(job.type()).handle(
                        new JobContext(job.jobId(), job.executionId(), json.readTree(job.payload())));
            } catch (Throwable e) {
                status = ExecutionStatus.FAILED;
                error = describe(e);
                log.warn("Job of type {} failed", job.type(), e);
            }
            // A handler may leave the interrupt flag set, which would make saving the result fail.
            Thread.interrupted();
            executions.finish(job, status, error);
            log.info("Job of type {} {} in {} ms", job.type(), status, (System.nanoTime() - start) / 1_000_000);
        } catch (RuntimeException e) {
            log.error("Could not save the job's result, so it stays RUNNING", e);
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
