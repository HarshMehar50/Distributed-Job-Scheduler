# Distributed Job Scheduler: plan

## Core design

- **PostgreSQL is both the source of truth and the queue.** Nodes claim due jobs with
  `SELECT ... FOR UPDATE SKIP LOCKED`. No Kafka, Redis or ZooKeeper.
- **All nodes are identical.** Each one serves the API, schedules and runs jobs. No leader.
- **Execution is at-least-once.** A node can crash after doing the work but before recording it,
  so a job may run twice. Handlers must be idempotent.

## PRs

| PR | What it includes | Done when | Status |
|---|---|---|---|
| **1. Foundation and job API** | Postgres, Flyway, Docker Compose, Testcontainers, CI; `jobs` table, create/get/list endpoints, run now or at a set time, idempotency key | Submitting the same key twice creates one job, and CI passes | Done |
| **2. Job execution** | `SKIP LOCKED` claiming, worker pool, Java handler registry, execution history, job IDs in logs | Two pollers and 1,000 jobs: each job is claimed once | Done |
| **3. Crash recovery** | Node registry, leases, heartbeats, expired-lease reaper, fencing tokens, graceful shutdown | Killing a node mid-job makes another finish it, and the old node's late result is rejected | Done |
| **4. Failure handling** | Retries with backoff and jitter, timeouts, cancellation, dead-letter state and replay | A failing job retries on schedule, lands in dead-letter, and can be replayed | Done |
| **5. Recurring jobs** | Cron schedules, time zones, pause/resume, missed-run and overlap policies | Three nodes create exactly one job per cron tick | Done |
| **6a. Flow control** | Named queues, priorities, concurrency limits per queue and type, starvation protection | Limits hold across all nodes | Done |
| **6b. HTTP jobs and security** | HTTP callbacks, request signing, SSRF protection, API keys | Callbacks work, and unsafe targets are refused | Done |
| **7a. Monitoring and dashboard** | Metrics, Grafana, health checks, web dashboard | Queue length, start delay and failures are visible, and common operations need no command line | Done |
| **7b. Scale proof** | Multi-node load and node-kill tests, claim speed with a large blocked backlog, README | Load test results are published, with no lost jobs | Built and tested locally; CI runs when the PR is opened |

PRs 1-5 cover all the essentials.

## Out of scope for now

Job dependencies (DAGs), multi-tenancy, database sharding.

## Running locally

Needs JDK 21 (`JAVA_HOME`) and Docker.

```
docker compose up -d --wait
./mvnw spring-boot:run      # http://localhost:8090
./mvnw verify               # tests start their own Postgres
```

## Job API

| Endpoint | Behaviour |
|---|---|
| `POST /jobs` | Body: `type`, optional `payload` (JSON object) `runAt` (ISO time with offset; default now), `maxAttempts` (1-100, default 5) and `timeoutSeconds` (per attempt, default 3600), `queue` (default `default`), `priority` (0-9, default 5). Returns 201 |
| `GET /jobs/{id}` | One job, or 404 |
| `POST /jobs/{id}/cancel` | 200 if cancelled, 202 if running (its node is asked to stop it), 409 if already ended |
| `POST /jobs/{id}/replay` | Puts a `DEAD` job back in the queue with all its attempts; 409 for other jobs |
| `GET /jobs?status=&type=&queue=&scheduleId=&limit=&before=` | Newest first, `limit` 1-200 (default 50). Pass `nextBefore` as `before` for the next page |

Send an `Idempotency-Key` header to make `POST /jobs` safe to retry: the same request returns the
original job (200), a different request with that key is refused (409).

By default the app listens on `127.0.0.1` only. See Security for opening it to other machines.

## Job execution

To run a new job type, add a Spring bean that implements `JobHandler`. The built-in `log` type just
logs its payload. `GET /jobs/{id}/executions` lists a job's runs, oldest first.

| Setting | Default | Meaning |
|---|---|---|
| `scheduler.worker.concurrency` | 10 | Jobs one node runs at once |
| `scheduler.worker.queues` | all | Comma-separated queues this node takes jobs from |
| `scheduler.worker.poll-interval` | 1s | How often an idle node checks for due jobs |

- A node only claims types it has a handler for. Other types stay `PENDING`.

## Crash recovery

A claimed job is leased to its node, and heartbeats renew the lease while the job runs. If the node
dies, the lease expires and any other node puts the job back in the queue.

| Setting | Default | Meaning |
|---|---|---|
| `scheduler.worker.lease-duration` | 30s | How long a silent node keeps its jobs. Renewed three times per lease |
| `scheduler.worker.shutdown-timeout` | 20s | How long running jobs may take to finish on a normal stop |

- **Fencing:** each claim raises the job's `fencing_token`. A result from an older claim is refused.
  Handlers get the token too, so systems they write to can refuse late writes.
- **Losing a job:** a node that loses a lease, or cannot renew it in time, interrupts the handler.
  Handlers should therefore not ignore interrupts.
- **Normal stop:** the node stops claiming and waits for running jobs. Unfinished ones are
  interrupted and go back in the queue.
- **Execution statuses:** `LOST` means the lease expired, `INTERRUPTED` that the node gave the job up.
- `GET /nodes` lists nodes seen in the last week as `ALIVE`, `DEAD` or `STOPPED`.
- The built-in `sleep` type (payload `{"millis": 5000}`) is there for trying this out.

## Failure handling

A failed or timed-out attempt is retried until `maxAttempts` is used up. The job then becomes `DEAD`,
the dead-letter state: `GET /jobs?status=DEAD` lists those jobs, and replay runs one again.

| Setting | Default | Meaning |
|---|---|---|
| `scheduler.worker.retry-base-delay` | 5s | Wait after the first failure. Doubles with each attempt |
| `scheduler.worker.retry-max-delay` | 1h | Upper limit for the wait |

- **Jitter:** the actual wait is between half and all of the calculated delay.
- **Attempts:** failures, timeouts and lost leases count. Interruptions by a normal stop do not.
- **Timeouts and cancellation** interrupt the handler. If it finishes anyway, the job counts as
  succeeded. If it ignores the interrupt, its lease is no longer renewed, so the job can run elsewhere
  while the old handler still occupies its worker thread.
- **Cancelled jobs** are never retried and cannot be replayed.

## Recurring jobs

A schedule creates a normal job for each cron tick. The job's `runAt` is the time of the tick.

| Endpoint | Behaviour |
|---|---|
| `POST /schedules` | Body below. Returns 201, or 409 if the name is taken |
| `GET /schedules`, `GET /schedules/{id}` | All schedules by name, or one |
| `POST /schedules/{id}/pause`, `/resume` | Resume continues with the next tick; ticks during the pause are dropped |
| `DELETE /schedules/{id}` | Jobs that were already created are kept and still run |

| Field | Default | Meaning |
|---|---|---|
| `name`, `cron`, `type` | required | `cron` has five fields, or six starting with seconds |
| `timeZone` | `UTC` | For example `Asia/Kolkata` |
| `payload`, `maxAttempts`, `timeoutSeconds`, `queue`, `priority` | as for jobs | Used for every job the schedule creates |
| `missedRunPolicy` | `RUN_ONCE` | After downtime: one job for all missed ticks, or `SKIP` for none |
| `overlapPolicy` | `ALLOW` | `SKIP` drops a tick while an earlier job is pending (retries included) or running |

| Setting | Default | Meaning |
|---|---|---|
| `scheduler.schedule.poll-interval` | 1s | How often a node checks for due ticks |
| `scheduler.schedule.missed-after` | 1m | How late a tick must be to count as missed. Less late ticks all get their job |

- **Exactly one job per tick:** nodes lock a schedule while they create its job, and a unique index
  on schedule and tick backs that up. The job itself still runs at least once, like any other.
- **Clock changes:** a local time that is skipped in spring is left out that day. One that happens
  twice in autumn runs twice. Use `UTC` or another hour to avoid this.
- **Day of month and day of week:** if a cron expression sets both, both must match. Unix cron runs
  when either does.
- To change a schedule, delete it and create it again.

## Flow control

| Endpoint | Behaviour |
|---|---|
| `PUT /limits/queues/{name}`, `PUT /limits/types/{name}` | Body `{"maxRunning": 5}`. Sets how many jobs run at once on all nodes together. `0` stops new ones |
| `GET /limits` | All limits and how many jobs are running under each |
| `DELETE /limits/queues/{name}`, `DELETE /limits/types/{name}` | Removes the limit |

- **Queues** need no setup: a queue exists once a job names it. Without a limit it is unlimited.
- **Priority:** 9 goes first. Each level is worth five minutes of waiting, so a priority 0 job is
  ahead of any priority 9 job created more than 45 minutes after it and cannot starve.
- **Full queues and types** do not hold up other jobs.
- **While any limit exists**, nodes claim jobs one after another instead of in parallel. That is what
  makes the limits exact.
- **Long backlogs are cheap:** a claim jumps over full queues and jobs that are not due yet, however
  many there are. What it does pay for is the number of different combinations of queue, type and
  priority among pending jobs: about 0.01 ms each. A thousand are fine; do not create a queue for each
  of 100,000 users.
- **Handlers that ignore interrupts** can exceed a limit: their job stops counting once its lease
  expires, although the old handler is still running.

## Security

**API keys:** set `SCHEDULER_API_KEYS_<NAME>` to at least 32 random characters, one variable per client.
Requests then need the header `Authorization: Bearer <key>`. Every key gives full access. Changing keys
needs a restart; to replace one without downtime, run with the old and the new one for a while.

Without any key the API is open, and the app only starts if it listens on this machine alone. To listen
elsewhere, set a key and `SERVER_ADDRESS`. The app itself speaks plain HTTP, so put a reverse proxy with
HTTPS in front of it: otherwise keys can be read on the network.

## HTTP jobs

A job of type `http` calls a URL. Its payload:

| Field | Default | Meaning |
|---|---|---|
| `url` | required | `http` or `https`, without a user name, password or fragment |
| `method` | `POST` | `GET`, `POST`, `PUT`, `PATCH` or `DELETE` |
| `headers` | none | Object of text values. They are stored and shown by the job API, so avoid secrets |
| `body` | none | Any JSON, sent as `application/json` unless `headers` has another `Content-Type` |

- **Result:** 2xx is a success. 408, 425, 429, 5xx and connection problems are retried. Everything
  else, including redirects, makes the job `DEAD` at once.
- **Receivers must be idempotent.** `X-Scheduler-Job-Id` stays the same on every attempt, and
  `X-Scheduler-Fencing-Token` goes up.
- **Internal addresses are refused**, also when a public name leads to one. The scheduler ignores
  proxy settings, since a proxy would get around this check.

| Setting | Default | Meaning |
|---|---|---|
| `scheduler.http.allowed-hosts` | none | Internal host names that jobs may call anyway |
| `scheduler.http.connect-timeout` | 5s | |
| `scheduler.http.response-timeout` | 1m | How long the server may stay silent |
| `SCHEDULER_HTTP_SIGNINGSECRET` | none | At least 32 characters. Without it, requests are not signed |

**Checking a signature:** `X-Scheduler-Signature` is `v1=` and the hex HMAC-SHA256, keyed with the
secret, of these values joined by line breaks: `X-Scheduler-Timestamp`, `X-Scheduler-Job-Id`,
`X-Scheduler-Fencing-Token`, the method, the full URL as given in the job, and the raw body. The
receiver should compare in constant time and refuse timestamps (Unix seconds) that are more than a few
minutes old.

Handlers can throw `PermanentFailureException` to skip the remaining attempts.

## Dashboard

Every node serves it at its root address, for example http://localhost:8090. It shows jobs, schedules,
queues and nodes, and can cancel and replay jobs and pause, resume and delete schedules. If the API
needs a key, the page asks for it and keeps it until the tab is closed.

`GET /stats` returns the numbers behind it: unfinished jobs per queue and the count of dead jobs.

## Monitoring

| Path | Meaning |
|---|---|
| `/actuator/health/liveness` | The process works. Restart it if not |
| `/actuator/health/readiness` | The node can serve requests, so its database connection works |
| `/actuator/health` | All of it, including whether the node still claims jobs and renews its leases |
| `/actuator/prometheus` | Metrics. Needs an API key if there are any; the health checks never do |

To see the metrics in Grafana, with the nodes running on this computer on ports 8090 to 8092:

```
docker compose --profile monitoring up -d    # then open http://localhost:3000/d/scheduler
```

If the nodes use API keys, Prometheus needs one too: see `monitoring/prometheus.yml`. On Linux,
containers cannot reach nodes that listen on `127.0.0.1` only.

| Metric | Meaning |
|---|---|
| `scheduler_job_start_delay_seconds` | From when a job was due until it was claimed, by type |
| `scheduler_job_duration_seconds` | Run time, by type and outcome |
| `scheduler_queue_jobs`, `scheduler_queue_oldest_due_seconds` | Backlog per queue, for the 100 busiest |
| `scheduler_dead_jobs` | Jobs in the dead-letter state |
| `scheduler_worker_active`, `scheduler_worker_concurrency` | How busy a node is |
| `scheduler_schedule_ticks_total` | Cron ticks by result: `created`, `missed` or `overlap` |
| `scheduler_executions_recovered_total`, `scheduler_results_rejected_total` | Runs lost to crashed or cut-off nodes |

The queue metrics and `scheduler_dead_jobs` describe the whole cluster and are the same on every node,
so use `max` and not `sum`. They are up to 15 seconds old.

For logs as JSON, with the job and execution id as fields, set `LOGGING_STRUCTURED_FORMAT_CONSOLE=ecs`.

## Load tests

The [README](../README.md) has the results. `NodeKillTests` is part of the normal build: it kills two of
three real nodes while clients send jobs, and checks that each accepted job succeeds exactly once.

`./mvnw test -Dtest=LoadBenchmark` measures throughput, start delay and recovery in about six minutes.
It starts its own Postgres and nodes, and their logs are in `target/load`. Close other programs first.
