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
| **2. Job execution** | `SKIP LOCKED` claiming, worker pool, Java handler registry, execution history, job IDs in logs | Two pollers and 1,000 jobs: each job is claimed once | Built and tested locally; CI runs when the PR is opened |
| **3. Crash recovery** | Node registry, leases, heartbeats, expired-lease reaper, fencing tokens, graceful shutdown | Killing a node mid-job makes another finish it, and the old node's late result is rejected | Not started |
| **4. Failure handling** | Retries with backoff and jitter, timeouts, cancellation, dead-letter state and replay | A failing job retries on schedule, lands in dead-letter, and can be replayed | Not started |
| **5. Recurring jobs** | Cron schedules, time zones, pause/resume, missed-run and overlap policies | Three nodes create exactly one job per cron tick | Not started |
| **6. Flow control, HTTP jobs and security** | Named queues, priorities, concurrency limits; HTTP callbacks, request signing, SSRF protection, API keys | Limits hold across all nodes, and unsafe callback targets are refused | Not started |
| **7. Operations and scale proof** | Metrics, Grafana, health checks, dashboard, multi-node load and node-kill tests, README | Load test results are published, with no lost jobs | Not started |

PRs 1-5 cover all the essentials. Until API keys arrive in PR 6, run the scheduler only on a
local machine or private network.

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
| `POST /jobs` | Body: `type`, optional `payload` (JSON object) and `runAt` (ISO time with offset; default now). Returns 201 |
| `GET /jobs/{id}` | One job, or 404 |
| `GET /jobs?status=&type=&limit=&before=` | Newest first, `limit` 1-200 (default 50). Pass `nextBefore` as `before` for the next page |

Send an `Idempotency-Key` header to make `POST /jobs` safe to retry: the same request returns the
original job (200), a different request with that key is refused (409).

The app listens on `127.0.0.1` only, because there is no authentication until PR 6. Set
`SERVER_ADDRESS` to override.

## Job execution

To run a new job type, add a Spring bean that implements `JobHandler`. The built-in `log` type just
logs its payload. `GET /jobs/{id}/executions` lists a job's runs, oldest first.

| Setting | Default | Meaning |
|---|---|---|
| `scheduler.worker.concurrency` | 10 | Jobs one node runs at once |
| `scheduler.worker.poll-interval` | 1s | How often an idle node checks for due jobs |

- A node only claims types it has a handler for. Other types stay `PENDING`.
- A failed job is final until retries arrive in PR 4.
- If a node dies mid-job, the job stays `RUNNING` until PR 3 adds recovery. A normal stop gives
  running jobs 20 seconds to finish, then interrupts them, which records them as failed.
