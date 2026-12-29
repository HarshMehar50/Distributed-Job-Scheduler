# Distributed Job Scheduler

Runs jobs now, at a set time or on a cron schedule, on any number of identical nodes. The only thing it
needs besides Java is PostgreSQL, which is both the database and the queue.

- **No lost jobs:** if a node dies, another one takes over its jobs. Late results of the old node are refused.
- **Failure handling:** retries with backoff, timeouts, cancellation, and a dead-letter state with replay.
- **Cron schedules** with time zones. Any number of nodes create exactly one job per tick.
- **Flow control:** queues, priorities, and limits on how many jobs run at once in the whole cluster.
- **HTTP jobs** with signed requests that cannot reach internal addresses, and Java handlers for the rest.
- **Operations:** web dashboard, health checks, Prometheus metrics and a Grafana dashboard.

Jobs run **at least once**: a node can crash after doing the work but before recording it, and the job
then runs again. Handlers must be able to cope with that.

## Try it

Needs JDK 21 (`JAVA_HOME`) and Docker.

```
docker compose up -d --wait
./mvnw spring-boot:run
```

On Windows, use `.\mvnw.cmd` instead of `./mvnw`. The dashboard is then at http://localhost:8090.
Create a job, and a schedule that creates one every ten seconds:

```
curl -H "Content-Type: application/json" -d '{"type":"log","payload":{"hello":"world"}}' http://localhost:8090/jobs

curl -H "Content-Type: application/json" -d '{"name":"tick","cron":"*/10 * * * * *","type":"log"}' http://localhost:8090/schedules
```

For a second node, run the app again with the environment variable `SERVER_PORT=8091`.

## Adding a job type

Add a Spring bean. Its `type` is what clients put in `POST /jobs`.

```java
@Component
class WelcomeMailHandler implements JobHandler {

    @Override
    public String type() {
        return "welcome-mail";
    }

    @Override
    public void handle(JobContext context) throws Exception {
        String address = context.payload().required("address").asString();
        // Throwing an exception makes the job retry.
    }

}
```

## How it works

```mermaid
flowchart LR
    client[Clients and dashboard] -->|HTTP API| node1[Node 1]
    client --> node2[Node 2]
    client --> node3[Node 3]
    node1 & node2 & node3 <-->|claim, renew lease, record result| db[(PostgreSQL)]
    node1 & node2 & node3 -->|HTTP jobs| target[Your services]
```

1. A node that has a free worker claims due jobs with `SELECT ... FOR UPDATE SKIP LOCKED`, so two nodes
   never claim the same one and do not wait for each other.
2. A claim is a lease of 30 seconds, renewed while the job runs. If the node dies, the lease expires and
   another node puts the job back in the queue.
3. Each claim also raises the job's fencing token. A node that was only cut off and comes back has an
   old token, so its result is refused.

There is no leader: every node serves the API, creates cron jobs and runs jobs.

## Load tests

Three nodes and Postgres on one laptop (Core i5-12500H, 16 GB, Docker Desktop), 10 workers per node:

| Test | Result |
|---|---|
| 5 nodes killed without warning, one after another, while 4,000 jobs run | All 4,000 succeeded, once each. 40 runs were cut off and repeated |
| Start delay at 200 jobs/s | Median 8 ms, 95% under 570 ms, highest 670 ms |

Throughput with jobs that do nothing, so this is the cost of the scheduler itself. Each was measured
three times:

| Setup | Jobs per second |
|---|---|
| 1 node | 410 - 515 |
| 2 nodes | 348 - 979 |
| 3 nodes | 862 - 1,422 |
| 3 nodes, a concurrency limit exists | 226 - 620 |
| 3 nodes, a limit, and 200,000 older jobs waiting in a full queue | 477 - 593 (113 before the claim query was improved) |
| 3 nodes, 200,000 urgent jobs that are not due yet | 1,155 - 1,445 |
| 3 nodes, jobs in 1,000 other queues | 686 - 821 |

- **The disk sets the pace.** Every claim and result is a commit that waits for the disk, and this
  laptop's disk took between 2 and 14 ms for that from one moment to the next. This is why the ranges
  are wide. Do not read small differences into them, and measure on your own hardware.
- **Start delay** comes from idle nodes checking for jobs once a second. `scheduler.worker.poll-interval`
  shortens it, for more queries.

## Tests

`./mvnw verify` runs all tests, with a Postgres they start themselves. One of them kills real nodes
while they accept and run jobs. `./mvnw test -Dtest=LoadBenchmark` runs the load tests above.

## More

[docs/PLAN.md](docs/PLAN.md) describes the API, all settings, and the details of each part. Set API keys
before you let other machines reach the app: see its Security section.
