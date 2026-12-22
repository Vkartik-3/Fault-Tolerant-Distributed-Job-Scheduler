# Fault-Tolerant Distributed Job Scheduler

A distributed job scheduler written in Go. Clients submit jobs with a run time
over HTTP. Jobs are stored in PostgreSQL, dispatched to a pool of workers over
gRPC, and recovered automatically if the worker running them dies.

Execution is **at least once**, and running a job is currently
**simulated by a 5-second wait**. See [Limitations](#limitations).

## Architecture

```mermaid
flowchart LR
    client([Client])
    scheduler["Scheduler<br/>HTTP :8081"]
    db[("PostgreSQL<br/>tasks table")]
    coordinator["Coordinator<br/>gRPC :8080"]
    w1["Worker 1"]
    w2["Worker 2"]
    w3["Worker 3"]

    client -->|"POST /schedule, GET /status"| scheduler
    scheduler -->|"insert, read"| db
    coordinator -->|"claim due tasks, write status,<br/>reap expired leases"| db
    coordinator -->|"SubmitTask, round-robin"| w1 & w2 & w3
    w1 & w2 & w3 -.->|"heartbeats, status,<br/>lease renewal"| coordinator
```

| Component | Responsibility | Code |
|---|---|---|
| Scheduler | Validates requests, stores tasks, reports status. Never talks to workers. | [pkg/scheduler](pkg/scheduler) |
| Coordinator | Tracks live workers, dispatches due tasks, records ownership, recovers lost tasks. | [pkg/coordinator](pkg/coordinator) |
| Worker | Registers by heartbeat, queues up to 100 tasks, runs 5 at a time. | [pkg/worker](pkg/worker) |
| PostgreSQL | Single source of truth for task state. | [pkg/db/setup.sql](pkg/db/setup.sql) |

### Life of a task

1. The scheduler inserts a row with `command` and `scheduled_at`.
2. Every 10 s the coordinator claims up to 100 tasks due within the next 30 s,
   using `FOR UPDATE SKIP LOCKED`. Coordinators scanning at the same time never
   claim the same row.
3. It sends each task to the next worker in round-robin order. If that fails, the
   task goes back to the queue for the next scan.
4. The worker claims the task with a conditional `UPDATE` that sets `worker_id`,
   `attempt_id` and a 2-minute lease. Only one attempt can hold a live lease.
5. While the task runs, the worker renews the lease every 30 s.
6. The worker reports `COMPLETE` or `FAILED`. The write succeeds only if that
   attempt still owns the task, so a stale worker cannot overwrite a newer result.

### Failure handling

| Failure | What happens |
|---|---|
| Worker dies | Heartbeats stop and the coordinator evicts it on the third 5 s check, 5–15 s after death. |
| Task was running on it | The lease expires (2 min). The reaper, which runs every minute, requeues the task. |
| Task was queued on it, not started | The reaper requeues it 5 min after dispatch (`STUCK_TASK_TIMEOUT_MINUTES`). |
| Worker shuts down cleanly | Running tasks are left to lease expiry and retried, not marked failed. |
| Coordinator restarts | Dispatch pauses. Workers keep sending heartbeats and re-register. |
| Claim reply is lost | The worker retries with the same attempt ID, which is accepted. |

## Measured results

Raw output, with the command, date, commit and machine for each run, is in
[results/local](results/local). Machine: Apple M3, 8 cores, 16 GB, Docker
28.3.2, with 3 workers. Where three values are shown, they are three separate runs.

| Metric | Local result | Source |
|---|---|---|
| Time to evict a worker killed with `SIGKILL` (10 trials) | median 11.609 s, range 9.591–14.492 s | [failover](results/local/failover.txt) |
| Throughput, 300 tasks, no failure | 2.761 / 2.757 / 2.761 tasks/s | runs [1](results/local/run1/throughput.txt), [2](results/local/run2/throughput.txt), [3](results/local/run3/throughput.txt) |
| Throughput, 300 tasks, one of three workers killed | 0.843 / 0.843 / 0.843 tasks/s | runs [1](results/local/run1/crash.txt), [2](results/local/run2/crash.txt), [3](results/local/run3/crash.txt) |
| Tasks completed after the kill | 300 / 300 / 300 of 300 | runs [1](results/local/run1/crash.txt), [2](results/local/run2/crash.txt), [3](results/local/run3/crash.txt) |
| Tasks recovered by the reaper | 33 / 33 / 34 | runs [1](results/local/run1/crash.txt), [2](results/local/run2/crash.txt), [3](results/local/run3/crash.txt) |
| Tasks started more than once after the kill | 5 / 5 / 5 | runs [1](results/local/run1/crash.txt), [2](results/local/run2/crash.txt), [3](results/local/run3/crash.txt) |
| Tasks run to completion more than once | 0 / 0 / 0 | runs [1](results/local/run1/crash.txt), [2](results/local/run2/crash.txt), [3](results/local/run3/crash.txt) |
| Scheduling latency at 2 tasks/s, due time to start | p50 6.051 s, p95 9.997 s | [latency](results/local/latency.txt) |
| HTTP submission, one burst of 1000 tasks, 20 clients | 4593 accepted/s, p95 9.9 ms | [submit](results/local/submit.txt) |
| HTTP submission, one sequential client | 4795 accepted/s | [Go benchmark](results/local/go-benchmark.txt) |
| Tests with the race detector | 26 passed, 0 failed, 0 races | [unit](results/local/tests-unit.txt), [integration](results/local/tests-integration.txt) |

How to read these:

- **Throughput is set by the simulated work.** Three workers running five 5-second
  tasks each can finish at most 3 tasks/s.
- **The crash figure includes recovery time.** Every task completed, but the last
  ones waited for the lease and stuck-task timeouts described above.
- **Latency is dominated by the 10-second scan interval.**
- The three throughput runs, and later the three crash runs, were each started
  together on one machine, each with its own stack. Their timers were therefore
  nearly in step, so the close agreement understates normal variation.

There are no Google Cloud results yet. They will be added to `results/gcp/` once
the stack has been deployed and measured there.

## How to run

### Docker Compose

Needs Docker with Compose v2.

```bash
cp .env.example .env          # then set POSTGRES_PASSWORD
docker compose up -d --build --wait

curl -X POST http://localhost:8081/schedule \
  -d '{"command": "echo hello", "scheduled_at": "2024-01-01T00:00:00Z"}'
curl "http://localhost:8081/status?task_id=<task_id from the reply>"

docker compose down           # the database stays in ./data
```

This starts three workers; set `WORKER_REPLICAS` to change that. PostgreSQL
(`5432`) and the coordinator (`8080`) are bound to `127.0.0.1` only.

### Without Docker

Needs Go 1.25+ and a PostgreSQL server.

```bash
createdb scheduler && psql -d scheduler -f pkg/db/setup.sql
export POSTGRES_USER=... POSTGRES_PASSWORD=... POSTGRES_DB=scheduler

go run ./cmd/coordinator      # each in its own terminal
go run ./cmd/scheduler
go run ./cmd/worker
```

### Tests

Docker must be running; the tests start their own PostgreSQL container. To use an
existing server instead, set `TEST_DATABASE_URL`. Each test creates and drops its
own database.

```bash
go test -race ./...
go test ./tests -run '^$' -bench . -benchtime 10s
```

### Benchmarks

With the stack up:

```bash
scripts/bench.sh results/local latency throughput failover crash submit
```

The script describes each scenario. `crash` takes about 8 minutes because it
waits for real recovery timeouts.

### Google Cloud

[deploy/gcp/README.md](deploy/gcp/README.md) covers setup, deployment on push to
`main`, cost, benchmarks and shutdown.

## HTTP API

| Request | Success | Errors |
|---|---|---|
| `POST /schedule` with `command` (up to 4096 bytes) and `scheduled_at` (RFC 3339) | `201` with `task_id` | `400`, `405`, `413`, `500` |
| `GET /status?task_id=<uuid>` | `200` with every column; unset values are `null` | `400`, `404`, `405`, `500` |
| `GET /healthz` | `200` | `503` if the database is unreachable |

Every response has an `X-Request-ID` header. A `500` body holds only a generic
message and that ID; the cause is in the scheduler's log under the same ID.

The internal gRPC API is defined in [api.proto](pkg/grpcapi/api.proto). After
editing it, run `pkg/grpcapi/build.sh`.

## Configuration

| Variable | Used by | Default |
|---|---|---|
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | scheduler, coordinator | required |
| `POSTGRES_HOST` | scheduler, coordinator | `localhost` |
| `SCAN_BATCH_SIZE` | coordinator | `100` tasks per scan |
| `STUCK_TASK_TIMEOUT_MINUTES` | coordinator | `5` |
| `WORKER_ADDRESS` | worker | listener address; `hostname` advertises the machine's hostname |

Ports are set with the flags `-scheduler_port`, `-coordinator_port`,
`-worker_port` and, for the worker's target, `-coordinator`.

## Limitations

- **Commands are not executed.** `processTask` waits 5 seconds and reports
  success. Running real commands would need sandboxing, timeouts and output
  capture first. All throughput figures here reflect that fixed 5 s.
- **Execution is at least once, not exactly once.** A task whose worker dies or
  loses its lease runs again from the start, so real jobs must be idempotent.
- **Tasks can start up to 30 seconds early.** Each scan claims tasks due in the
  next 30 s and workers run them immediately. There is no wait until
  `scheduled_at`.
- **Tasks can also start late.** Scans run every 10 s, and a backlog adds more
  delay.
- **Recovery takes minutes, not seconds.** Evicting a dead worker is quick, but
  its tasks wait for the lease or stuck-task timeout above.
- **Dispatch is capped** at 100 tasks per 10 s scan by default.
- **Retries are unlimited.** A task that always crashes its worker is retried
  forever. There is no dead-letter queue.
- **No authentication or TLS.** Anyone who can reach port 8081 can add tasks.
- **One coordinator, one database.** Dispatch stops while either is down. Claims
  are safe with several coordinators, but workers register with only one.
- **gRPC `SubmitTask` on the coordinator does not run tasks.** It tests routing:
  the task is never stored, so the worker's claim is rejected and it is dropped.
