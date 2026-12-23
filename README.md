# Go Distributed Job System

A Go project exploring reliable job coordination and concurrent processing, progressing from an in-memory worker pool to a PostgreSQL-backed distributed job-processing system.

The implementation focuses on durable job state, atomic claiming, lease-based ownership, fencing tokens, transactional completion, bounded database retries, and recovery from uncertain completion outcomes.

> **Scope:** This is a learning and engineering project, not a replacement for production message brokers. It demonstrates selected job-coordination mechanisms; it does not implement a complete production-grade broker or cover every failure scenarios.

**Contents:** [Features](#features) · [Quick start](#quick-start) · [How it works](#how-it-works) · [Project layout](#project-layout) · [Testing](#testing) · [Benchmarks](#benchmarks) · [Limitations](#limitations) · [Future work](#future-work)

## Features

- PostgreSQL-backed durable job state.
- Atomic job claiming with `FOR UPDATE SKIP LOCKED`.
- Multiple concurrent workers using PostgreSQL as the coordination mechanism.
- Lease-based ownership and periodic lease renewal.
- Monotonically increasing fencing tokens to reject stale database state transitions.
- Transactional job completion.
- Bounded retries with backoff for PostgreSQL lock contention (`55P03`).
- Reconciliation of ambiguous completion commits.
- Context-aware worker shutdown.
- In-memory store implementation and tests.
- Load generator and repeatable benchmark runner.

## Quick start

### Prerequisites

- Go 1.27.1 or a compatible version.
- PostgreSQL 16.
- `psql` client.
- Podman is used by the supplied local benchmark setup; another reachable PostgreSQL instance can be used for development by adjusting the connection settings.
- Zsh for the supplied `script/env.sh` helper.

### Configure PostgreSQL

Start a local PostgreSQL (skip this if you already have one):

```bash
podman run -d --name job-testdb \
  -e POSTGRES_USER=tester \
  -e POSTGRES_PASSWORD=tester \
  -e POSTGRES_DB=jobs_test \
  -p 5432:5432 \
  docker.io/library/postgres:16-alpine
```

Create a `.env` file in the repository root:

```bash
DATABASE_URL=postgres://tester:tester@localhost:5432/jobs_test
```

Load the environment and apply the schema:

```bash
source script/env.sh
psql "$DATABASE_URL" -f sql/schema.sql
```

The environment helper checks that `.env` exists and that `DATABASE_URL` is configured.

### Run the worker demonstration

```bash
go run ./cmd/worker
```

The demonstration creates six jobs, starts three PostgreSQL-backed workers, uses a five-second lease and a 100-millisecond polling interval, and simulates processing with a 500-millisecond delay. It waits for all six jobs to reach `COMPLETED` before shutting down the workers. This exercises the lifecycle; it is not a production deployment example.

## How it works

PostgreSQL is the authoritative source of job state. The repository currently uses three states:

- `PENDING` — waiting to be claimed.
- `PROCESSING` — claimed by a worker and associated with an owner, lease, and fencing token.
- `COMPLETED` — completion has been persisted.

An expired `PROCESSING` job becomes eligible for another worker to claim. The next successful claim increments its fencing token.

```mermaid
stateDiagram-v2
    [*] --> PENDING: CreateJob
    PENDING --> PROCESSING: claim
    PROCESSING --> PROCESSING: RenewLease
    PROCESSING --> PROCESSING: lease expired, reclaimed (new token)
    PROCESSING --> COMPLETED: CompleteJob
    COMPLETED --> [*]
```

### Claiming and ownership

The repository exposes two claim operations:

- `ClaimJob` attempts to claim a specific eligible job.
- `ClaimNextJob` selects and claims the next eligible job using a single atomic SQL statement with `FOR UPDATE SKIP LOCKED`.

A successful claim records the worker owner, lease expiration, and incremented fencing token. `SKIP LOCKED` allows concurrent workers to claim different eligible rows without waiting on rows already locked by other claim operations.

### Lease renewal and fencing

Workers periodically renew their leases at one-third of the configured lease duration *(1/3 x lease_duration)*. Renewal is conditional on the current owner and fencing token. If renewal fails or ownership is lost, the worker cancels the processing context and does not proceed with normal completion under stale ownership.

The lease makes an abandoned job eligible for reclamation. The fencing token identifies the ownership generation and prevents an older worker from updating guarded PostgreSQL state after a newer claim. Fencing does not automatically protect external side effects performed by a job handler *(For better protection, implement idempotent operations using stable idempotent key)*.

### Completion and retry behavior

`CompleteJob` validates ownership, fencing token, and lease validity before persisting completion transactionally. Lock-unavailable errors (`55P03`) are retried within a bounded budget. The default retry configuration is five attempts, an initial delay of 100 ms, a maximum delay of one second, and jittered backoff.

A commit can return an error even when PostgreSQL committed successfully. Rather than blindly retrying, the repository reconciles the persisted state: an already-completed job with the expected owner and token is treated as success; a still-valid processing claim can be retried; changed ownership, a stale token, or an expired lease causes rejection. If reconciliation itself fails, the repository returns an error rather than guessing.

## Project layout

| Path | Responsibility |
|---|---|
| `cmd/worker/` | Runnable PostgreSQL-backed worker demonstration |
| `cmd/loadgen/` | Concurrent job load generator |
| `internal/queue/db.go` | PostgreSQL connection-pool initialization |
| `internal/queue/repository.go` | Repository construction and job creation |
| `internal/queue/postgres_claim.go` | PostgreSQL job-claiming operations |
| `internal/queue/postgres_complete.go` | Lease renewal and transactional completion |
| `internal/queue/worker.go` | Worker execution and lease-renewal lifecycle |
| `internal/queue/retry.go` | Retry and backoff behavior |
| `internal/queue/types.go` | Job and repository types |
| `internal/queue/memory_store.go` | In-memory job store |
| `sql/schema.sql` | PostgreSQL schema and indexes |
| `bench_runner.sh` | Repeatable load-test runner |
| `script/env.sh` | Local environment setup |

The schema defines partial indexes for pending-job selection and expired-processing-job lookup. The primary key supports exact job-ID lookups; a `text_pattern_ops` index supports run-prefix `LIKE` queries used by load-test monitoring, verification, and cleanup. Index trade-offs should be evaluated against representative data with `EXPLAIN (ANALYZE, BUFFERS)` before tuning a deployment. *(Experimentally verified by turning off synchronous commit increase job throughput not processing speed but database commit performance. With trade off accepting latency giveup on durability; job can lost just before the commit)*

## Testing

Run the test suite:

```bash
go test ./...
```

Run the race detector and static analysis:

```bash
go test -race ./...
go vet ./...
```

Check formatting and whitespace:

```bash
gofmt -l .  # lists unformatted files without changing them
git diff --check
```

Some repository tests require a reachable PostgreSQL database and the appropriate environment configuration.

## Benchmarks

The repository includes a load generator and `bench_runner.sh` for measuring throughput, verifying completed job state, and observing host CPU and PostgreSQL wait events under a bounded workload.

The measurements are local WSL2/Podman experiments, not production capacity claims. On the December 14, 2026 fresh-table baseline, median throughput ranged from 109.2 jobs/s with one worker to 364.2 jobs/s with 64 workers. A separate December 14 repeat showed 359.7 jobs/s at 32 workers and 328.4 jobs/s at 64 workers. In a December 16 experiment with 50,000 pre-existing completed rows, the medians were 334.4 and 337.3 jobs/s for 32 and 64 workers respectively. These experiments have different starting conditions and should not be combined into one series.

See [docs/benchmarks.md](docs/benchmarks.md) for the methodology, environment, full results, interpretation, limitations, and instructions for rerunning the benchmark.

**Warning:** `bench_runner.sh` truncates the configured database's `jobs` table before every run. Use a dedicated benchmark database and never point it at data you need to preserve.

## Limitations

- **No exactly-once execution guarantee.** A worker can perform work and crash before completion is persisted; after lease expiry, another worker may execute the job again. External side effects need their own idempotency strategy.
- **No persistent execution-attempt counter or terminal `FAILED` state.** A repeatedly failing job can be reclaimed after its lease expires and picked up indefinitely by successive workers. The bounded repository retries apply to database operations, not job execution.
- **No poison-pill isolation, dead-letter queue (DLQ), or built-in idempotency-key management.**
- Workers poll PostgreSQL; message-broker notifications and integrations such as NATS JetStream are not implemented.
- The runnable worker uses simulated processing rather than a real external workload.
- Lease expiry makes an abandoned job eligible for reclamation, but this is not a comprehensive stalled-job recovery or operational management system.
- Fencing protects guarded PostgreSQL state transitions, not arbitrary external effects.

## Future work

Potential extensions include persistent attempt tracking with a terminal failure policy, poison-pill isolation and dead-letter handling, and optional message-broker integration. These are intentionally outside the current implementation scope; they would require explicit design and testing rather than being implied by the existing lease and retry mechanisms.
