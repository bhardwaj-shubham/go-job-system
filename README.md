# Go Distributed Job System

A Go project exploring reliable job coordination and concurrent processing, progressing from an in-memory worker-pool implementation to a PostgreSQL-backed distributed job-processing system.

The project focuses on durable job state, atomic claiming, lease-based recovery, fencing tokens, transaction safety, and failure handling between concurrent workers.

## Project Status

The project contains two implementation stages:

1. **In-memory worker-pool prototype** — an initial implementation exploring Go concurrency, channels, worker coordination, and in-memory job storage.
2. **PostgreSQL-backed job system** — the current implementation, providing durable job persistence, concurrent job claiming, lease-based recovery, transactional completion, and a runnable worker demonstration.

The PostgreSQL-backed implementation includes:

- A job repository for persistent lifecycle management.
- Concurrent workers that claim and process jobs from PostgreSQL.
- Lease-based ownership and fencing-token validation.
- Bounded lock-contention retries.
- Ambiguous commit reconciliation.
- Integration tests covering important concurrency and recovery scenarios.

## Architecture and Components

### 1. In-memory implementation

This was the initial stage of the project.

| File | Responsibility |
|---|---|
| `job_store.go` | In-memory job storage using synchronization |
| `main.go` | Initial worker-pool and job-processing implementation |
| `main_test.go` | Tests for the in-memory implementation |

This implementation helped explore Go concurrency, goroutines, channels, worker coordination, and job processing.

The initial implementation used goroutines and channels to execute jobs concurrently and exercise the in-memory store under concurrent access. This helped validate mutex-based synchronization and understand the behavior of shared in-memory state.

It is retained as an earlier implementation and is separate from the PostgreSQL-backed storage layer.

### 2. PostgreSQL-backed implementation

The current implementation uses PostgreSQL as the durable source of truth for job state.

| File | Responsibility |
|---|---|
| `db.go` | PostgreSQL connection and connection-pool initialization |
| `job_repository.go` | PostgreSQL-backed job lifecycle and concurrency operations |
| `worker.go` | PostgreSQL-backed worker execution loop |
| `schema.sql` | Database schema and indexes |
| `job_repository_test.go` | Repository integration and failure-handling tests |
| `script/env.sh` | Local environment setup script |
| `main.go` | Application entry point and runnable worker demonstration |

The worker execution path is:

1. Workers request the next eligible job from PostgreSQL.
2. PostgreSQL atomically assigns ownership and a lease.
3. Workers process their claimed jobs.
4. Workers persist successful completion through the repository.
5. PostgreSQL remains the authoritative record of job state.

Multiple workers can execute concurrently without relying on an in-memory job queue.

## Job Lifecycle

The repository supports three job states:

- `PENDING` — job is waiting to be claimed.
- `PROCESSING` — a worker has claimed the job and holds a lease.
- `COMPLETED` — the job has been successfully completed.

An expired `PROCESSING` job becomes eligible for another worker to claim.

Conceptually:

```text
                 CreateJob
                     |
                     v
                  PENDING
                     |
                     | ClaimJob / ClaimNextJob
                     v
                 PROCESSING
                     |
             +-------+-------+
             |               |
       RenewLease       Lease expires
             |               |
             v               v
         PROCESSING      Reclaimable
             |               |
             |               | Another worker claims
             |               v
             |           PROCESSING
             |
             | CompleteJob
             v
          COMPLETED
```

## PostgreSQL Repository

### Job persistence

`CreateJob` persists new jobs in PostgreSQL with the `PENDING` status.

The repository provides durable storage instead of relying exclusively on process memory.

### Atomic job claiming

The repository supports two claiming operations:

- `ClaimJob` — attempts to claim a specific eligible job.
- `ClaimNextJob` — selects and claims the next eligible job.

`ClaimNextJob` uses PostgreSQL transactions and `SELECT ... FOR UPDATE SKIP LOCKED` to coordinate concurrent workers.

This allows multiple workers to claim different eligible jobs without waiting on rows already locked by other claim operations.

The claim operation also updates the job's ownership, lease expiration, and fencing token.

### Lease management

A worker holds a lease while processing a job.

`RenewLease` extends the lease when the current worker still owns the job and presents the expected fencing token.

If a worker crashes or stops renewing its lease, the job can become eligible for recovery and reassignment.

### Fencing tokens

Every successful claim increments the job's fencing token.

The token helps distinguish the current owner from previous owners.

When a job is reclaimed, an older worker's token becomes stale. Conditional repository operations prevent that stale worker from updating the job's state using its old token.

Fencing tokens protect PostgreSQL state transitions. They do not automatically protect external side effects performed by workers.

### Transactional completion

`CompleteJob` completes a job using transactional state updates.

Completion validates the job's ownership, fencing token, and lease validity before changing its state to `COMPLETED`.

### Bounded lock-contention retries

The repository handles PostgreSQL lock contention using bounded retries and backoff.

It recognizes lock-unavailable errors (`55P03`) and retries within a limited budget rather than retrying indefinitely.

### Ambiguous commit reconciliation

A transaction commit can return an error even when PostgreSQL has successfully committed the transaction. This creates an uncertain outcome for the caller.

The repository handles this situation by reconciling the persisted job state:

- If the job is already `COMPLETED` with the expected owner and fencing token, completion is treated as successful.
- If the job is still `PROCESSING` with the expected owner, token, and a valid lease, one fresh completion attempt is allowed.
- If ownership or the fencing token has changed, or the lease has expired, the stale operation is rejected.
- If reconciliation itself fails, the repository returns an error rather than guessing the outcome.

This avoids blindly retrying an operation whose original outcome is unknown.

## PostgreSQL-backed Workers

`worker.go` implements a worker that continuously polls PostgreSQL for eligible jobs.

Each worker:

1. Checks its execution context.
2. Calls `ClaimNextJob`.
3. Waits for the configured polling interval when no job is available.
4. Processes a successfully claimed job.
5. Calls `CompleteJob` using its worker ID and fencing token.
6. Continues looking for more jobs.

The worker uses a configurable lease duration and polling interval.

If processing is interrupted by context cancellation, the worker exits. An unfinished job remains in `PROCESSING` until its lease expires and it becomes eligible for recovery.

The runnable demonstration in `main.go`:

- Creates six uniquely identified jobs.
- Starts three concurrent PostgreSQL-backed workers.
- Simulates job processing with a short delay.
- Monitors persisted completion state in PostgreSQL.
- Cancels the workers after all six jobs reach `COMPLETED`.
- Waits for the worker goroutines to exit.

The demonstration uses a five-second lease and approximately 500 milliseconds of simulated processing per job. It does not periodically renew leases during processing; the short processing duration is intentionally within the configured lease.

The demonstration is intended to exercise the complete job lifecycle, not to represent a production worker deployment.

## Database Schema

The PostgreSQL schema is defined in `schema.sql`.

The `jobs` table stores information including:

- Job ID and payload
- Current status
- Worker ownership
- Fencing token
- Lease expiration
- Result
- Creation and update timestamps

The schema also defines indexes to support pending-job selection and recovery of expired processing jobs.

## Design Guarantees and Limitations

### What the current implementation provides

- Durable job state in PostgreSQL.
- Atomic claiming of eligible jobs.
- Concurrent claiming using `SKIP LOCKED`.
- Multiple concurrent PostgreSQL-backed workers.
- Lease-based recovery of abandoned jobs.
- Fencing-token validation against stale workers.
- Conditional lease renewal and completion.
- Bounded retries for lock contention.
- Reconciliation of ambiguous completion commits.
- Context-aware worker shutdown.

### What it does not guarantee

**Exactly-once execution is not guaranteed.**

A worker may execute a job and crash before successfully recording its completion. After lease expiration, another worker may execute the job again.

The repository protects job state against stale workers, but duplicate external side effects remain possible.

External operations should use idempotency mechanisms where appropriate.

### Current limitations

- The worker demonstration uses simulated processing rather than a real external workload.
- The demonstration does not include periodic lease renewal during processing.
- Workers use polling rather than message-broker notifications.
- Message-broker integration, such as NATS JetStream, is not part of the current implementation.
- The project does not claim to provide a complete production-ready distributed job-processing platform.

## Technology Stack

- Go
- PostgreSQL 16
- pgx / pgxpool
- Podman for the local PostgreSQL development environment

## Running and Testing

### Prerequisites

- Go 1.27.1 or compatible version
- PostgreSQL 16
- A PostgreSQL client such as `psql` for applying the schema
- Zsh (for `script/env.sh`)

### Configure the database

Create a `.env` file in the project root:

```bash
DATABASE_URL=postgres://username:password@localhost:5432/jobs
```

Adjust the connection string for your local PostgreSQL configuration.

Load the environment:

```bash
source script/env.sh
```

The script checks that `.env` exists and that `DATABASE_URL` is configured.

Apply the database schema:

```bash
psql "$DATABASE_URL" -f schema.sql
```

Ensure PostgreSQL is running and accessible before starting the application.

### Run the application

```bash
go run .
```

The application:

1. Connects to PostgreSQL.
2. Displays the connected database.
3. Creates six demonstration jobs.
4. Starts three concurrent workers.
5. Waits until all six jobs are persisted as `COMPLETED`.
6. Gracefully cancels and waits for the workers.

### Run tests

```bash
go test ./...
```

Run the race detector:

```bash
go test -race ./...
```

Run static analysis:

```bash
go vet ./...
```

Check formatting and whitespace errors:

```bash
go fmt ./...
git diff --check
```

Some repository tests require a reachable PostgreSQL database and the appropriate database configuration.

## Project Direction

The current project milestone focuses on PostgreSQL-backed job persistence, concurrent execution, coordination, and recovery correctness.

NATS JetStream was considered as a possible future extension for durable message delivery and worker notification while retaining PostgreSQL as the source of truth.

That extension would introduce additional concerns such as message acknowledgements, redelivery, idempotency, and coordination between database transactions and message publishing.

It is intentionally outside the scope of this project milestone.
