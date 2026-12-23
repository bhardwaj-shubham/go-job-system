# Performance and Load Testing

[Back to README](../README.md)

The project includes a load generator and a benchmark runner to observe how the PostgreSQL-backed queue behaves as worker concurrency increases. The objective is to measure throughput, verify completed job state, and observe database and host behavior under a bounded workload. These measurements are local experimental results, not production capacity claims.

## Benchmark methodology

The primary fresh-table experiments used:

- 10,000 jobs per measured run.
- Worker configurations: 1, 4, 8, 16, 32, and 64.
- Three repetitions per configuration.
- A discarded warm-up run.
- Shuffled execution order.
- A 900-second run timeout.
- Completion verification after each run.
- Host CPU sampling with `vmstat`.
- PostgreSQL active-backend wait-event sampling.

The runner truncates the `jobs` table before every run. For the December 14 experiments, `SEED_COMPLETED=0`, so each measured run began without pre-existing job rows and processed 10,000 newly enqueued jobs.

**Warning:** `bench_runner.sh` is destructive to the configured database's `jobs` table. Use a dedicated benchmark database, never a database containing data you need to preserve.

## Benchmark environment

The December 14 experiments recorded the following environment:

| Component | Environment |
|---|---|
| Go | 1.27.1 |
| Operating environment | WSL2 Linux |
| Kernel | Linux 6.18.58.1 |
| CPU | Intel Core i5-1035G1, 4 cores / 8 threads |
| Available memory | Approximately 3.8 GiB |
| Container runtime | Podman 4.9.3 |
| PostgreSQL | 16.15 Alpine |
| PostgreSQL shared buffers | 128 MB |
| PostgreSQL max connections | 100 |
| `synchronous_commit` | on |
| `fsync` | on |
| `full_page_writes` | on |

The measurements are specific to this environment and configuration.

## Fresh-table baseline — December 14, 2026

The first experiment measured all six worker configurations, with three repetitions each. Each run started with no pre-existing job rows.

| Workers | Successful runs | Median jobs/s | Min jobs/s | Max jobs/s |
|---:|---:|---:|---:|---:|
| 1 | 3/3 | 109.2 | 103.8 | 127.7 |
| 4 | 3/3 | 166.0 | 163.7 | 166.9 |
| 8 | 3/3 | 218.0 | 196.1 | 350.2 |
| 16 | 3/3 | 307.8 | 306.1 | 310.5 |
| 32 | 3/3 | 353.0 | 288.3 | 642.7 |
| 64 | 3/3 | 364.2 | 362.0 | 518.3 |

All 18 measured runs passed the load generator's completion verification. The 8-, 32-, and 64-worker configurations showed more variation than the 1-, 4-, and 16-worker configurations. Some 32- and 64-worker runs produced substantially higher throughput than their other repetitions.

## High-concurrency repeat — December 14, 2026

A second experiment repeated the 8-, 32-, and 64-worker configurations, again with three repetitions each and no seeded rows.

| Workers | Successful runs | Median jobs/s | Min jobs/s | Max jobs/s |
|---:|---:|---:|---:|---:|
| 8 | 3/3 | 223.6 | 200.5 | 224.2 |
| 32 | 3/3 | 359.7 | 355.0 | 419.8 |
| 64 | 3/3 | 328.4 | 313.4 | 344.7 |

All nine measured runs passed completion verification. In this repeat, the 64-worker median was lower than the 32-worker median. The result illustrates that increasing worker count does not guarantee higher throughput.

## Historical populated-table experiment — December 8, 2026

A separate experiment used 50,000 pre-existing completed rows before processing each 10,000-job workload. It is kept separate from the December 14 fresh-table measurements because the starting database state was different.

| Workers | Successful runs | Median jobs/s |
|---:|---:|---:|
| 1 | 3/3 | 72.1 |
| 4 | 3/3 | 118.0 |
| 8 | 3/3 | 161.3 |
| 16 | 3/3 | 178.9 |
| 32 | 2/3 | 210.5 |
| 64 | 0/3 | — |

The higher-concurrency configurations were less reliable in this experiment. The 64-worker configuration did not complete a successful measured run. This is historical evidence from a separate workload, not a directly comparable benchmark against the December 14 results.

## Seeded high-concurrency follow-up — December 16, 2026

This follow-up repeated the 32- and 64-worker configurations with 50,000 pre-existing completed rows and 10,000 newly enqueued jobs per measured run. Each configuration was measured three times, with the warm-up discarded and execution order shuffled.

| Workers | Successful runs | Median jobs/s | Min jobs/s | Max jobs/s |
|---:|---:|---:|---:|---:|
| 32 | 3/3 | 334.4 | 299.8 | 337.8 |
| 64 | 3/3 | 337.3 | 315.5 | 349.8 |

All six measured runs passed completion verification. The 32- and 64-worker medians were nearly identical; doubling the worker count did not produce a meaningful throughput improvement for this workload.

Wait-event samples showed `LWLock:WALWrite` at 21–27% and `IO:WALSync` at 4–9%. `LWLock:BufferContent` ranged from 3–11%, with somewhat higher observations in the 64-worker runs. These samples describe observed active-backend states; they are not elapsed-time measurements or proof of a specific bottleneck.

The 64-worker configuration completed 0/3 runs on December 8 and 3/3 on December 16. These results alone do not identify the cause of the difference. This follow-up remains separate from both December 14 fresh-table experiments and the December 8 seeded experiment.

## Observations

- In the December 14 baseline, median throughput increased with each tested worker count, although gains became smaller at higher concurrency.
- The December 14 repeat showed that 64 workers did not outperform 32 workers.
- In the December 16 seeded follow-up, 32- and 64-worker medians were nearly identical.
- PostgreSQL wait-event samples included WAL-related waits and, at higher concurrency, observations involving buffer and lock-management activity. These samples describe the distribution of observed active-backend states; they do not establish elapsed time spent waiting or independently prove a bottleneck.
- The results describe this local workload and environment. They do not establish a universal concurrency limit or production capacity.

## Benchmark limitations

- Results come from a local WSL2 and Podman environment, not a production deployment.
- The workload uses a fixed batch of 10,000 jobs per run.
- The experiments do not establish performance across different payload sizes or processing durations.
- Fresh-table and seeded populated-table experiments have different starting conditions and must not be combined as one benchmark series.
- CPU and PostgreSQL wait-event sampling provide supporting observations, not complete performance attribution.
- Repetition variability, especially at higher worker counts, limits the precision of throughput comparisons.
- No claim is made that the observed throughput represents production capacity.

## Running the benchmark

The benchmark runner expects the configured PostgreSQL database and its `psql` access to be available. By default, its `PSQL` command uses the Podman container `job-testdb` and database `jobs_test`.

Set up the database as described in the [README quick start](../README.md#quick-start). Make sure `DATABASE_URL` and the runner's `PSQL` command point to the same database.

Run it from the repository root after configuring the environment:

```bash
source script/env.sh
SEED_COMPLETED=0 ./bench_runner.sh
```

The default benchmark configuration runs 1, 4, 8, 16, 32, and 64 workers, with three repetitions per configuration and 10,000 jobs per run.

To repeat only the higher-concurrency configurations:

```bash
CONFIGS="8:10 32:34 64:66" \
REPEATS=3 \
JOBS=10000 \
SEED_COMPLETED=0 \
./bench_runner.sh
```

The runner creates a timestamped output directory containing environment metadata, raw run logs, the shuffled execution plan, throughput results, and a summary.

**Use a dedicated test database. Every run truncates the `jobs` table before processing its workload.**
