# Worker throughput

This measures how quickly pgLater drains an already-due queue with an empty
handler. It includes PostgreSQL, worker scheduling, per-claim heartbeats and
completion updates. It excludes submission time, container startup, and real
application work. It does not measure idle dispatch latency.

## Choose a workload

| Question | Run | Measurement |
| --- | --- | --- |
| How fast can workers drain a backlog? | [Preloaded jobs](#reproduce) | Completed empty handlers per second |
| What if a handler blocks? | [Simulated I/O](#simulated-io-workload) | Jobs per second including a 50 ms wait |
| How long until a newly queued handler starts? | [Idle dispatch](#idle-dispatch-latency) | Time from submission to handler start |
| How late do auctions finish in a burst? | [LiveBid](#livebid-deadline-bursts) | Time from shared deadline to recorded completion |

The first three workloads run from this repository. LiveBid also needs the sibling Django application with its pgLater integration. For a standalone demonstration, use the preloaded pilot below. The full run supplies the analyzer input.

## Recorded run

![Median jobs per second and trial range](results/throughput.svg)

| Workers | Median jobs/s | Speedup | Efficiency | Avg cores (median) | End MiB (median) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 278.66 | 1.00x | 100% | 0.31 | 59.21 |
| 2 | 495.00 | 1.78x | 88.82% | 0.60 | 82.97 |
| 4 | 762.67 | 2.74x | 68.42% | 1.16 | 130.41 |
| 8 | 1,359.57 | 4.88x | 60.99% | 2.48 | 224.83 |

All 120,000 measured jobs finished in one attempt. The test ran on an
Intel Core i5-12450HX with 12 logical CPUs visible to Linux Docker,
Python 3.12.16, Psycopg 3.3.10 and PostgreSQL 16.16.
[Full JSON](results/throughput.json) and [CSV](results/throughput.csv)
cover commit e9171fe. The [pilot](results/pilot.json) used 20588ad before
resource sampling was added. These local results depend on hardware and workload.

## Reproduce

From the repository root, use Linux Docker containers and the local test
database from the [quickstart](../README.md). Keep the host otherwise idle.
The Compose service named chaos supplies the image and network. Overriding
its command runs this benchmark without injecting failures. Use a clean checkout
so the Git revision describes the code being measured.

PowerShell:

```powershell
docker compose up -d --wait
docker compose build chaos
$env:BENCH_COMMIT = git rev-parse HEAD
$mounts = @('-v', "${PWD}/benchmarks:/app/benchmarks:ro", '-v', "${PWD}/src:/app/src:ro")
docker compose run --rm -e BENCH_COMMIT @mounts -e PYTHONPATH=/app/src chaos python /app/benchmarks/run_benchmark.py --pilot
docker compose run --rm -e BENCH_COMMIT @mounts -e PYTHONPATH=/app/src chaos python /app/benchmarks/run_benchmark.py
.\.venv\Scripts\python.exe benchmarks/analyze.py results/throughput.json
```

Bash:

```bash
docker compose up -d --wait
docker compose build chaos
export BENCH_COMMIT=$(git rev-parse HEAD)
run_bench() {
  docker compose run --rm -e BENCH_COMMIT -v "$PWD/benchmarks:/app/benchmarks:ro" \
    -v "$PWD/src:/app/src:ro" -e PYTHONPATH=/app/src chaos \
    python /app/benchmarks/run_benchmark.py "$@"
}
run_bench --pilot
run_bench
python3 benchmarks/analyze.py results/throughput.json
```

New outputs go to the ignored root results directory. The pilot runs once
per worker count with 1,000 measured jobs each. The full experiment runs
10,000 measured jobs per trial in three orders (1/2/4/8, 8/4/2/1, 2/8/1/4).
The controller writes JSON after every trial. Analysis rejects incomplete runs.

## Method and limitations

- Each trial uses a new random schema in pglater_test with all migrations
  applied, then drops it during cleanup. Keep PostgreSQL fsync, full_page_writes
  and synchronous_commit enabled. A hard container kill may leave a schema.
- A bulk INSERT assigns distinct overdue times one microsecond apart. This
  models a queue of individually scheduled jobs. Batches sharing a single
  timestamp can have different sorting costs and are outside this measurement.
- Every worker claims one warm-up job and waits inside that handler. The
  controller starts a monotonic timer and releases the barrier. Completion
  of those warm-up claims is included in elapsed time but excluded from the
  numerator. Each measured handler increments its own shared-memory counter.
- After all handler calls, the controller checks for outstanding queued or
  running jobs. The 10 ms monitoring interval and final query are included.
  Worker shutdown and the correctness audit are outside the timed window.
- Every measured row must be done with one claim, every process must exit
  cleanly and the total execution count must equal the job count.
- CPU is average cores consumed by the benchmark container, including the
  controller. Memory is cgroup usage at the end of the timed window, including
  cache, not peak RSS. Both exclude the separate PostgreSQL container.
- Speedup divides median throughput by the single-worker median. Efficiency
  divides speedup by worker count. Three repetitions show variability but
  cannot establish a saturation point or diagnose a specific bottleneck.

## Simulated I/O workload

Each worker runs one synchronous handler at a time. The handler sleeps for
50 ms and increments its process's counter. This gives a repeatable blocking
wait with no external API, network traffic or rate limits. It does not model
latency variance, downstream failures or CPU-intensive work.

![Median simulated I/O throughput and range](results/io.svg)

| Workers | Run 1 | Run 2 | Run 3 | Median jobs/s | Speedup | Percent of ideal |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 17.09 | 16.70 | 16.76 | 16.76 | 1.00x | 83.81% |
| 2 | 33.82 | 33.43 | 31.04 | 33.43 | 1.99x | 83.58% |
| 4 | 67.14 | 67.18 | 67.20 | 67.18 | 4.01x | 83.98% |
| 8 | 133.12 | 134.38 | 134.21 | 134.21 | 8.01x | 83.88% |

All 12,000 measured jobs completed in one attempt. The eight-worker median
was about eight times the single-worker median. Small differences above
linear scaling fall within the observed trial variation. Workers can overlap
independent waits, while the no-op workload spends more of its time claiming
and completing jobs. Neither experiment isolates a specific bottleneck.

[Full JSON](results/io.json), [CSV](results/io.csv) and
[pilot](results/io_pilot.json) use commit ced0b71 on the same local
PostgreSQL 16.16 Docker setup as the no-op run.

### Reproduce

Use the same local Docker setup and mounted source directories as the
no-op experiment. From the repository root in PowerShell:

```powershell
docker compose up -d --wait
docker compose build chaos
$env:BENCH_COMMIT = git rev-parse HEAD
$mounts = @('-v', "${PWD}/benchmarks:/app/benchmarks:ro", '-v', "${PWD}/src:/app/src:ro")
docker compose run --rm -e BENCH_COMMIT @mounts -e PYTHONPATH=/app/src chaos python /app/benchmarks/run_benchmark.py --workload io --pilot
docker compose run --rm -e BENCH_COMMIT @mounts -e PYTHONPATH=/app/src chaos python /app/benchmarks/run_benchmark.py --workload io
.\.venv\Scripts\python.exe benchmarks/analyze.py results/io.json
```

In Bash, use the run_bench function above with `--workload io --pilot`
and then `--workload io`. Run `python3 benchmarks/analyze.py results/io.json`.

The pilot uses 100 measured jobs per worker count. The full experiment uses
three trials of 1,000 jobs per worker count in the same order as the no-op
benchmark. The analyzer also checks each trial lasted at least as long as
the requested waits of its busiest worker.

### Interpreting the numbers

- **Scaling efficiency** compares throughput to the observed one-worker
  median multiplied by the number of workers.
- **Percent of ideal** compares throughput to 20 jobs/s multiplied by the
  number of workers. This assumes each wait is exactly 50 ms with zero
  other work.
- **Effective time per job per worker** divides the aggregate worker time
  by completed jobs. The gap above 50 ms includes sleep overshoot, database
  transactions, Python work, barrier release, final polling and load imbalance.
  It is not a direct measurement of scheduler overhead or per-job latency.

## Idle dispatch latency

This experiment compares one-second polling with LISTEN/NOTIFY plus the
same polling fallback. It measures the time from requesting a commit to
entering a synchronous handler on a lightly loaded queue. It excludes the
time to construct and insert the jobs and the time to finish the handler.

![Idle dispatch latency by mode](results/latency.svg)

| Interval (ms) | Mean | p50 | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: |
| One-second polling | 494.08 | 472.88 | 978.50 | 1,007.83 | 1,027.49 |
| LISTEN/NOTIFY with polling fallback | 9.87 | 8.26 | 19.20 | 23.25 | 224.60 |
| Shared commit acknowledgement | 5.19 | 3.12 | 15.00 | 17.85 | 209.01 |

The listener reached the handler first in 499 of 500 pairs. The p95
reduction was 98.04% (one minus the ratio of the two p95 values).
All 1,000 measured jobs finished in a single attempt. The slowest listening
sample coincided with the slowest commit acknowledgement (pair 1, sequence
90). All samples are included.

[Full CSV](results/latency.csv) and [environment and summary](results/latency.json)
were recorded at commit c288316. [Pilot data](results/latency_pilot.csv)
and [pilot summary](results/latency_pilot.json) are separate.

### Design

- Four independent pairs of Linux worker processes run concurrently. Each
  pair has one polling worker, one listening worker and two private queues.
  All eight share the same local PostgreSQL instance. The trigger is
  installed for both queues. Only the listening worker subscribes.
- After one warm-up job per process, each pair receives 125 arrivals. The
  controller waits for both previous jobs to finish and sleeps for a seeded
  uniform delay of 50 to 1,050 ms. This samples different polling phases.
  The worker may still be finishing housekeeping on a short interval.
- Each arrival inserts both jobs in randomized order in **one transaction**.
  The timestamp just before exiting the transaction is shared. The handler
  samples the Linux monotonic clock before reporting through an IPC queue.
  Commit acknowledgement is timed separately. A worker can start before
  the producer observes acknowledgement, so the benchmark does not subtract
  the acknowledgement time. Network, commit, claim and worker costs remain
  part of the measured interval.
- The harness rejects repeated or unexpected callbacks, failed jobs,
  multiple attempts and nonzero worker exits. It cleans up the temporary
  schema. The analyzer checks that every pair and sequence is present once
  and recomputes the summary from raw CSV with nearest-rank percentiles.
- Results describe this local machine, queue pattern and PostgreSQL setup.
  They do not measure delayed jobs, dispatch under backlog or notification
  delivery in isolation. With 500 samples, only five values exceed the
  p99 rank. Keep the maximum and raw observations when interpreting tails.

### Reproduce

Use the same Compose setup as the throughput benchmark. From the repo root
in PowerShell:

```powershell
docker compose up -d --wait
docker compose build chaos
$env:BENCH_COMMIT = git rev-parse HEAD
$mounts = @('-v', "${PWD}/benchmarks:/app/benchmarks:ro", '-v', "${PWD}/src:/app/src:ro")
docker compose run --rm -e BENCH_COMMIT @mounts -e PYTHONPATH=/app/src chaos python /app/benchmarks/latency.py --pilot
docker compose run --rm -e BENCH_COMMIT @mounts -e PYTHONPATH=/app/src chaos python /app/benchmarks/latency.py
.\.venv\Scripts\python.exe benchmarks/analyze_latency.py results/latency.json
```

In Bash, use the same mounts as the throughput command and replace
`run_benchmark.py` with `latency.py`. The optional pilot uses two pairs
with eight measured arrivals each. It is excluded from the full run.

See [worker profiling and matched trials](profiling.md) for the lease pipeline comparison.

## LiveBid deadline bursts

Run from pgLater with the LiveBid Python environment active and the sibling
AuctionPlatform checkout containing its optional pgLater integration. Start
the local Docker test database (postgres on 127.0.0.1 port 55432, database
pglater_test). The runner uses a fresh schema and removes it after the run.

```powershell
$env:POSTGRES_PASSWORD = (Get-Content .env -Raw).Trim().Split('=', 2)[1]
python benchmarks/livebid.py
```

Each burst schedules 100 auctions for one database timestamp with two seeded
bids apiece. Fresh Django runjobs processes poll without LISTEN. The runner
checks every winning user, amount, inactive state and single-attempt job
completion. Raw milliseconds are saved under results/bench_*.json locally.

[Inspect all six batches and 600 completion times](results/livebid.json).
For each batch, sort the 100 delays and take entries 50, 95 and 100
using one-based indexing. Compute each column's median across three batches.
The external application checkout was uncommitted during measurement, so
exact reproduction requires that local version.

Local Windows run of d3ffe2e with the working LiveBid checkout, 2026-12-27.
Each column is the median of three batch measurements per configuration.
Times run from the shared deadline to pgLater recording completion.

| Workers | p50 | p95 | Last completion | Auctions/s |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 2.566 s | 4.527 s | 4.669 s | 21.42 |
| 4 | 1.223 s | 1.680 s | 1.718 s | 58.21 |

All 600 passed. Burst rate is 100 divided by seconds to last completion.
Polling and backlog contribute to the delay. Cache and Channels use memory.
This measures local finalization only and excludes WebSocket bid submission,
external Redis, notification delivery to clients and production traffic.
