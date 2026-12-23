# Worker throughput

This measures how quickly pgLater drains an already-due queue with an empty
handler. It includes PostgreSQL, worker scheduling, per-claim heartbeats and
completion updates. It excludes submission time, container startup, and real
application work. It does not measure idle dispatch latency.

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
