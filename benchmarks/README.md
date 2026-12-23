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
