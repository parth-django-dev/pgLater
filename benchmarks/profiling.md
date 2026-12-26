# Day 14 ? Worker profiling and lease updates

## Where a short job spends time

The [profiler](profile_worker.py) runs 20 warm-ups and 500 measured no-op
jobs on a single process with a one-connection pool. The pool wrapper times
each checkout through transaction commit and return. Thread timings cover
start and join calls. These jobs finish before the first heartbeat. This
instrumented run excludes the outer worker loop and periodic maintenance.

| Mean milliseconds per job | [Original](results/profile_fb21ada.json) | [Pipelined](results/profile_9b19166.json) |
| --- | ---: | ---: |
| Claim transaction | 1.816 | 1.472 |
| Thread start and join | 0.311 | 0.239 |
| Completion transaction | 2.057 | 1.618 |
| Other Python work | 0.104 | 0.080 |
| Total | 4.288 | 3.409 |

Claim and completion accounted for roughly 90% of the original wall time.
The timer includes client, network, locking and commit costs. It cannot
separate server execution from network time. Even the unchanged claim
path was faster in the second profile, so the profile alone cannot tell
us the speedup due to pipelining.

## What changed

[Lease.update](../src/pglater/lease.py) groups two transaction-local timeouts,
the row lock and the guarded update in one Psycopg pipeline. The server
processes them in order. This reduces client waits between statements.
The expiry check still uses the server clock after the lock is acquired.
The worker reads rowcount after synchronization and commit. Clients without
pipeline support keep sequential execution. No migration is required.

## Matched throughput trials

[Raw measurements](results/comparison.json) from [the comparison script](compare_workers.py).
Each number is jobs/s for 1,000 measured no-op jobs in a fresh schema. The
order of the two revisions and the two worker counts alternates by round.
The test uses the same worker harness, durability checks and single-attempt
audit as the [throughput benchmark](README.md).

| Workers | Revision | Round 1 | Round 2 | Round 3 | Round 4 | Median |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Original | 258.30 | 241.95 | 232.55 | 286.17 | 250.12 |
| 1 | Pipelined | 279.51 | 291.48 | 242.63 | 251.72 | 265.61 |
| 8 | Original | 1228.22 | 1365.96 | 1142.06 | 1311.31 | 1269.77 |
| 8 | Pipelined | 1327.52 | 1384.05 | 1291.02 | 1327.86 | 1327.69 |

All 16,000 measured jobs finished in a single attempt. The relative change
in medians was +6.19% with one worker and +4.56% with eight. The new version
won seven of eight pairings. The one-worker reversal in round four and
short eight-worker runs make these results provisional. Compare only within
this experiment. Day 11 used longer trials on a different day.

## Recovery check

The [chaos rerun](results/chaos_day14.json) completed 1,000 jobs with 35
worker kills and 34 observed reclaims. No missing, stuck, dead or duplicate
jobs were observed in this run. This does not guarantee exactly-once execution.
The chaos harness uses migration 001 only. The performance trials use all
three migrations.

## Reproduce locally

From the repository root after the Compose quickstart, use PowerShell.
The archives are local source snapshots. Git writes their commit IDs into
the ZIP comments and the runner checks the package import path.

```powershell
docker compose up -d --wait
docker compose build chaos
New-Item -ItemType Directory -Force results | Out-Null
git archive --format=zip --output=results/baseline.zip fb21ada src
git archive --format=zip --output=results/candidate.zip 9b19166 src
$env:BENCH_COMMIT = git rev-parse HEAD
docker compose run --rm -e BENCH_COMMIT -v "${PWD}/benchmarks:/app/benchmarks:ro" chaos python /app/benchmarks/compare_workers.py
foreach ($version in 'baseline','candidate') {
    $rev = if ($version -eq 'baseline') { 'fb21ada' } else { '9b19166' }
    $env:BENCH_COMMIT = git rev-parse $rev
    docker compose run --rm -e BENCH_COMMIT -v "${PWD}/benchmarks:/app/benchmarks:ro" -e "PYTHONPATH=/results/$version.zip/src" chaos python /app/benchmarks/profile_worker.py
}
```
