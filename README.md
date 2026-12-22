# pglater

Schedule Python work in the same PostgreSQL transaction as your application
data. Workers poll for due jobs, renew leases while handlers run, and recover
abandoned claims after a restart. No Redis or message broker is required.

## Quickstart

Use Python 3.11+ and Docker Compose with Linux containers. From a fresh clone
in PowerShell, run these commands. The final command takes about a minute
after the image builds and deliberately kills its own test workers.

```powershell
if (!(Test-Path .env)) { Set-Content -Encoding ascii .env ('POSTGRES_PASSWORD='+[guid]::NewGuid().ToString('N')) }
$env:POSTGRES_PASSWORD = (Get-Content .env -Raw).Trim().Split('=',2)[1]
docker compose up -d --wait
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install ".[dev]"
.\.venv\Scripts\python.exe -m pytest -q
docker compose run --build --rm chaos
Get-Content results/summary.json
```

Compose initializes `pglater_dev` and `pglater_test` on first volume creation.
Keep the generated single-line .env local. The integration tests use
127.0.0.1:55432 and pglater_test only. PGLATER_PORT changes the published
port for other uses. The chaos container connects to db on the Compose network.
New runs replace results/summary.json and leave the committed records intact.

For an existing database without a jobs table, apply
[migrations/001_jobs.sql](migrations/001_jobs.sql) once with psql.
The archived prototype uses a different table. There is no automatic migration
of prototype jobs.

## Run a job

From the same PowerShell session, set connection details for local development.
The worker reads DATABASE_URL. Psycopg also reads PGPASSWORD.

```powershell
$env:PGPASSWORD = $env:POSTGRES_PASSWORD
$env:DATABASE_URL = 'host=127.0.0.1 port=55432 user=postgres dbname=pglater_dev'
```

Save as `submit.py` at the repository root and run
`.\.venv\Scripts\python.exe submit.py`.

```python
import os
from datetime import datetime, timedelta, timezone

import psycopg
from pglater import enqueue

with psycopg.connect(os.environ["DATABASE_URL"]) as db:
    with db.transaction() as tx:
        # Make related application writes on db here.
        due = datetime.now(timezone.utc) + timedelta(seconds=10)
        print(enqueue(tx, "report", {"number": 42}, run_at=due, key="report:42"))
```

Start a worker from the repository root. It imports [examples/jobs.py](examples/jobs.py),
prints the report when due and keeps polling until interrupted.

```powershell
.\.venv\Scripts\python.exe -m pglater.worker worker --module examples.jobs
```

For an installed application, register synchronous handlers in an importable
module and run `pglater worker --module myapp.jobs --queue default`.
Every worker on a queue must know all its handlers. JSON payload keys become
keyword arguments.

```python
from pglater import scheduler

@scheduler.job("report")
def report(number):
    print(f"Report {number}")
```

Inspect recent jobs from another terminal.

```powershell
docker compose exec db psql -U postgres -d pglater_dev -c "SELECT id,name,status,attempts,run_at,last_error FROM jobs ORDER BY id DESC LIMIT 10"
```

## Recurring jobs

Fresh Compose databases load both migrations. For an existing 0.1.0 database,
apply `migrations/002_schedules.sql` once per database and restart workers.
Install the updated package to include croniter. Workers on the original
schema continue processing one-off jobs.

```python
import os
import psycopg
from pglater import schedule, unschedule

with psycopg.connect(os.environ["DATABASE_URL"]) as db:
    schedule(db, "hourly-report", "0 * * * *", "report", {"number": 42})
```

Run a worker on the same queue. The first job is due at the next whole UTC
hour. Use `* * * * *` for every minute. The five numeric fields are minute,
hour, day of month, month, and day of week. Lists, ranges and steps are
supported. Use `unschedule(db, "hourly-report")` in a transaction to stop
future creation. Already queued jobs remain in place.

Schedule keys are global. Reusing a key updates the handler, payload, queue
and retry limit for future job creation. An unchanged cron string preserves
the next deadline, including overdue work. Changing the expression starts
at the next matching time after registration. Missed runs catch up one per
schedule per worker sweep. Runs may overlap. Inspect deadlines with
`SELECT schedule_key, queue, cron, next_fire FROM schedules;`.

## Operator commands

Use the same DATABASE_URL and PGPASSWORD as the worker. After upgrading an
existing checkout, reinstall with `.\.venv\Scripts\python.exe -m pip install -e ".[dev]"`
to update the console command and install Typer.

```powershell
.\.venv\Scripts\pglater.exe stats
.\.venv\Scripts\pglater.exe stats --queue default --json
.\.venv\Scripts\pglater.exe list --queue default --status dead --limit 10
.\.venv\Scripts\pglater.exe list --status queued --json
```

List returns the newest IDs first, 20 by default (1-1000). It omits payloads,
ownership tokens and raw errors. Stats counts all matching rows, including
history. Due is a subset of queued and expired is a subset of running.
Both commands emit a JSON array with --json.

After checking the ID and database, use `pglater cancel JOB_ID` to cancel
a queued job or `pglater retry JOB_ID` to requeue a dead job immediately.
Retry resets attempts to zero and clears the previous error. Inspect last_error
first if you need the failure details. Both operations preserve the original
idempotency key. A concurrent claim prevents cancellation. The command exits
with status 1 if the job is missing or ineligible. Invalid arguments exit 2.

## Guarantees and limits

- **Atomic enqueue.** Pass an active Psycopg 3 transaction or its connection.
  The caller owns commit and rollback. A key is unique across queues while
  the row exists. Repeating the example returns None and leaves the first job
  unchanged. Omit the key for independent jobs.
- **At-least-once delivery with bounded attempts.** A handler can repeat after
  an external effect succeeds but before completion commits. Use a stable
  business identifier for idempotency. Repeated crashes can exhaust all
  attempts before the handler finishes or even starts.
- **Scheduling.** Omit run_at for immediate work or provide an aware datetime.
  PostgreSQL decides when a job is due. Workers poll once per second when
  idle. Busy queues can run late and ordering is best effort.
- **Ownership.** Each claim gets a unique token and a 30-second lease renewed
  every 10 seconds. Set --lease-seconds to tune it. Expired workers cannot
  complete a claim. Side effects can overlap. Long handlers can check
  scheduler.lease_lost() between steps and return early.
- **Recovery.** Workers sweep their queue between jobs, at most once per second.
  Abandoned claims become eligible after expiry. Failures retry with jitter
  after 1.5-2 seconds, then 3-4 seconds, doubling up to an hour. At the
  attempt limit (default five), inspect dead rows and last_error. Protect
  logs and stored errors from sensitive data. Retention is operator-managed.
- **Operations.** Run one worker per process under a supervisor. SIGTERM
  drains the current job. Allow sufficient shutdown time. A stalled handler
  can keep renewing, so bound external calls. There is no dashboard,
  workflow engine or result store in this release.

## Crash recovery evidence

Both Linux Docker runs used 1,000 jobs, three workers, 33 SIGKILL signals
and five-second leases. Both completed every job with zero lost, stuck or
dead rows. These are observations from two runs, not a reliability guarantee.

| Run | Executions | Extra executions | Reclaims measured | Mean kill to reclaim |
| --- | ---: | ---: | ---: | ---: |
| [Day 6](chaos/results/summary.json) | 1,001 | 1 (0.1%) | 31 | 5.19 s |
| [Day 7](docs/day7.json) | 1,003 | 3 (0.3%) | 33 | 5.28 s |

A kill between jobs has no reclaim sample. See the [measurement method](docs/design.md)
and [chaos script](chaos/run_chaos.py). To watch individual transitions after
building the image, run either example in the local test environment.

```powershell
docker compose run --rm chaos sh /app/examples/shutdown.sh
docker compose run --rm chaos python /app/examples/recovery.py
```

The recovery example intentionally logs handler errors to demonstrate retry exhaustion.
