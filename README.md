# pgLater

**Schedule Python jobs in the same PostgreSQL transaction as your application data.** If the transaction rolls back, the job disappears with it. If a worker crashes, another worker can reclaim the job after its lease expires. PostgreSQL is the only service required.

Use pgLater for work such as releasing expired reservations, sending reminders, or retrying webhooks. It supports delayed jobs, recurring UTC schedules, concurrent workers, and an operator CLI.

[Quickstart](#run-your-first-job) | [Architecture](docs/design.md) | [Crash tests](#recorded-crash-tests) | [Benchmark guide](benchmarks/README.md#choose-a-workload)

**Delivery guarantee.** A job can run more than once. Use a stable business key for external effects and monitor jobs that exhaust their attempt budget.

| Question | Local result |
| --- | --- |
| What happens when workers die? | [Two 1,000-job runs](#recorded-crash-tests) each survived 33 forced kills. All jobs completed, with one and three duplicate executions respectively. |
| How quickly does an idle worker start a job? | [500 paired arrivals](benchmarks/README.md#idle-dispatch-latency) measured p95 of 19.20 ms with notifications and 978.50 ms with polling. |
| How does it handle simultaneous deadlines? | In [LiveBid](benchmarks/README.md#livebid-deadline-bursts), four workers closed 100 auctions in 1.72 s versus 4.67 s with one worker, using median batch times. |

## Run your first job

You need Python 3.11+ and Docker Compose with Linux containers. Run the commands from the repository root. The example uses the included [report handler](examples/jobs.py) and a local PostgreSQL 16 instance.

### 1. Start PostgreSQL and install pgLater

<details open>
<summary>PowerShell</summary>

```powershell
if (!(Test-Path .env)) { Set-Content -Encoding ascii .env ('POSTGRES_PASSWORD=' + [guid]::NewGuid().ToString('N')) }
$env:POSTGRES_PASSWORD = (Get-Content .env -Raw).Trim().Split('=', 2)[1]
$env:PGPASSWORD = $env:POSTGRES_PASSWORD
$env:DATABASE_URL = 'host=127.0.0.1 port=55432 user=postgres dbname=pglater_dev'
docker compose up -d --wait
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"
```

</details>

<details>
<summary>Linux or macOS</summary>

```bash
test -f .env || (umask 077 && python3 -c "import secrets; print('POSTGRES_PASSWORD=' + secrets.token_hex(24))" > .env)
export POSTGRES_PASSWORD="$(sed -n 's/^POSTGRES_PASSWORD=//p' .env | tr -d '\r')"
export PGPASSWORD="$POSTGRES_PASSWORD"
export DATABASE_URL='host=127.0.0.1 port=55432 user=postgres dbname=pglater_dev'
docker compose up -d --wait
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev]"
```

</details>

The examples assume the single-line password format in [.env.example](.env.example). Keep `.env` private. Compose initializes `pglater_dev` and `pglater_test` on first volume creation. If you open a new shell, activate the virtual environment and set the environment variables again.

### 2. Schedule a report

Save this as `submit.py` in the project root.

```python
import os
from datetime import datetime, timedelta, timezone

import psycopg
from pglater import enqueue

with psycopg.connect(os.environ["DATABASE_URL"]) as db:
    due = datetime.now(timezone.utc) + timedelta(seconds=10)
    job_id = enqueue(db, "report", {"number": 42}, run_at=due)
    print(f"Queued job {job_id}")
```

### 3. Run the worker

```sh
python submit.py
pglater list --status queued
python -m pglater.worker worker --module examples.jobs
```

When the job is due, the worker prints `Starting report 42` and `Finished report 42`. It keeps polling for work. Press Ctrl+C, then run `pglater stats` to see the completed job.

## Integrate with an application

Register synchronous handlers in an importable module, for example `myapp.jobs`. The worker passes the JSON payload as keyword arguments.

```python
from pglater import scheduler

@scheduler.job("report")
def report(number: int) -> None:
    print(f"Generating report {number}")
```

Pass the same Psycopg 3 connection or active transaction used for your application write. This example assumes your application has a `report_requests` table.

```python
with db.transaction() as tx:
    row = db.execute("INSERT INTO report_requests DEFAULT VALUES RETURNING id").fetchone()
    number = row[0]
    enqueue(tx, "report", {"number": number}, queue="reports", key=f"report:{number}")
```

Start one or more worker processes with `pglater worker --module myapp.jobs --queue reports`. All workers on a queue must register its handlers. An unknown handler consumes attempts like any other failure.

- Omit `run_at` for immediate work. Otherwise pass a timezone-aware datetime.
- A successful insert returns the job ID. A duplicate `key` returns `None` without changing the existing job. Keys are unique across queues while the row exists.
- The caller controls commit and rollback. Use an explicit transaction when grouping writes on an autocommit connection.

### Recurring jobs

```python
from pglater import schedule, unschedule

with db.transaction():
    schedule(db, "hourly-report", "0 * * * *", "report", {"number": 42}, queue="reports")
```

Cron expressions use five numeric fields in UTC, from minute through day of week. The example first fires at the next full hour. Run a worker on the matching queue.

Reusing the schedule key updates the definition. Keeping the same expression preserves missed runs. Changing it starts from the next matching time. Workers catch up one occurrence per schedule per sweep. Runs can overlap. Calling `unschedule(db, "hourly-report")` stops future creation and leaves existing jobs intact.

## Django integration

Install the optional adapter from the repository root with
`python -m pip install ".[django]"`. Add `"pglater.django"` to
`INSTALLED_APPS`. Apply the [PostgreSQL migrations](#existing-postgresql-databases)
on the target database. Django's migrate command does not create pgLater tables.

For example, with a Report model that has a ready flag:

```python
# reports/services.py
from django.db import transaction
from pglater.django import enqueue
from .models import Report

def request_report():
    with transaction.atomic():
        report = Report.objects.create()
        enqueue("build_report", {"report_id": report.pk}, key=f"report:{report.pk}")
        return report
```

```python
# reports/jobs.py
from pglater import scheduler
from .models import Report

@scheduler.job("build_report")
def build_report(report_id):
    Report.objects.filter(pk=report_id).update(ready=True)
```

Run `python manage.py runjobs` to discover installed apps' jobs.py modules.
Use `--module reports.jobs` to import a specific module. The command accepts
`--database`, `--queue`, `--lease-seconds` and `--no-listen`. The worker
uses the chosen PostgreSQL alias from DATABASES. Use direct credentials,
without Django's assume_role option.

The enqueue call uses the active Django cursor immediately. It participates
in savepoints and returns the job ID or None on duplicate keys. Outside an
atomic block Django's normal autocommit rules apply. For multiple databases,
use the same alias for atomic(using=...), ORM writes, enqueue(using=...)
and runjobs --database. Handler ORM queries still follow Django routing.

To try this locally after the quickstart, run
`python examples/django_demo/demo.py`. The [demo](examples/django_demo/demo.py)
creates a disposable schema in pglater_test, checks rollback and visibility,
starts a worker, and reads the completed report through the ORM.

## Operator CLI

| Command | Behavior |
| --- | --- |
| `pglater worker --module myapp.jobs` | Process the default queue until interrupted |
| `pglater list --queue reports --status dead --limit 10` | Show the newest matching jobs without payloads or raw errors |
| `pglater stats --queue reports --json` | Count jobs by state, including due jobs and expired leases |
| `pglater retry 42` | Requeue dead job 42 immediately and reset its attempt budget |
| `pglater cancel 42` | Cancel job 42 only if it is still queued |

Both read commands support `--json`. Inspect `last_error` before retrying because retry clears it. Mutations exit with code 1 for a missing or ineligible job. Invalid arguments exit with code 2.

## Worker wake-ups

With migration 003 installed, each worker opens one extra PostgreSQL session
to listen for its queue. A trigger sends an empty notification when a job
becomes immediately eligible. Workers see the hint after commit. They still
check PostgreSQL once a second when idle so delayed jobs, retry deadlines,
cron and lease recovery continue to work without notifications.

Use `pglater worker --module myapp.jobs --no-listen` to avoid the extra
session, including when using a transaction-pooling proxy. A disconnected
listener retries in the background. The worker still needs its normal
database connection to claim jobs. Restart workers after installing the
trigger. To upgrade an existing local Compose database with migrations
001 and 002 already installed, run these commands once.

```sh
docker compose exec -T db psql -U postgres -d pglater_dev -v ON_ERROR_STOP=1 -f /migrations/003_notify.sql
docker compose exec -T db psql -U postgres -d pglater_test -v ON_ERROR_STOP=1 -f /migrations/003_notify.sql
```

## Delivery and recovery

If the main PostgreSQL session drops, the worker rebuilds its pool and
resubscribes when notifications are enabled. Consecutive connection failures
add waits of 1, 2, 4, 8, 16 and then 30 seconds between attempts. A successful
queue loop resets this delay. Connection setup takes additional time. Monitor
repeated database warnings because a bad connection setting can also cause
persistent retries. Keep a supervisor for process crashes.

A handler can commit its work and then lose the connection before pgLater
records success. After lease expiry the job can run again if attempts remain.
Use a stable business key or a conditional update to make repeats safe.
Run `python scripts/check_reconnect.py` with the local test environment below
to reproduce this case. It disconnects only its own Docker test worker session.

```text
queued  ──claim──► running ──success──► done
   │                  │
   │                  ├──failure or expiry──► queued (attempts remain)
   │                  └──failure or expiry──► dead   (budget exhausted)
   └──cancel──► cancelled
```

**Handlers must tolerate repeated execution.** A worker can finish an external request and crash before PostgreSQL records success. Use a stable business identifier to deduplicate external effects. The enqueue key only deduplicates submissions.

| Mechanism | Behavior |
| --- | --- |
| Claims | A short transaction uses `FOR UPDATE SKIP LOCKED`. Eligible jobs are selected by due time and ID. Ordering is best effort. |
| Leases | The default lease lasts 30 seconds and renews every 10 seconds. Set `--lease-seconds` to adjust it. Only a live owner can record completion. |
| Recovery | Workers check for expired claims between jobs, at most once a second. Busy queues can delay recovery. Keep a worker running for each queue. |
| Retries | Handler failures wait 1.5–2 seconds, then 3–4 seconds, doubling with jitter up to one hour. Each claim consumes an attempt, including crashes. The default limit is five. |
| Shutdown | SIGTERM lets the current handler finish. A stalled handler can keep renewing. Bound external calls and check `scheduler.lease_lost()` between long steps. |

Supervise worker processes and retain or archive finished rows according to your needs. Repeated crashes can exhaust the budget before a handler succeeds. See [design decisions](docs/design.md) for transaction boundaries and failure cases.

## Existing PostgreSQL databases

Apply missing migrations in order, once per database. Start with [001_jobs.sql](migrations/001_jobs.sql), then [002_schedules.sql](migrations/002_schedules.sql) and [003_notify.sql](migrations/003_notify.sql). Restart workers after upgrading. Workers without migration 002 can still process one-off jobs. Compose initialization scripts do not rerun on existing volumes.

## Verify the scheduler

```sh
python -m pytest -q
python scripts/explain_claim.py
docker compose run --build --rm chaos
```

The integration tests use the local `pglater_test` database on port 55432. The [claim plan script](scripts/explain_claim.py) rolls back its sample rows. The [chaos harness](chaos/run_chaos.py) uses an isolated test schema, starts three Linux workers, repeatedly kills and replaces a random worker, and writes `results/summary.json`.

### Recorded crash tests

Each run used 1,000 jobs, a five-second lease and 33 SIGKILL signals. Both runs completed all jobs with zero lost, stuck or dead rows. The extra executions show why idempotent handlers matter.

| Recorded run | Executions | Duplicates | Measured reclaims | Mean time to reclaim |
| --- | ---: | ---: | ---: | ---: |
| [Run 1](chaos/results/summary.json) | 1,001 | 1 (0.1%) | 31 | 5.19 s |
| [Run 2](docs/day7.json) | 1,003 | 3 (0.3%) | 33 | 5.28 s |

A kill between jobs has no reclaim sample. These local runs used the original jobs schema. They do not measure recurring scheduling or production throughput.

For shorter demonstrations, run `docker compose run --build --rm chaos sh /app/examples/shutdown.sh` or `docker compose run --build --rm chaos python /app/examples/recovery.py`. The recovery example deliberately triggers handler errors.

## Throughput benchmark

On a local PostgreSQL 16 Docker setup, eight workers completed a median
of **1,360 preloaded no-op jobs/s** across three 10,000-job trials, 4.88x
the single-worker median. See the [benchmark report](benchmarks/README.md)
for raw results, workload limits, hardware and reproduction commands.

With a simulated 50 ms blocking wait per job, the median rose from 16.76
jobs/s with one worker to 134.21 with eight. All 12,000 measured jobs
completed in one attempt. See the [simulated I/O results](benchmarks/README.md#simulated-io-workload).

In [500 paired arrivals](benchmarks/README.md#idle-dispatch-latency),
LISTEN/NOTIFY reduced local idle dispatch p95 from 978.50 ms to 19.20 ms
compared with one-second polling. Timing includes commit and claim work
and ends when the handler starts.
