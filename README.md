# pglater

Schedule Python jobs in the PostgreSQL transaction that writes your application
data. The worker runs synchronous Python handlers. The archived Psycopg 2 worker
in prototype/ uses a separate schema and cannot run these jobs.

## Local setup (PowerShell)

Use Python 3.11+ and Docker Desktop running Linux containers. Run from the repo root.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
if (!(Test-Path .env)) {
    Set-Content .env -Encoding ascii -Value ('POSTGRES_PASSWORD=' + [guid]::NewGuid().ToString('N'))
}
$env:POSTGRES_PASSWORD = (Get-Content .env -Raw).Trim().Split('=', 2)[1]
docker compose up -d --wait
```

Apply the migration once per fresh database. The Compose initialization script
creates pglater_test alongside pglater_dev on first volume creation.

```powershell
docker compose exec -T db psql -U postgres -d pglater_dev -v ON_ERROR_STOP=1 -f /migrations/001_jobs.sql
docker compose exec -T db psql -U postgres -d pglater_test -v ON_ERROR_STOP=1 -f /migrations/001_jobs.sql
```

## Schedule a job

```python
import os
import psycopg
from pglater import enqueue

with psycopg.connect(host="127.0.0.1", port=55432, user="postgres",
                     password=os.environ["POSTGRES_PASSWORD"], dbname="pglater_dev") as db:
    with db.transaction() as tx:
        # Write application data on db here.
        job_id = enqueue(tx, "release", {"hold_id": 42}, key="release:42")
```

Pass an aware datetime as run_at to schedule for later. A duplicate key returns
None. See [design notes](docs/design.md) for transaction and key scope.

Run `.\.venv\Scripts\python.exe -m pytest` against the local Docker test database.

## Running a worker

Set DATABASE_URL to your application database and install your handler module.
Run `pglater worker --module myapp.jobs --queue default`. The default module is
`jobs`, configurable with PGLATER_MODULE. Every worker on a queue must register
all its handlers. Payload keys become keyword arguments.

```python
from pglater import scheduler

@scheduler.job("report")
def report(number):
    print(f"Report {number}")
```

The worker polls every second when idle. SIGTERM and SIGINT let the current
handler finish before exit. Allow a shutdown timeout longer than the handler.
Handler failures, including unknown names, retry up to the configured attempt limit.

### Linux shutdown walkthrough

Start the local Compose database and apply the migration first. From the repo
root in PowerShell, use the generated local .env with only POSTGRES_PASSWORD.

```powershell
docker run --name pglater-day3-deps python:3.12-slim python -m pip install "psycopg[binary,pool]>=3.2,<4"
docker commit pglater-day3-deps pglater-local:day3
docker rm pglater-day3-deps
docker run --rm --network pglater_default --env-file .env -v "${PWD}/src:/app/src:ro" -v "${PWD}/examples:/app/examples:ro" pglater-local:day3 sh /app/examples/shutdown.sh
```

The example uses a unique queue in pglater_test. Look for report 50 finishing
after SIGTERM, exit status 0, 50 done rows and report 51 queued with zero
attempts. The script removes its own rows after printing the summary.

## Leases

Workers claim for 30 seconds by default and renew every 10 seconds, including
while draining after SIGTERM. Set --lease-seconds to a positive integer longer
than expected database and process pauses. Renewal runs at one third of that
interval. The shutdown example uses a three-second lease for a four-second job.

After a rejected or unconfirmed renewal the worker skips completion. A
synchronous handler cannot be safely interrupted by the heartbeat thread.
In a handler, check scheduler.lease_lost() between chunks and return early
if true. This flag reports detected loss only. Keep effects idempotent.
Each worker checks its queue for expired leases between jobs.

## Recovery and retries

Workers check their own queue on startup and at most once per second between
jobs. Each sweep recovers up to 100 expired claims. A busy worker finishes its
handler before sweeping again. Keep a worker running for each queue.

A claim consumes an attempt, including when the process crashes. Expired jobs
are eligible immediately after recovery. Handler errors schedule another try
after 75 to 100 percent of min(2^attempts, 3600) seconds. The first two waits
are 1.5 to 2 seconds and 3 to 4 seconds, plus polling and queue latency.
After max_attempts (default 5), failures and expired claims become dead.
Inspect last_error and finished_at on the jobs table. Rows remain for review.

A crash can happen before a handler starts or after it produces an external
effect. Claims can exhaust the budget without a successful execution.
Use idempotent handlers and supervise the worker process.

### Recovery walkthrough

Use the local image and database from the shutdown walkthrough above.

```powershell
docker run --rm --network pglater_default --env-file .env -v "${PWD}/src:/app/src:ro" -v "${PWD}/examples:/app/examples:ro" pglater-local:day3 env PYTHONPATH=/app/src:/app python /app/examples/recovery.py
```

The first report should finish on attempt two after SIGKILL. The second
deliberately omits a required argument. Expect three TypeError logs and a
dead row. The example cleans up its own queue after printing the transitions.
