# pglater

Schedule Python jobs in the PostgreSQL transaction that writes your application
data. This Day 1 build supports enqueueing only. The archived Psycopg 2 worker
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

The proposed pytest is in [review/day1.patch](review/day1.patch). After review,
apply it with `git apply review/day1.patch` and run
`.\.venv\Scripts\python.exe -m pytest tests/test_enqueue.py`.
Use the local Docker test database only.
