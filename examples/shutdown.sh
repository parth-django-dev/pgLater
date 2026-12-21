#!/bin/sh
set -eu
export PYTHONPATH=/app/src:/app
export DATABASE_URL="host=db dbname=pglater_test user=postgres"
export PGPASSWORD="$POSTGRES_PASSWORD"
export QUEUE="demo-$(python -c 'import uuid; print(uuid.uuid4().hex)')"
python - <<'PY'
import os
import psycopg
from pglater import enqueue

with psycopg.connect(os.environ["DATABASE_URL"]) as db:
    for n in range(1, 52):
        enqueue(db, "report", {"number": n, "delay": 4 if n == 50 else 0},
                queue=os.environ["QUEUE"])
PY
python -m pglater.worker worker --lease-seconds 3 --module examples.jobs --queue "$QUEUE" >/tmp/reports &
worker=$!
for i in $(seq 1 200); do
    if grep -qx 'Starting report 50' /tmp/reports; then break; fi
    sleep 0.1
done
tail -3 /tmp/reports
kill -TERM "$worker"
wait "$worker"
echo "Worker exited with status 0"
tail -2 /tmp/reports
python - <<'PY'
import os
import psycopg

with psycopg.connect(os.environ["DATABASE_URL"]) as db:
    print(db.execute("""
        SELECT status, attempts, count(*), max((payload->>'number')::int)
        FROM jobs WHERE queue = %s GROUP BY status, attempts ORDER BY status
    """, (os.environ["QUEUE"],)).fetchall())
    db.execute("DELETE FROM jobs WHERE queue = %s", (os.environ["QUEUE"],))
PY
