"""Inspect a real claim in a rolled-back transaction on local Docker only."""

import os
from datetime import timedelta
from uuid import uuid4

import psycopg

from pglater.claim import CLAIM_SQL

with psycopg.connect(
    host="127.0.0.1",
    hostaddr="127.0.0.1",
    port=55432,
    user="postgres",
    password=os.environ["POSTGRES_PASSWORD"],
    dbname="pglater_test",
) as db, db.transaction(force_rollback=True):
    queue = uuid4().hex
    db.execute(
        """
        INSERT INTO jobs (queue, name, run_at)
        SELECT %s, 'example', now() + (i - 1) * interval '1 minute'
        FROM generate_series(1, 1000) AS i
        """,
        (queue,),
    )
    plan = db.execute(
        "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + CLAIM_SQL,
        {"worker": "explain", "queue": queue, "lease": timedelta(seconds=30)},
    )
    for line, in plan:
        print(line)
