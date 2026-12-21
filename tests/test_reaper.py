import os
from uuid import uuid4

import psycopg

from pglater import enqueue
from pglater.claim import claim
from pglater.reaper import reap


def test_reap_respects_attempt_limit_and_live_claims():
    queue = uuid4().hex
    with psycopg.connect(
        host="127.0.0.1", hostaddr="127.0.0.1", port=55432, user="postgres",
        password=os.environ["POSTGRES_PASSWORD"], dbname="pglater_test",
    ) as db, db.transaction(force_rollback=True):
        for limit in (2, 1, 2):
            enqueue(db, "demo", {}, queue=queue, max_attempts=limit)
        for _ in range(3):
            assert claim(db, "original", queue=queue)
        db.execute(
            """UPDATE jobs SET locked_until = now()
               WHERE id IN (SELECT id FROM jobs WHERE queue=%s ORDER BY id LIMIT 2)""",
            (queue,),
        )
        assert reap(db, queue) == 2
        assert reap(db, queue) == 0
        assert db.execute(
            """SELECT status, attempts, locked_by, finished_at IS NOT NULL
               FROM jobs WHERE queue=%s ORDER BY id""", (queue,),
        ).fetchall() == [
            ("queued", 1, None, False),
            ("dead", 1, None, True),
            ("running", 1, "original", False),
        ]
        assert claim(db, "replacement", queue=queue)["attempts"] == 2
