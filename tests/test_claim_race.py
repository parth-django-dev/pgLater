import os
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import psycopg

from pglater import enqueue
from pglater.claim import claim


def connect():
    return psycopg.connect(
        host="127.0.0.1", hostaddr="127.0.0.1", port=55432,
        user="postgres", password=os.environ["POSTGRES_PASSWORD"],
        dbname="pglater_test",
    )


def test_concurrent_claims():
    queue = uuid4().hex
    ready = Barrier(8, timeout=15)

    def drain(worker):
        ids = []
        with connect() as db:
            ready.wait()
            while True:
                with db.transaction():
                    job = claim(db, str(worker), queue=queue)
                if job is None:
                    return ids
                ids.append(job["id"])

    with connect() as db:
        with db.transaction():
            expected = [enqueue(db, "demo", {}, queue=queue) for _ in range(100)]
            later = db.execute("SELECT now() + interval '1 day'").fetchone()[0]
            future = enqueue(db, "demo", {}, queue=queue, run_at=later)
        try:
            with ThreadPoolExecutor(max_workers=8) as pool:
                actual = [i for batch in pool.map(drain, range(8)) for i in batch]
            assert sorted(actual) == sorted(expected)
            assert db.execute(
                "SELECT status, attempts FROM jobs WHERE id = %s", (future,)
            ).fetchone() == ("queued", 0)
        finally:
            db.rollback()
            db.execute("DELETE FROM jobs WHERE queue = %s", (queue,))
            db.commit()
