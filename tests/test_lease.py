import os
from datetime import timedelta
from uuid import uuid4

from psycopg_pool import ConnectionPool

from pglater import enqueue
from pglater.claim import claim
from pglater.lease import Lease


def test_expired_and_replaced_claims():
    queue = uuid4().hex
    with ConnectionPool(
        "host=127.0.0.1 hostaddr=127.0.0.1 port=55432 dbname=pglater_test user=postgres",
        kwargs={"password": os.environ["POSTGRES_PASSWORD"]},
        min_size=1, max_size=1,
    ) as pool:
        try:
            with pool.connection() as db:
                job_id = enqueue(db, "example", {}, queue=queue)
                assert claim(db, queue, queue=queue)["id"] == job_id
                db.execute("UPDATE jobs SET locked_until = now() WHERE id = %s", (job_id,))

            def original():
                return Lease(pool, job_id, queue, timedelta(seconds=30))

            assert not original().update()
            assert not original().update(finish=True)
            with pool.connection() as db:
                db.execute(
                    """UPDATE jobs SET locked_by = 'replacement',
                       locked_until = now() + interval '1 minute' WHERE id = %s""",
                    (job_id,),
                )
            assert not original().update(finish=True, error="late failure")
            with pool.connection() as db:
                assert db.execute(
                    "SELECT status, locked_by, last_error FROM jobs WHERE id = %s", (job_id,)
                ).fetchone() == ("running", "replacement", None)
        finally:
            with pool.connection() as db:
                db.execute("DELETE FROM jobs WHERE queue = %s", (queue,))
