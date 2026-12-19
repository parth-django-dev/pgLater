import os
from uuid import uuid4

import psycopg

from pglater import enqueue


def test_enqueue():
    key = uuid4().hex
    with psycopg.connect(host="127.0.0.1", port=55432, user="postgres",
                         password=os.environ["POSTGRES_PASSWORD"],
                         dbname="pglater_test", hostaddr="127.0.0.1") as db:
        with db.transaction():
            job = enqueue(db, "demo", {"n": 1}, key=key)
            assert job is not None
            assert enqueue(db, "demo", {"n": 1}, key=key) is None
        sql = "SELECT payload FROM jobs WHERE idempotency_key = %s"
        with db.transaction():
            assert db.execute(sql, (key,)).fetchall() == [({"n": 1},)]
        with db.transaction(force_rollback=True) as tx:
            assert enqueue(tx, "demo", {}, key=key + "x") is not None
        assert db.execute(sql, (key + "x",)).fetchall() == []
        db.execute("DELETE FROM jobs WHERE idempotency_key = %s", (key,))
