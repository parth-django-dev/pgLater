"""Verify recovery after losing the worker connection before acknowledgement."""

import os
import subprocess
import sys
import time
from uuid import uuid4

import psycopg
from psycopg.conninfo import make_conninfo

from pglater import enqueue
from pglater.worker import serve

LOCAL = "host=127.0.0.1 hostaddr=127.0.0.1 port=55432 dbname=pglater_test user=postgres"


def worker(queue: str) -> None:
    deliveries = 0

    def dispatch(name: str, payload: dict[str, object]) -> None:
        nonlocal deliveries
        deliveries += 1
        if deliveries == 1:
            # Only disconnect this test's idle pool connection, never the server.
            with psycopg.connect(LOCAL, autocommit=True) as control:
                rows = control.execute(
                    """SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                       WHERE application_name=%s AND datname=current_database()
                       AND state='idle' AND pid<>pg_backend_pid()""",
                    (queue,),
                ).fetchall()
                if rows != [(True,)]:
                    raise SystemExit("Expected one test worker connection")
        elif deliveries != 2:
            raise RuntimeError("Unexpected extra delivery")

    serve(make_conninfo(LOCAL, application_name=queue), None, queue, 3, False, dispatch=dispatch)


def check() -> None:
    queue = "reconnect_" + uuid4().hex
    with psycopg.connect(LOCAL, autocommit=True) as db:
        job = enqueue(db, "reconnect", {}, queue=queue)
        try:
            with subprocess.Popen(
                [sys.executable, __file__, queue], env={**os.environ, "PGLATER_CHECK_QUEUE": queue}
            ) as proc:
                try:
                    deadline = time.monotonic() + 30
                    while proc.poll() is None and time.monotonic() < deadline:
                        row = db.execute(
                            "SELECT status, attempts FROM jobs WHERE id=%s", (job,)
                        ).fetchone()
                        if row == ("done", 2):
                            print("Same worker completed the expired job on attempt two.")
                            return
                        time.sleep(0.1)
                    raise RuntimeError("Worker exited or timed out")
                finally:
                    if proc.poll() is None:
                        proc.terminate()
        finally:
            db.execute("DELETE FROM jobs WHERE queue=%s", (queue,))


if __name__ == "__main__":
    os.environ["PGPASSWORD"] = os.environ["POSTGRES_PASSWORD"]
    if len(sys.argv) == 1:
        check()
    elif sys.argv[1] == os.environ.get("PGLATER_CHECK_QUEUE"):
        worker(sys.argv[1])
