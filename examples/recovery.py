"""Local Docker walkthrough of a killed worker and an invalid report."""

import os
import select
import subprocess
import sys
import time
from uuid import uuid4

import psycopg

from pglater import enqueue

QUEUE = uuid4().hex
DSN = "host=db user=postgres dbname=pglater_test connect_timeout=5"


def start_worker(capture: bool = False) -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "pglater.worker",
            "worker",
            "--module",
            "examples.jobs",
            "--queue",
            QUEUE,
            "--lease-seconds",
            "3",
        ],
        stdout=subprocess.PIPE if capture else None,
        env={**os.environ, "DATABASE_URL": DSN, "PGPASSWORD": os.environ["POSTGRES_PASSWORD"]},
    )


def main() -> None:
    with psycopg.connect(DSN, password=os.environ["POSTGRES_PASSWORD"], autocommit=True) as db:
        worker = None
        try:
            enqueue(db, "report", {"number": 1, "delay": 2}, queue=QUEUE)
            worker = start_worker(capture=True)
            deadline = time.monotonic() + 35
            output = worker.stdout
            if output is None or not select.select([output], [], [], 10)[0]:
                raise TimeoutError("First worker did not start the report")
            if output.readline().strip() != b"Starting report 1":
                raise RuntimeError("Unexpected first worker output")
            print("Sending SIGKILL during report 1", flush=True)
            worker.kill()
            print("First worker exit code", worker.wait(timeout=5), flush=True)
            # Omitting the required number makes the report fail every time.
            enqueue(db, "report", {}, queue=QUEUE, max_attempts=3)
            worker = start_worker()
            previous: dict[int, tuple[str, int]] = {}
            while time.monotonic() < deadline:
                rows = db.execute(
                    """
                    SELECT id, status, attempts, run_at, last_error, finished_at,
                           run_at - clock_timestamp() AS remaining
                    FROM jobs WHERE queue=%s ORDER BY id
                    """,
                    (QUEUE,),
                ).fetchall()
                for row in rows:
                    if previous.get(row[0]) != row[1:3]:
                        print(
                            row[:3],
                            "seconds until due:",
                            round(row[6].total_seconds(), 2),
                            flush=True,
                        )
                        previous[row[0]] = row[1:3]
                if all(row[1] in ("dead", "done") for row in rows):
                    return
                if worker.poll() is not None:
                    raise RuntimeError("Replacement worker exited early")
                time.sleep(0.05)
            raise TimeoutError("Jobs still pending")
        finally:
            if worker is not None and worker.poll() is None:
                worker.terminate()
                worker.wait(timeout=8)
            db.execute("DELETE FROM jobs WHERE queue=%s", (QUEUE,))


if __name__ == "__main__":
    main()
