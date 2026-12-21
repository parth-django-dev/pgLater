"""Single-process worker. Run one process per container."""

import argparse
import logging
import os
import signal
from importlib import import_module
from threading import Event
from types import FrameType
from uuid import uuid4

from psycopg_pool import ConnectionPool

from . import scheduler
from .claim import claim

log = logging.getLogger(__name__)


def run_once(pool: ConnectionPool, queue: str, stop: Event) -> bool:
    owner = uuid4().hex
    with pool.connection() as db:
        if stop.is_set():
            return False
        task = claim(db, owner, queue=queue)
        if task is None or stop.is_set():
            db.rollback()
            return False

    error = None
    try:
        scheduler.dispatch(task["name"], task["payload"])
    except Exception as exc:
        log.exception("Job %s failed", task["id"])
        error = f"{type(exc).__name__}: {exc}".replace("\x00", "")[:2000]

    with pool.connection() as db:
        result = db.execute(
            """
            UPDATE jobs
            SET status = %s, last_error = %s, finished_at = now(),
                locked_by = NULL, locked_until = NULL
            WHERE id = %s AND status = 'running' AND locked_by = %s
            """,
            ("dead" if error else "done", error, task["id"], owner),
        )
        if not result.rowcount:
            log.warning("Job %s lost ownership", task["id"])
    return True


def main() -> None:
    parser = argparse.ArgumentParser(prog="pglater worker")
    parser.add_argument("command", choices=["worker"])
    parser.add_argument("--module", default=os.getenv("PGLATER_MODULE", "jobs"))
    parser.add_argument("--queue", default="default")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    stop = Event()

    def shutdown(signum: int, frame: FrameType | None) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    import_module(args.module)
    with ConnectionPool(os.environ["DATABASE_URL"], min_size=1, max_size=1) as pool:
        while not stop.is_set():
            if not run_once(pool, args.queue, stop):
                stop.wait(1)


if __name__ == "__main__":
    main()
