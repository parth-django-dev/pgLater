"""Single-process worker. Run one process per container."""

import argparse
import logging
import os
import signal
from datetime import timedelta
from importlib import import_module
from threading import Event, Thread
from time import monotonic
from types import FrameType
from uuid import uuid4

from psycopg_pool import ConnectionPool

from . import scheduler
from .claim import claim
from .lease import Lease
from .reaper import reap

log = logging.getLogger(__name__)


def run_once(pool: ConnectionPool, queue: str, stop: Event, lease_seconds: int = 30) -> bool:
    duration = timedelta(seconds=lease_seconds)
    owner = uuid4().hex
    with pool.connection() as db:
        if stop.is_set():
            return False
        task = claim(db, owner, queue=queue, lease=duration)
        if task is None or stop.is_set():
            db.rollback()
            return False

    lease = Lease(pool, task["id"], owner, duration)
    finished = Event()
    thread = Thread(target=lease.heartbeat, args=(finished,), name="pglater-heartbeat")
    thread.start()
    token = scheduler._lost.set(lease.lost)
    error = None
    try:
        scheduler.dispatch(task["name"], task["payload"])
    except Exception as exc:
        log.exception("Job %s failed", task["id"])
        error = f"{type(exc).__name__}: {exc}".replace("\x00", "")[:2000]
    finally:
        scheduler._lost.reset(token)
        finished.set()
        thread.join()

    lease.update(finish=True, error=error)
    return True


def main() -> None:
    parser = argparse.ArgumentParser(prog="pglater worker")
    parser.add_argument("command", choices=["worker"])
    parser.add_argument("--module", default=os.getenv("PGLATER_MODULE", "jobs"))
    parser.add_argument("--queue", default="default")
    parser.add_argument("--lease-seconds", type=int, default=30)
    args = parser.parse_args()
    if args.lease_seconds <= 0:
        parser.error("--lease-seconds must be positive")
    logging.basicConfig(level=logging.INFO)
    stop = Event()

    def shutdown(signum: int, frame: FrameType | None) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    import_module(args.module)
    with ConnectionPool(os.environ["DATABASE_URL"], min_size=1, max_size=1) as pool:
        next_sweep = 0.0
        while not stop.is_set():
            if monotonic() >= next_sweep:
                with pool.connection() as db:
                    reap(db, args.queue)
                next_sweep = monotonic() + 1
            if not run_once(pool, args.queue, stop, args.lease_seconds):
                stop.wait(1)


if __name__ == "__main__":
    main()
