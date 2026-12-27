"""Single-process worker. Run one process per container."""

import logging
import signal
from collections.abc import Callable, Iterator
from datetime import timedelta
from importlib import import_module
from threading import Event, Thread
from time import monotonic
from types import FrameType
from typing import Any
from uuid import uuid4

from psycopg import OperationalError
from psycopg_pool import ConnectionPool

from . import scheduler
from .claim import claim
from .lease import Lease
from .notify import notifications
from .reaper import reap
from .recurring import materialize

Dispatch = Callable[[str, dict[str, Any]], None]

log = logging.getLogger(__name__)
# Administrative shutdown, crash shutdown, startup and connection saturation.
_RECONNECT_STATES = {"57P01", "57P02", "57P03", "53300"}


def run_once(
    pool: ConnectionPool,
    queue: str,
    stop: Event,
    lease_seconds: int = 30,
    *,
    dispatch: Dispatch = scheduler.dispatch,
) -> bool:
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
        dispatch(task["name"], task["payload"])
    except Exception as exc:
        log.exception("Job %s failed", task["id"])
        error = f"{type(exc).__name__}: {exc}".replace("\x00", "")[:2000]
    finally:
        scheduler._lost.reset(token)
        finished.set()
        thread.join()

    lease.update(finish=True, error=error)
    return True


def serve(
    dsn: str,
    module: str | None,
    queue: str,
    lease_seconds: int,
    listen: bool = True,
    *,
    dispatch: Dispatch = scheduler.dispatch,
) -> None:
    logging.basicConfig(level=logging.INFO)
    stop = Event()

    def shutdown(signum: int, frame: FrameType | None) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    if module:
        import_module(module)
    delay = 1
    while not stop.is_set():
        try:
            for _ in _consume(dsn, queue, lease_seconds, listen, dispatch, stop):
                delay = 1
        except OperationalError as exc:
            # Retry connection failures, not errors like a cancelled statement.
            state = exc.sqlstate
            if state and not state.startswith("08") and state not in _RECONNECT_STATES:
                raise
            log.warning("Database unavailable (%s), reconnecting in %ss", type(exc).__name__, delay)
            stop.wait(delay)
            delay = min(delay * 2, 30)


def _consume(
    dsn: str,
    queue: str,
    lease_seconds: int,
    listen: bool,
    dispatch: Dispatch,
    stop: Event,
) -> Iterator[None]:
    with ConnectionPool(dsn, min_size=1, max_size=1, timeout=5) as pool:
        with pool.connection() as db:
            recurring = db.execute("SELECT to_regclass('schedules') IS NOT NULL").fetchone() == (
                True,
            )
            enabled = listen and db.execute(
                """SELECT EXISTS (SELECT FROM pg_trigger WHERE tgrelid = 'jobs'::regclass
                   AND tgname = 'pglater_ready' AND tgenabled IN ('O', 'A'))"""
            ).fetchone() == (True,)
        if listen and not enabled:
            log.info("Using polling. Install migration 003 and restart for notifications.")
        if not recurring:
            log.info("One-off jobs only. Apply migration 002 and restart to enable schedules.")
        with notifications(dsn, queue, enabled) as wake:
            next_sweep = 0.0
            while not stop.is_set():
                # Clear before checking the database so a concurrent commit wakes the wait.
                wake.clear()
                if monotonic() >= next_sweep:
                    with pool.connection() as db:
                        reap(db, queue)
                        if recurring:
                            materialize(db, queue)
                    next_sweep = monotonic() + 1
                if not run_once(pool, queue, stop, lease_seconds, dispatch=dispatch):
                    wake.wait(1)
                yield


if __name__ == "__main__":
    from .cli import main

    main()
