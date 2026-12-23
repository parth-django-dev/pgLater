"""Optional wake-up hints. PostgreSQL rows remain the source of truth."""

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from threading import Event, Thread

import psycopg
from psycopg import sql

log = logging.getLogger(__name__)


def _listen(dsn: str, queue: str, wake: Event, closed: Event) -> None:
    while not closed.is_set():
        try:
            with psycopg.connect(dsn, autocommit=True, connect_timeout=5) as db:
                row = db.execute("SELECT 'pglater_' || md5(%s::text)", (queue,)).fetchone()
                assert row is not None
                db.execute(sql.SQL("LISTEN {}").format(sql.Identifier(row[0])))
                # Recheck after subscribing, including after reconnection.
                wake.set()
                while not closed.is_set():
                    for _ in db.notifies(timeout=0.5):
                        wake.set()
                        if closed.is_set():
                            return
        except psycopg.Error as exc:
            log.warning("LISTEN unavailable (%s), polling until reconnect", type(exc).__name__)
            closed.wait(5)


@contextmanager
def notifications(dsn: str, queue: str, enabled: bool) -> Iterator[Event]:
    wake = Event()
    if not enabled:
        yield wake
        return
    closed = Event()
    thread = Thread(
        target=_listen, args=(dsn, queue, wake, closed), name="pglater-listener", daemon=True
    )
    thread.start()
    try:
        yield wake
    finally:
        closed.set()
        thread.join(timeout=1)
