"""Renew a running claim and guard its terminal transition."""

import logging
from dataclasses import dataclass, field
from datetime import timedelta
from threading import Event

from psycopg_pool import ConnectionPool

log = logging.getLogger(__name__)


@dataclass
class Lease:
    pool: ConnectionPool
    job_id: int
    owner: str
    duration: timedelta
    lost: Event = field(default_factory=Event)

    def update(self, *, finish: bool = False, error: str | None = None) -> bool:
        if self.lost.is_set():
            return False
        with self.pool.connection() as db:
            # Acquire the row before checking expiry so lock waits cannot
            # make a transaction-start timestamp authorize a late update.
            db.execute("SET LOCAL lock_timeout = '1s'")
            db.execute("SET LOCAL statement_timeout = '5s'")
            db.execute("SELECT id FROM jobs WHERE id = %s FOR UPDATE", (self.job_id,))
            result = db.execute(
                """
                UPDATE jobs
                SET locked_until = CASE WHEN %(finish)s THEN NULL
                                        ELSE clock_timestamp() + %(duration)s END,
                    locked_by = CASE WHEN %(finish)s THEN NULL ELSE locked_by END,
                    status = CASE WHEN %(finish)s THEN %(status)s ELSE status END,
                    last_error = CASE WHEN %(finish)s THEN %(error)s ELSE last_error END,
                    finished_at = CASE WHEN %(finish)s THEN clock_timestamp() END
                WHERE id = %(id)s AND status = 'running' AND locked_by = %(owner)s
                  AND locked_until > clock_timestamp()
                """,
                {
                    "finish": finish,
                    "duration": self.duration,
                    "id": self.job_id,
                    "owner": self.owner,
                    "status": "dead" if error else "done",
                    "error": error,
                },
            )
        if not result.rowcount:
            self.lost.set()
            log.warning("Job %s lost lease", self.job_id)
            return False
        return True

    def heartbeat(self, finished: Event) -> None:
        while not finished.wait(self.duration.total_seconds() / 3):
            try:
                if not self.update():
                    return
            except Exception:
                self.lost.set()
                log.exception("Job %s lost lease: renewal could not be confirmed", self.job_id)
                return
