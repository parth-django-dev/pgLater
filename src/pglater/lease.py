"""Renew a running claim and guard its terminal transition."""

import logging
from contextlib import nullcontext
from dataclasses import dataclass, field
from datetime import timedelta
from threading import Event

from psycopg import Pipeline, sql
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
        # Submit the ordered statements together. Read rowcount only after
        # pipeline synchronization and a successful transaction commit.
        with (
            self.pool.connection() as db,
            db.pipeline() if Pipeline.is_supported() else nullcontext(),
        ):
            # Acquire the row before checking expiry so lock waits cannot
            # make a transaction-start timestamp authorize a late update.
            db.execute("SET LOCAL lock_timeout = '1s'")
            db.execute("SET LOCAL statement_timeout = '5s'")
            db.execute("SELECT id FROM jobs WHERE id = %s FOR UPDATE", (self.job_id,))
            if not finish:
                change = "locked_until = clock_timestamp() + %(duration)s"
            elif error is None:
                change = """
                    status = 'done', last_error = NULL, finished_at = clock_timestamp(),
                    locked_by = NULL, locked_until = NULL
                """
            else:
                change = """
                    status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
                    last_error = %(error)s, locked_by = NULL, locked_until = NULL,
                    finished_at = CASE WHEN attempts >= max_attempts THEN clock_timestamp() END,
                    run_at = CASE WHEN attempts >= max_attempts THEN run_at
                        ELSE clock_timestamp() + interval '1 second' *
                            least(3600.0, power(2.0::float8, least(attempts, 12))) *
                            (0.75 + random() * 0.25) END
                """
            result = db.execute(
                sql.SQL("""
                    UPDATE jobs SET {}
                    WHERE id = %(id)s AND status = 'running' AND locked_by = %(owner)s
                      AND locked_until > clock_timestamp()
                """).format(sql.SQL(change)),
                {"duration": self.duration, "id": self.job_id, "owner": self.owner, "error": error},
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
