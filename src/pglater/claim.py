"""Claim a single due job within a short caller-owned transaction."""

from datetime import timedelta
from typing import Any

from psycopg import Connection
from psycopg.rows import dict_row

CLAIM_SQL = """
    UPDATE jobs
    SET status = 'running', locked_by = %(worker)s,
        locked_until = now() + %(lease)s::interval,
        attempts = attempts + 1
    WHERE id = (
        SELECT id FROM jobs
        WHERE status = 'queued' AND queue = %(queue)s AND run_at <= now()
        ORDER BY run_at, id
        LIMIT 1 FOR UPDATE SKIP LOCKED
    )
    RETURNING *
"""


def claim(
    conn: Connection[Any],
    worker: str,
    *,
    queue: str = "default",
    lease: timedelta = timedelta(seconds=30),
) -> dict[str, Any] | None:
    """Commit promptly after claiming, before starting the handler."""
    if not worker or lease <= timedelta(0):
        raise ValueError("A worker ID and positive lease are required")
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(CLAIM_SQL, {"worker": worker, "queue": queue, "lease": lease})
        return cur.fetchone()
