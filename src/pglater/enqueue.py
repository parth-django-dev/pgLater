"""Schedule jobs on an existing Psycopg 3 connection."""

from datetime import datetime
from typing import Any

from psycopg import Connection, Transaction
from psycopg.rows import tuple_row
from psycopg.types.json import Jsonb


def enqueue(
    conn: Connection[Any] | Transaction,
    name: str,
    payload: dict[str, Any],
    *,
    run_at: datetime | None = None,
    queue: str = "default",
    key: str | None = None,
    max_attempts: int = 5,
) -> int | None:
    """Return the inserted ID or None for an existing key. Never commit here."""
    db = conn.connection if isinstance(conn, Transaction) else conn
    with db.cursor(row_factory=tuple_row) as cur:
        return insert_job(cur, name, payload, run_at, queue, key, max_attempts)


def insert_job(
    cur: Any,
    name: str,
    payload: dict[str, Any],
    run_at: datetime | None,
    queue: str,
    key: str | None,
    max_attempts: int,
) -> int | None:
    """Share SQL while letting each adapter own its cursor and error handling."""
    if run_at is not None and run_at.utcoffset() is None:
        raise ValueError("run_at must be timezone-aware")

    cur.execute(
        """
        INSERT INTO jobs (queue, name, payload, run_at, idempotency_key, max_attempts)
        VALUES (%s, %s, %s, COALESCE(%s, now()), %s, %s)
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING id
        """,
        (queue, name, Jsonb(payload), run_at, key, max_attempts),
    )
    row = cur.fetchone()
    return None if row is None else int(row[0])
