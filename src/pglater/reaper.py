"""Recover a bounded batch of expired jobs in the caller's transaction."""

from typing import Any

from psycopg import Connection


def reap(db: Connection[Any], queue: str = "default") -> int:
    return db.execute(
        """
        WITH expired AS (
            SELECT id FROM jobs
            WHERE queue = %s AND status = 'running' AND locked_until <= now()
            ORDER BY locked_until, id LIMIT 100
            FOR UPDATE SKIP LOCKED
        )
        UPDATE jobs j
        SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
            locked_by = NULL, locked_until = NULL,
            last_error = coalesce(last_error, 'lease expired'),
            finished_at = CASE WHEN attempts >= max_attempts THEN now() END
        FROM expired WHERE j.id = expired.id
        """,
        (queue,),
    ).rowcount
