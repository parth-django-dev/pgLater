"""Recurring jobs with minute precision and UTC schedules."""

import re
from datetime import UTC, datetime
from typing import Any

from croniter import croniter  # type: ignore[import-untyped]
from psycopg import Connection
from psycopg.rows import tuple_row
from psycopg.types.json import Jsonb


def next_fire(cron: str, after: datetime) -> datetime:
    if len(cron.split()) != 5 or not re.fullmatch(r"[0-9*/ ,\-]+", cron):
        raise ValueError("Expected five numeric cron fields in UTC")
    result: datetime = croniter(cron, after.astimezone(UTC)).get_next(datetime)
    return result


def schedule(
    db: Connection[Any],
    key: str,
    cron: str,
    name: str,
    payload: dict[str, Any],
    *,
    queue: str = "default",
    max_attempts: int = 5,
) -> int:
    """Create or update a recurring job in the caller's transaction."""
    if not key.strip() or not name.strip() or max_attempts < 1:
        raise ValueError("Provide a key, a handler and a positive attempt limit")
    cron = " ".join(cron.split())
    with db.cursor(row_factory=tuple_row) as cur:
        cur.execute("SELECT clock_timestamp()")
        (now,) = cur.fetchone() or ()
        first = next_fire(cron, now)
        cur.execute(
            """
            INSERT INTO schedules (schedule_key, cron, name, payload, queue, max_attempts, next_fire)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (schedule_key) DO UPDATE SET
                name = excluded.name, payload = excluded.payload, queue = excluded.queue,
                max_attempts = excluded.max_attempts, cron = excluded.cron,
                next_fire = CASE WHEN schedules.cron = excluded.cron
                                 THEN schedules.next_fire ELSE excluded.next_fire END
            RETURNING id
        """,
            (key, cron, name, Jsonb(payload), queue, max_attempts, first),
        )
        (schedule_id,) = cur.fetchone() or ()
        return int(schedule_id)


def unschedule(db: Connection[Any], key: str) -> bool:
    """Stop future occurrences. Existing jobs remain executable."""
    return db.execute("DELETE FROM schedules WHERE schedule_key = %s", (key,)).rowcount == 1


def materialize(db: Connection[Any], queue: str) -> int:
    """Lock due schedules, insert their jobs and advance deadlines atomically."""
    with db.transaction(), db.cursor(row_factory=tuple_row) as cur:
        cur.execute(
            """
            SELECT id, cron, next_fire FROM schedules
            WHERE queue = %s AND next_fire <= now()
            ORDER BY next_fire, id LIMIT 100 FOR UPDATE SKIP LOCKED
        """,
            (queue,),
        )
        count = 0
        for schedule_id, cron, due in cur.fetchall():
            following = next_fire(cron, due)
            cur.execute(
                """
                INSERT INTO jobs (schedule_id, fire_time, run_at, queue, name, payload, max_attempts)
                SELECT id, next_fire, next_fire, queue, name, payload, max_attempts
                FROM schedules WHERE id = %s
                ON CONFLICT (schedule_id, fire_time) WHERE schedule_id IS NOT NULL DO NOTHING
            """,
                (schedule_id,),
            )
            count += cur.rowcount
            cur.execute(
                "UPDATE schedules SET next_fire = %s WHERE id = %s", (following, schedule_id)
            )
        return count
