"""PostgreSQL jobs for short, transactional Python handlers."""

import logging
import time

import psycopg2
from psycopg2.extras import Json

log = logging.getLogger(__name__)


def install(conn):
    """Create the queue in the caller's transaction."""
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS pglater_jobs (
                id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                name text NOT NULL,
                payload jsonb NOT NULL,
                run_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                attempts integer NOT NULL DEFAULT 0,
                max_attempts integer NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
                status text NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'done', 'failed')),
                last_error text,
                finished_at timestamptz
            );
            CREATE INDEX IF NOT EXISTS pglater_due
                ON pglater_jobs (run_at, id) WHERE status = 'pending';
        """)


def enqueue(conn, name, payload, *, run_at=None, max_attempts=5):
    """Return a job ID without committing the caller's connection."""
    if run_at is not None and run_at.utcoffset() is None:
        raise ValueError("run_at must include a time zone")
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO pglater_jobs (name, payload, run_at, max_attempts)
            VALUES (%s, %s, COALESCE(%s, clock_timestamp()), %s)
            RETURNING id
        """, (name, Json(payload), run_at, max_attempts))
        return cur.fetchone()[0]


def run_once(conn, handlers):
    """Process at most one job using a dedicated, idle worker connection."""
    if conn.autocommit or conn.get_transaction_status() != psycopg2.extensions.TRANSACTION_STATUS_IDLE:
        raise ValueError("worker requires an idle connection with autocommit off")
    if not handlers:
        raise ValueError("register at least one handler")
    with conn, conn.cursor() as cur:
        cur.execute("""
            SELECT id, name, payload, attempts + 1
            FROM pglater_jobs
            WHERE status = 'pending' AND run_at <= statement_timestamp()
              AND name = ANY(%s)
            ORDER BY run_at, id
            LIMIT 1 FOR UPDATE SKIP LOCKED
        """, (list(handlers),))
        row = cur.fetchone()
        if row is None:
            return False
        job_id, name, payload, attempt = row
        cur.execute("SAVEPOINT pglater_handler")
        try:
            with conn.cursor() as work:
                handlers[name](work, job_id, payload)
            cur.execute("RELEASE SAVEPOINT pglater_handler")
        except Exception as exc:
            cur.execute("ROLLBACK TO SAVEPOINT pglater_handler")
            log.exception("Job %s (%s) failed on attempt %s", job_id, name, attempt)
            delay = min(3600, 2 ** min(attempt - 1, 12))
            cur.execute("""
                UPDATE pglater_jobs SET attempts = attempts + 1, last_error = %s,
                    status = CASE WHEN attempts + 1 >= max_attempts
                                  THEN 'failed' ELSE 'pending' END,
                    finished_at = CASE WHEN attempts + 1 >= max_attempts
                                       THEN clock_timestamp() END,
                    run_at = CASE WHEN attempts + 1 >= max_attempts THEN run_at
                                  ELSE clock_timestamp() + %s * interval '1 second' END
                WHERE id = %s
            """, (str(exc).replace(chr(0), "")[:2000], delay, job_id))
        else:
            cur.execute("""
                UPDATE pglater_jobs SET status = 'done', attempts = attempts + 1,
                    finished_at = clock_timestamp(), last_error = NULL WHERE id = %s
            """, (job_id,))
    return True


def serve(dsn, handlers, *, poll_seconds=1):
    """Poll until interrupted, reconnecting after database outages."""
    while True:
        try:
            conn = psycopg2.connect(dsn)
            try:
                while True:
                    if not run_once(conn, handlers):
                        time.sleep(poll_seconds)
            finally:
                conn.close()
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            log.exception("Database unavailable, retrying in five seconds")
            time.sleep(5)