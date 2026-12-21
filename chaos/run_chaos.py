"""Run inside Linux Docker with the local Compose test database."""

import json
import os
import random
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

import psycopg

from pglater import enqueue, scheduler

DSN = "host=db dbname=pglater_test user=postgres connect_timeout=5"
COUNT = 1000
LEASE = 5
output = Path("/results/summary.json")
connection = None


@scheduler.job("chaos")
def work(job_id):
    global connection
    if connection is None:
        connection = psycopg.connect(DSN, autocommit=True)
    started = connection.execute("SELECT clock_timestamp()").fetchone()[0]
    time.sleep(random.uniform(0.05, 0.3))
    connection.execute(
        "INSERT INTO executions VALUES (%s, %s, %s)",
        (job_id, os.getpid(), started),
    )


def spawn(schema):
    name = "chaos-" + uuid4().hex
    worker = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "pglater.worker",
            "worker",
            "--module",
            "run_chaos",
            "--lease-seconds",
            str(LEASE),
        ],
        env={
            **os.environ,
            "DATABASE_URL": DSN,
            "PGOPTIONS": "-c search_path=" + schema,
            "PGAPPNAME": name,
        },
    )
    worker.worker_name = name
    return worker


def prepare(db):
    db.execute(Path("/app/migrations/001_jobs.sql").read_text())
    db.execute("""
        CREATE TABLE executions(job_id bigint REFERENCES jobs, worker int, started_at timestamptz);
        CREATE TABLE claims(job_id bigint, attempt int, worker text, claimed_at timestamptz,
                            PRIMARY KEY(job_id, attempt));
        CREATE FUNCTION record_claim() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO claims VALUES (NEW.id, NEW.attempts,
                current_setting('application_name'), clock_timestamp());
            RETURN NEW;
        END $$;
        CREATE TRIGGER audit AFTER UPDATE OF attempts ON jobs
            FOR EACH ROW EXECUTE FUNCTION record_claim();
    """)
    with db.transaction():
        for n in range(1, COUNT + 1):
            if enqueue(db, "chaos", {"job_id": n}) != n:
                raise RuntimeError("Expected a fresh isolated schema")


def summarize(db, kills, elapsed):
    done, dead, stuck, missing, executions = db.execute("""
        SELECT count(*) FILTER (WHERE status='done'),
               count(*) FILTER (WHERE status='dead'),
               count(*) FILTER (WHERE status NOT IN ('dead','done')),
               count(*) FILTER (WHERE status='done' AND NOT EXISTS
                   (SELECT FROM executions WHERE job_id=jobs.id)),
               (SELECT count(*) FROM executions)
        FROM jobs
    """).fetchone()
    for event in kills:
        if event["job"] is not None:
            claim = db.execute(
                """
                SELECT extract(epoch FROM claimed_at - %s::timestamptz)::float8
                FROM claims WHERE job_id=%s AND attempt=%s
            """,
                (event["at"], event["job"], event["attempt"] + 1),
            ).fetchone()
            event["recovery_seconds"] = claim[0] if claim else None
    samples = [e["recovery_seconds"] for e in kills if e.get("recovery_seconds") is not None]
    lost = COUNT - done - dead - stuck
    return {
        "jobs": COUNT,
        "workers": 3,
        "lease_seconds": LEASE,
        "elapsed_seconds": round(elapsed, 3),
        "done": done,
        "dead": dead,
        "lost": lost,
        "stuck": stuck,
        "done_without_execution": missing,
        "executions": executions,
        "duplicates": executions - done,
        "duplicate_rate": (executions - done) / done if done else None,
        "kills": len(kills),
        "recovered": len(samples),
        "events": kills,
        "passed": bool(samples)
        and len(samples) == sum(e["job"] is not None for e in kills)
        and not (lost or stuck or missing or dead),
    }


def run(db, schema, workers):
    kills = []
    start = time.monotonic()
    for _ in range(3):
        workers.append(spawn(schema))
    next_kill = start + 2
    while time.monotonic() - start < 300:
        if any(w.poll() is not None for w in workers):
            raise RuntimeError("Unexpected worker exit")
        queued, running = db.execute("""
            SELECT count(*) FILTER (WHERE status='queued'),
                   count(*) FILTER (WHERE status='running') FROM jobs
        """).fetchone()
        if not queued and not running:
            break
        if queued and time.monotonic() >= next_kill:
            index = random.randrange(3)
            victim = workers[index]
            victim.kill()
            at = db.execute("SELECT clock_timestamp()").fetchone()[0]
            if victim.wait(timeout=5) != -9:
                raise RuntimeError("SIGKILL failed")
            row = db.execute(
                """
                SELECT j.id, j.attempts FROM jobs j JOIN claims c
                ON c.job_id=j.id AND c.attempt=j.attempts
                WHERE j.status='running' AND c.worker=%s
            """,
                (victim.worker_name,),
            ).fetchone()
            kills.append(
                {
                    "at": at.isoformat(),
                    "pid": victim.pid,
                    "job": row[0] if row else None,
                    "attempt": row[1] if row else None,
                }
            )
            workers[index] = spawn(schema)
            next_kill = time.monotonic() + random.uniform(1.5, 2.5)
        time.sleep(0.1)
    return summarize(db, kills, time.monotonic() - start)


def main():
    os.environ["PGPASSWORD"] = os.environ["POSTGRES_PASSWORD"]
    schema = "chaos_" + uuid4().hex
    workers = []
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute("CREATE SCHEMA " + schema)
        try:
            db.execute("SET search_path TO " + schema)
            prepare(db)
            result = run(db, schema, workers)
            output.write_text(json.dumps(result, indent=2) + "\n")
            print(json.dumps({k: v for k, v in result.items() if k != "events"}))
            if not result["passed"]:
                raise SystemExit(1)
        finally:
            for w in workers:
                if w.poll() is None:
                    w.terminate()
            for w in workers:
                try:
                    w.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    w.kill()
                    w.wait()
            if db.info.transaction_status:
                db.execute("ROLLBACK")
            db.execute("DROP SCHEMA " + schema + " CASCADE")


if __name__ == "__main__":
    main()
