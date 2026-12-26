"""Measure single-worker wall time for short successful jobs, including commits."""

import json
import os
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
from threading import Event
from time import perf_counter_ns
from unittest.mock import patch
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg_pool import ConnectionPool
from run_benchmark import DSN, ROOT, metadata

from pglater import scheduler, worker


@scheduler.job("noop")
def noop():
    pass


def measure(pool):
    totals = Counter()
    stop = Event()
    jobs = 500

    class TimedPool:
        phase = "claim"

        @contextmanager
        def connection(self):
            start = perf_counter_ns()
            with pool.connection() as db:
                yield db
            totals[self.phase] += perf_counter_ns() - start
            self.phase = "finish" if self.phase == "claim" else "claim"

    class TimedThread(worker.Thread):
        def start(self):
            start = perf_counter_ns()
            super().start()
            totals["thread_start"] += perf_counter_ns() - start

        def join(self):
            start = perf_counter_ns()
            super().join()
            totals["thread_join"] += perf_counter_ns() - start

    for _ in range(20):
        if not worker.run_once(pool, "default", stop):
            raise RuntimeError("warmup failed")
    instrumented = TimedPool()
    with patch.object(worker, "Thread", TimedThread):
        start = perf_counter_ns()
        for _ in range(jobs):
            if not worker.run_once(instrumented, "default", stop):
                raise RuntimeError("missing job")
        elapsed = perf_counter_ns() - start
    totals["other"] = elapsed - sum(totals.values())
    totals["total"] = elapsed
    return {"jobs": jobs, "mean_ms": {k: v / jobs / 1e6 for k, v in totals.items()}}


def main():
    os.environ["PGPASSWORD"] = os.environ["POSTGRES_PASSWORD"]
    name = "profile_" + uuid4().hex
    schema = sql.Identifier(name)
    with psycopg.connect(DSN, autocommit=True) as db:
        report = {"environment": metadata(db)}
        db.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            db.execute(sql.SQL("SET search_path TO {}").format(schema))
            for migration in sorted((ROOT / "migrations").glob("*.sql")):
                db.execute(migration.read_text())
            db.execute("""
                INSERT INTO jobs (name,run_at)
                SELECT 'noop', now()-interval '1 hour'+i*interval '1 microsecond'
                FROM generate_series(1,520) i
            """)
            db.execute("ANALYZE jobs")
            with ConnectionPool(
                DSN + " options=-csearch_path=" + name, min_size=1, max_size=1
            ) as pool:
                report.update(measure(pool))
            if db.execute(
                "SELECT count(*) FROM jobs WHERE status='done' AND attempts=1"
            ).fetchone() != (520,):
                raise RuntimeError("invalid completion counts")
        finally:
            if db.info.transaction_status:
                db.execute("ROLLBACK")
            db.execute("RESET search_path")
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
    path = Path("/results") / ("profile_" + os.environ["BENCH_COMMIT"][:7] + ".json")
    path.write_text(json.dumps(report, indent=2) + "\n")
    print(path, report["mean_ms"])


if __name__ == "__main__":
    main()
