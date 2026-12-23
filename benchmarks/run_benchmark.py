"""Throughput of a preloaded queue on the local Docker Compose test database."""

import argparse
import json
import multiprocessing as mp
import os
import platform
import statistics
import time
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg import sql

from pglater import scheduler
from pglater.worker import serve

DSN = "host=db dbname=pglater_test user=postgres connect_timeout=5"
ROOT = Path(__file__).resolve().parents[1]


def worker(schema, ready, start, counters, index, workload):
    @scheduler.job("warm")
    def warm():
        ready.put(index)
        if not start.wait(90):
            raise TimeoutError("Worker release timed out")

    @scheduler.job(workload)
    def measured():
        if workload == "io":
            time.sleep(0.050)
        # Each process owns one slot. No database writes in the handler.
        counters[index] += 1

    serve(DSN + " options=-csearch_path=" + schema, "pglater", "default", 30)


def stop(workers):
    for child in workers:
        if child.is_alive():
            child.terminate()
    for child in workers:
        child.join(8)
        if child.is_alive():
            child.kill()
            child.join()


def usage():
    """Worker container only, excluding the separate PostgreSQL container."""
    root = Path("/sys/fs/cgroup")
    if not (root / "memory.current").exists():
        return None
    stats = dict(line.split() for line in (root / "cpu.stat").read_text().splitlines())
    return int(stats["usage_usec"]) / 1e6, int((root / "memory.current").read_text())


def trial(db, n, jobs, workload):
    name = "bench_" + uuid4().hex
    schema = sql.Identifier(name)
    workers = []
    ctx = mp.get_context("spawn")
    ready, start = ctx.Queue(), ctx.Event()
    counters = ctx.RawArray("q", n)
    db.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
    try:
        db.execute(sql.SQL("SET search_path TO {}").format(schema))
        for migration in sorted((ROOT / "migrations").glob("*.sql")):
            db.execute(migration.read_text())
        # Distinct overdue deadlines model individually submitted jobs.
        db.execute(
            """
            INSERT INTO jobs (name, run_at)
            SELECT CASE WHEN i <= %s THEN 'warm' ELSE %s::text END,
                   now() - interval '1 hour' + i * interval '1 microsecond'
            FROM generate_series(1, %s) AS i ORDER BY i
        """,
            (n, workload, jobs + n),
        )
        db.execute("ANALYZE jobs")
        for i in range(n):
            p = ctx.Process(target=worker, args=(name, ready, start, counters, i, workload))
            p.start()
            workers.append(p)
        if {ready.get(timeout=60) for _ in workers} != set(range(n)):
            raise RuntimeError("Warm-up barrier failed")
        initial = usage()
        before = time.perf_counter()
        start.set()
        while True:
            if any(not p.is_alive() for p in workers):
                raise RuntimeError("Worker exited during measurement")
            if time.perf_counter() - before > 900:
                raise TimeoutError("Trial exceeded 15 minutes")
            if (
                sum(counters) >= jobs
                and not db.execute("""
                    SELECT EXISTS (SELECT FROM jobs WHERE status IN ('queued','running'))
                """).fetchone()[0]
            ):
                break
            time.sleep(0.01)
        elapsed = time.perf_counter() - before
        final = usage()
        stop(workers)
        total, done, once = db.execute(
            """
            SELECT count(*), count(*) FILTER (WHERE status='done'),
                count(*) FILTER (WHERE attempts=1)
            FROM jobs WHERE name=%s
        """,
            (workload,),
        ).fetchone()
        if (total, done, once, sum(counters)) != (jobs,) * 4 or any(p.exitcode for p in workers):
            raise RuntimeError(f"Invalid run: {total=} {done=} {once=} executions={sum(counters)}")
        return {
            "workers": n,
            "jobs": jobs,
            "seconds": elapsed,
            "worker_container_avg_cores": (final[0] - initial[0]) / elapsed
            if initial and final
            else None,
            "worker_container_end_bytes": final[1] if final else None,
            "jobs_per_second": jobs / elapsed,
            "executions_by_worker": list(counters),
            "done": done,
            "single_attempt": once,
        }
    finally:
        start.set()
        stop(workers)
        ready.close()
        if db.info.transaction_status:
            db.execute("ROLLBACK")
        db.execute("RESET search_path")
        db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


def metadata(db):
    settings = dict(
        db.execute("""
        SELECT name, setting FROM pg_settings WHERE name IN
        ('synchronous_commit','fsync','full_page_writes','server_version','shared_buffers')
    """).fetchall()
    )
    if any(settings[k] != "on" for k in ("fsync", "full_page_writes", "synchronous_commit")):
        raise RuntimeError("Use default durability settings")
    return {
        "commit": os.environ["BENCH_COMMIT"],
        "python": platform.python_version(),
        "psycopg": psycopg.__version__,
        "postgres": settings,
        "cpu": next(
            (
                s.split(":", 1)[1].strip()
                for s in Path("/proc/cpuinfo").read_text().splitlines()
                if s.startswith("model name")
            ),
            platform.machine(),
        ),
        "logical_cpus": len(os.sched_getaffinity(0)),
        "vm_memory": Path("/proc/meminfo").read_text().splitlines()[0],
        "cgroup": {
            p.name: p.read_text().strip()
            for p in (Path("/sys/fs/cgroup/cpu.max"), Path("/sys/fs/cgroup/memory.max"))
            if p.exists()
        },
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--pilot", action="store_true")
    parser.add_argument("--workload", choices=("noop", "io"), default="noop")
    args = parser.parse_args()
    os.environ["PGPASSWORD"] = os.environ["POSTGRES_PASSWORD"]
    jobs = 1000 if args.pilot else 10000
    if args.workload == "io":
        jobs = 100 if args.pilot else 1000
    orders = [[1, 2, 4, 8]] if args.pilot else [[1, 2, 4, 8], [8, 4, 2, 1], [2, 8, 1, 4]]
    path = Path("/results") / ("pilot.json" if args.pilot else "throughput.json")
    if args.workload == "io":
        path = path.with_name("io_pilot.json" if args.pilot else "io.json")
    with psycopg.connect(DSN, autocommit=True) as db:
        report = {
            "workload": args.workload,
            "delay_ms": 50 if args.workload == "io" else 0,
            "environment": metadata(db),
            "trials": [],
        }
        for order in orders:
            for n in order:
                row = trial(db, n, jobs, args.workload)
                report["trials"].append(row)
                print(
                    f"{n} workers: {row['jobs_per_second']:.2f} jobs/s, {row['seconds']:.2f}s",
                    flush=True,
                )
                path.write_text(json.dumps(report, indent=2) + "\n")
        rates = {
            n: statistics.median(
                t["jobs_per_second"] for t in report["trials"] if t["workers"] == n
            )
            for n in (1, 2, 4, 8)
        }
        report["summary"] = [
            {
                "workers": n,
                "median_jobs_per_second": rate,
                "speedup": rate / rates[1],
                "efficiency": rate / rates[1] / n,
            }
            for n, rate in rates.items()
        ]
        path.write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report["summary"]))


if __name__ == "__main__":
    main()
