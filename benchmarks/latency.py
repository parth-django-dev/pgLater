"""Paired idle dispatch measurements for the local Linux Compose setup."""

import argparse
import csv
import json
import multiprocessing as mp
import os
import random
import time
from concurrent.futures import ThreadPoolExecutor
from math import ceil
from pathlib import Path
from statistics import mean
from uuid import uuid4

import psycopg
from psycopg import sql
from run_benchmark import DSN, ROOT, metadata, stop

from pglater import enqueue, scheduler
from pglater.worker import serve

MODES = ("poll", "listen")
SEED = 13001


def worker(name, queue, listen, events):
    @scheduler.job("probe")
    def probe(seq):
        started = time.monotonic_ns()
        events.put((seq, queue, started))

    serve(DSN + " options=-csearch_path=" + name, "pglater", queue, 30, listen=listen)


def measure(name, pair, samples, events):
    rng = random.Random(SEED + pair)
    queues = {mode: f"{name}_{pair}_{mode}" for mode in MODES}
    rows = []
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(name)))
        for seq in range(samples + 1):
            # Sample zero warms both handlers and their database connections.
            pause = rng.uniform(0.05, 1.05) if seq else 0
            time.sleep(pause)
            order = list(MODES)
            rng.shuffle(order)
            with db.transaction():
                ids = [enqueue(db, "probe", {"seq": seq}, queue=queues[m]) for m in order]
                begin = time.monotonic_ns()
            ack = time.monotonic_ns()
            starts = {}
            for _ in MODES:
                number, queue, ts = events.get(timeout=20)
                if number != seq or queue in starts or ts < begin:
                    raise RuntimeError("Unexpected or repeated dispatch")
                starts[queue] = ts
            deadline = time.monotonic() + 10
            while (
                db.execute(
                    "SELECT count(*) FROM jobs WHERE id=ANY(%s) AND status='done' AND attempts=1",
                    (ids,),
                ).fetchone()[0]
                != 2
            ):
                if time.monotonic() >= deadline:
                    raise TimeoutError("Incomplete or retried jobs")
                time.sleep(0.005)
            if seq:
                row = {
                    "pair": pair,
                    "seq": seq,
                    "pause_ms": round(pause * 1000, 3),
                    "first_insert": order[0],
                    "commit_ms": (ack - begin) / 1e6,
                }
                for mode in MODES:
                    row[mode + "_ms"] = (starts[queues[mode]] - begin) / 1e6
                rows.append(row)
    return rows


def stats(values):
    ordered = sorted(values)
    return {
        "count": len(values),
        "mean": mean(values),
        **{f"p{q}": ordered[ceil(q * len(values) / 100) - 1] for q in (50, 95, 99)},
        "max": max(values),
    }


def run(db, pairs, samples):
    name = "dispatch_" + uuid4().hex
    schema = sql.Identifier(name)
    ctx = mp.get_context("spawn")
    channels = [ctx.Queue() for _ in range(pairs)]
    workers = []
    db.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
    try:
        db.execute(sql.SQL("SET search_path TO {}").format(schema))
        for migration in sorted((ROOT / "migrations").glob("*.sql")):
            db.execute(migration.read_text())
        for pair, events in enumerate(channels):
            for mode in MODES:
                queue = f"{name}_{pair}_{mode}"
                p = ctx.Process(target=worker, args=(name, queue, mode == "listen", events))
                p.start()
                workers.append(p)
        with ThreadPoolExecutor(max_workers=pairs) as pool:
            futures = [pool.submit(measure, name, i, samples, c) for i, c in enumerate(channels)]
            rows = [row for f in futures for row in f.result()]
        stop(workers)
        expected = 2 * pairs * (samples + 1)
        total, valid = db.execute("""
            SELECT count(*), count(*) FILTER (WHERE status='done' AND attempts=1)
            FROM jobs
        """).fetchone()
        if total != expected or valid != expected or any(w.exitcode for w in workers):
            raise RuntimeError("Job audit or worker exit check failed")
        return rows
    finally:
        stop(workers)
        for channel in channels:
            channel.close()
        if db.info.transaction_status:
            db.execute("ROLLBACK")
        db.execute("RESET search_path")
        db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--pilot", action="store_true")
    args = parser.parse_args()
    os.environ["PGPASSWORD"] = os.environ["POSTGRES_PASSWORD"]
    pairs, samples = (2, 8) if args.pilot else (4, 125)
    path = Path("/results") / ("latency_pilot.json" if args.pilot else "latency.json")
    with psycopg.connect(DSN, autocommit=True) as db:
        env = metadata(db)
        rows = run(db, pairs, samples)
    summary = {k: stats([r[k] for r in rows]) for k in ("poll_ms", "listen_ms", "commit_ms")}
    report = {
        "environment": env,
        "pairs": pairs,
        "samples_per_pair": samples,
        "seed": SEED,
        "warmup_jobs": 2 * pairs,
        "measured_jobs": len(rows) * 2,
        "done_in_one_attempt": len(rows) * 2,
        "summary": summary,
    }
    path.write_text(json.dumps(report, indent=2) + "\n")
    with path.with_suffix(".csv").open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
