"""Alternate two archived worker revisions with identical preloaded queues."""

import json
import os
import subprocess
import sys
from pathlib import Path
from statistics import median
from zipfile import ZipFile

RESULTS = Path("/results")
VARIANTS = ("baseline", "candidate")


def single():
    import psycopg
    from run_benchmark import DSN, metadata, trial

    import pglater

    if not pglater.__file__.startswith(os.environ["PYTHONPATH"] + "/"):
        raise RuntimeError("Worker was not loaded from its archive")
    with psycopg.connect(DSN, autocommit=True) as db:
        result = trial(db, int(sys.argv[1]), 1000, "noop")
        result["environment"] = metadata(db)
        print(json.dumps(result))


def main():
    os.environ["PGPASSWORD"] = os.environ["POSTGRES_PASSWORD"]
    report = {"harness": os.environ["BENCH_COMMIT"], "trials": []}
    path = RESULTS / "comparison.json"
    for repeat in range(4):
        for n in (1, 8) if repeat % 2 == 0 else (8, 1):
            for variant in VARIANTS[:: 1 if repeat % 2 == 0 else -1]:
                archive = RESULTS / (variant + ".zip")
                with ZipFile(archive) as source:
                    revision = source.comment.decode()
                env = dict(os.environ, PYTHONPATH=f"{archive}/src", BENCH_COMMIT=revision)
                row = json.loads(
                    subprocess.check_output(
                        [sys.executable, __file__, str(n)], env=env, text=True, timeout=180
                    )
                )
                row.update(variant=variant, repeat=repeat + 1)
                report["trials"].append(row)
                print(
                    repeat + 1,
                    n,
                    variant,
                    revision[:7],
                    round(row["jobs_per_second"], 2),
                    flush=True,
                )
                path.write_text(json.dumps(report, indent=2) + "\n")
    report["summary"] = {}
    for n in (1, 8):
        rates = {
            v: median(
                t["jobs_per_second"]
                for t in report["trials"]
                if t["workers"] == n and t["variant"] == v
            )
            for v in VARIANTS
        }
        rates["change_percent"] = 100 * (rates["candidate"] / rates["baseline"] - 1)
        report["summary"][n] = rates
    print(report["summary"])
    path.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        single()
    else:
        main()
