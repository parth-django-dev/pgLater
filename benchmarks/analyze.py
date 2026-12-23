"""Validate a complete run and export comparison tables without dependencies."""

import csv
import json
import sys
from pathlib import Path
from statistics import median

COUNTS = (1, 2, 4, 8)


def chart(rows, path, workload):
    """Plot the measured median with the range of the three trials."""
    subtitle = (
        "1,000 jobs per run with a simulated 50 ms wait"
        if workload == "io"
        else "10,000 no-op jobs per run"
    )
    maximum = max(row[f"run_{i}"] for row in rows for i in (1, 2, 3))
    scale = 465 / maximum
    parts = [
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 800 340" role="img">',
        "<title>Throughput by worker count</title>",
        '<rect width="800" height="340" rx="14" fill="#102336"/>',
        '<g font-family="system-ui,sans-serif" fill="#f6fafc">',
        '<text x="32" y="45" font-weight="700" font-size="24">Completed jobs per second</text>',
        f'<text x="32" y="75" fill="#bed0df">Median of three runs  /  {subtitle}</text>',
    ]
    for i, row in enumerate(rows):
        y = 114 + i * 49
        n = row["workers"]
        median_rate = row["median_jobs_per_second"]
        rates = [row[f"run_{j}"] for j in (1, 2, 3)]
        lo, hi = (150 + scale * r for r in (min(rates), max(rates)))
        parts.extend(
            [
                f'<text x="32" y="{y + 5}">{n} worker{"s" if n > 1 else ""}</text>',
                f'<rect x="150" y="{y - 12}" width="{scale * median_rate}" height="24" fill="#54cebf"/>',
                f'<path d="M{lo} {y} H{hi} M{lo} {y - 6} v12 M{hi} {y - 6} v12" stroke="#fff" stroke-width="2"/>',
                f'<text x="765" y="{y + 6}" text-anchor="end" font-weight="700">{median_rate:,.2f}</text>',
            ]
        )
    parts.append(
        '<text x="32" y="312" fill="#bed0df">White lines show the observed minimum and maximum.</text></g></svg>'
    )
    path.with_suffix(".svg").write_text("\n".join(parts) + "\n")


def analyze(path: Path) -> None:
    data = json.loads(path.read_text())
    workload = data.get("workload", "noop")
    if workload not in ("noop", "io"):
        raise ValueError("Unknown workload")
    jobs = 1000 if workload == "io" else 10000
    delay_ms = data.get("delay_ms", 0)
    if delay_ms != (50 if workload == "io" else 0):
        raise ValueError("Unexpected handler delay")
    trials = data["trials"]
    if len(trials) != 12:
        raise ValueError("Expected 12 full trials")
    rows = []
    baseline = None
    for n in COUNTS:
        group = [row for row in trials if row["workers"] == n]
        if len(group) != 3:
            raise ValueError(f"Expected three trials with {n} workers")
        rates = []
        for row in group:
            executions = row["executions_by_worker"]
            if not (
                len(executions) == n
                and min(executions) > 0
                and row["jobs"] == row["done"] == row["single_attempt"] == sum(executions) == jobs
                and row["seconds"] > 0
                and row["seconds"] >= max(executions) * delay_ms / 1000
            ):
                raise ValueError(f"Invalid throughput trial: {row}")
            rates.append(row["jobs"] / row["seconds"])
        rate = median(rates)
        baseline = baseline or rate
        speedup = rate / baseline
        row = {
            "workers": n,
            "run_1": round(rates[0], 2),
            "run_2": round(rates[1], 2),
            "run_3": round(rates[2], 2),
            "median_jobs_per_second": round(rate, 2),
            "speedup": round(speedup, 3),
            "efficiency_percent": round(100 * speedup / n, 2),
        }
        if delay_ms:
            ceiling = n * 1000 / delay_ms
            row["ideal_jobs_per_second"] = ceiling
            row["percent_of_ideal"] = round(100 * rate / ceiling, 2)
            row["effective_ms_per_job_per_worker"] = round(1000 * n / rate, 2)
        for key, scale in (
            ("worker_container_avg_cores", 1),
            ("worker_container_end_bytes", 2**20),
        ):
            values = [r[key] for r in group if r[key] is not None]
            row[key.replace("bytes", "MiB")] = round(median(values) / scale, 2) if values else None
        rows.append(row)
        print(row)

    chart(rows, path, workload)
    with path.with_suffix(".csv").open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    analyze(Path(sys.argv[1]))
