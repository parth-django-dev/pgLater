"""Recompute paired percentiles from raw CSV and plot both modes on one axis."""

import csv
import json
import math
import sys
from pathlib import Path
from statistics import mean

METRICS = ("poll_ms", "listen_ms", "commit_ms")


def verify(path):
    report = json.loads(path.read_text())
    with path.with_suffix(".csv").open(newline="") as source:
        rows = list(csv.DictReader(source))
    size = report["samples_per_pair"]
    expected = {(p, s) for p in range(report["pairs"]) for s in range(1, size + 1)}
    if len(rows) != len(expected) or {(int(r["pair"]), int(r["seq"])) for r in rows} != expected:
        raise ValueError("Missing or duplicate arrival")
    if report["done_in_one_attempt"] != 2 * len(rows) or report["measured_jobs"] != 2 * len(rows):
        raise ValueError("Measured job count mismatch")
    summary = report["summary"]
    for key in METRICS:
        values = sorted(float(r[key]) for r in rows)
        if any(not math.isfinite(v) or v <= 0 for v in values):
            raise ValueError(f"Invalid {key} observation")
        stats = {"count": len(values), "mean": mean(values), "max": values[-1]}
        for q in (50, 95, 99):
            stats[f"p{q}"] = values[(q * len(values) - 1) // 100]
        if stats != summary[key]:
            raise ValueError(f"Summary mismatch: {key}")
        print(key, stats)
    wins = sum(float(r["listen_ms"]) < float(r["poll_ms"]) for r in rows)
    print(f"Notifications faster for {wins}/{len(rows)} pairs")
    reduction = 100 * (1 - summary["listen_ms"]["p95"] / summary["poll_ms"]["p95"])
    print(f"p95 reduction {reduction:.2f}%")
    return summary


def plot(summary, path):
    n = summary["poll_ms"]["count"]
    parts = [
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 800 375" role="img">',
        "<title>Idle dispatch latency, milliseconds from commit start</title>",
        '<rect width="800" height="375" rx="14" fill="#102336"/>',
        '<g font-family="system-ui,sans-serif" fill="#f6fafc">',
        '<text x="32" y="45" font-size="24" font-weight="700">Idle worker dispatch latency</text>',
        f'<text x="32" y="77" fill="#bed0df">{n} paired arrivals / commit start to handler entry / lower is better</text>',
        '<rect x="32" y="101" width="14" height="14" fill="#efb45a"/>',
        '<text x="55" y="114">1-second polling</text>',
        '<rect x="260" y="101" width="14" height="14" fill="#54cebf"/>',
        '<text x="283" y="114">LISTEN/NOTIFY + polling fallback</text>',
    ]
    scale = 510 / max(summary[k]["p99"] for k in METRICS[:2])
    for i, q in enumerate(("p50", "p95", "p99")):
        y = 157 + 76 * i
        parts.append(f'<text x="32" y="{y + 17}" font-weight="700">{q}</text>')
        for j, key in enumerate(METRICS[:2]):
            v = summary[key][q]
            color = ("#efb45a", "#54cebf")[j]
            top = y + j * 24 - 10
            parts.append(
                f'<rect x="100" y="{top}" width="{v * scale}" height="16" fill="{color}"/>'
            )
            parts.append(f'<text x="{112 + v * scale}" y="{top + 13}">{v:.2f} ms</text>')
    parts.append("</g></svg>")
    path.with_suffix(".svg").write_text("\n".join(parts) + "\n")


if __name__ == "__main__":
    file = Path(sys.argv[1])
    plot(verify(file), file)
