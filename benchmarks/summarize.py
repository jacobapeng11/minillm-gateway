"""Recompute burst latency and completeness from published or locally replayed rows."""

import argparse
import csv
import math
from pathlib import Path
from statistics import median

DEFAULT = Path(__file__).parent / "2026-12-22" / "priority45.csv"


def duration(rows, field):
    times = sorted(float(r[field]) for r in rows)
    if not times:
        return None, None
    if not all(math.isfinite(t) and t >= 0 for t in times):
        raise ValueError(f"invalid timing for {field}")
    return median(times), times[math.ceil(.95 * len(times)) - 1]


def summarize(rows):
    completed = [r for r in rows if r["status"] == "200" and r["done"] == "1"]
    limited = sum(r["status"] == "429" for r in rows)
    return (len(rows), len(completed), sum(r["correct"] == "1" for r in completed),
            limited, len(rows) - len(completed) - limited,
            *duration(completed, "first_s"), *duration(completed, "end_s"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", nargs="?", type=Path, default=DEFAULT)
    args = parser.parse_args()
    batches = {}
    with args.csv.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        by_size = "clients" in (reader.fieldnames or [])
        for r in reader:
            key = r.get("hr_rows", "-"), r.get("profile", "replay")
            if by_size:
                key = (r["clients"], *key)
            batches.setdefault(key, []).append(r)
    prefix = "clients " if by_size else ""
    print(prefix + "hr_rows profile group sent done correct 429 other first_p50 first_p95 end_p50 end_p95")
    for key, rows in batches.items():
        for group in ("quick", "hr", "finance", "legal", "all"):
            subset = [r for r in rows if group == "all" or r["group"] == group]
            if subset:
                *counts, a, b, c, d = summarize(subset)
                times = ["-" if t is None else f"{t:.3f}" for t in (a, b, c, d)]
                print(*key, group, *counts, *times)


if __name__ == "__main__":
    main()
