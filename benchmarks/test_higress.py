"""Offline checks for the anonymized tool replay comparison bundles."""

from collections import Counter
import csv
import math
from pathlib import Path
from statistics import median
import unittest

ROOT = Path(__file__).resolve().parent


def read(folder, name):
    with (folder / (name + ".csv")).open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


class ReplayData(unittest.TestCase):
    def check_folder(self, folder):
        summary = read(folder, "summary")
        rows = read(folder, "client-turns")
        cache = read(folder, "token-cache")
        resources = read(folder, "resources")
        self.assertEqual(len(summary) * 250, len(rows))
        self.assertEqual(len({r["plan"] for r in summary}), len(summary))
        for record in summary:

            def pick(items):
                return [r for r in items if r["plan"] == record["plan"]]

            group = pick(rows)
            self.assertEqual(
                {(int(r["id"]), int(r["turn"])) for r in group},
                {(i, j) for i in range(50) for j in range(1, 6)},
            )
            rejected = sum(int(r["rejected"]) for r in group)
            other = sum(int(r["error"]) for r in group)
            correct = [r for r in group if int(r["passed"])]
            self.assertEqual(rejected, int(record["rejections"]))
            self.assertEqual(other, int(record["other"]))
            self.assertEqual(len(correct), int(record["correct"]))
            self.assertEqual(
                sum(float(r["end_s"]) <= 60 for r in correct),
                int(record["correct_in_60s"]),
            )
            self.assertEqual(
                sum(v == 5 for v in Counter(r["id"] for r in correct).values()),
                int(record["all_5_turns_correct"]),
            )
            self.assertAlmostEqual(
                100 * len(correct) / (len(group) - rejected - other),
                float(record["quality_pct"]),
                places=3,
            )
            self.assertEqual(
                len(group) + sum(bool(r["result_status"]) for r in group),
                int(record["http_requests"]),
            )
            for field, metric in [
                ("first_s", "ttft"),
                ("end_s", "e2e"),
                ("wait_s", "queue"),
            ]:
                vals = sorted(float(r[field]) for r in group if r[field])
                self.assertEqual(round(median(vals), 2), float(record[metric + "_p50"]))
                self.assertEqual(
                    round(vals[math.ceil(0.95 * len(vals)) - 1], 2),
                    float(record[metric + "_p95"]),
                )
            verified = [r for r in pick(cache) if r["hits"]]
            self.assertEqual(
                sum(int(r["prompt"]) for r in verified), int(record["verified_tokens"])
            )
            self.assertEqual(
                sum(int(r["hits"]) for r in verified), int(record["hit_tokens"])
            )
            self.assertAlmostEqual(
                100 * int(record["hit_tokens"]) / int(record["verified_tokens"]),
                float(record["token_hit_pct"]),
                places=3,
            )
            self.assertEqual(len(pick(resources)), 5)
            self.assertAlmostEqual(
                sum(float(r["cpu_seconds"]) for r in pick(resources)),
                float(record["cpu_seconds"]),
                places=2,
            )

    def test_reservations(self):
        self.check_folder(ROOT / "2026-12-26")

    def test_higress(self):
        folder = ROOT / "2026-12-25" / "higress"
        self.check_folder(folder)
        legs = read(folder, "leg-timing")
        self.assertEqual(len(legs), 1432)
        for stage in read(folder, "stages"):
            part = [r for r in legs if r["plan"] == stage["plan"]]
            self.assertEqual(len(part), int(stage["client_calls"]))
            self.assertEqual(
                sum(r["http"] == "429" for r in part),
                sum(int(stage[k]) for k in ("before", "after", "no_target")),
            )
            self.assertEqual(int(stage["ok"]), sum(r["http"] == "200" for r in part))
