"""Offline checks for the published data and the synthetic SSE client."""
import csv
import io
import json
from pathlib import Path
import re
import threading
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

import replay
import summarize

ROOT = Path(__file__).resolve().parent / "2026-12-22"


def rows(name):
    with (ROOT / (name + ".csv")).open(encoding="utf8", newline="") as source:
        return list(csv.DictReader(source))


class Data(unittest.TestCase):
    def test_scores(self):
        for name in ("business", "a40-business"):
            for row in rows(name):
                self.assertEqual(sum(int(row[k]) for k in ("finance", "hr", "legal", "code")),
                                 int(row["total"]))
                self.assertLessEqual(int(row["total"]), int(row["possible"]))
                self.assertLessEqual(int(row["passed"]), int(row["items"]))

    def test_burst_accounting(self):
        for total in rows("burst45"):
            groups = [r for r in rows("burst45-groups") if r["slots"] == total["slots"]]
            self.assertEqual({g["group"] for g in groups}, set(replay.GROUPS))
            for key in ("done", "submitted", "rejected429"):
                self.assertEqual(sum(int(r[key]) for r in groups), int(total[key]))
            self.assertEqual(int(total["done"]) + int(total["rejected429"]), 45)
        for r in rows("entry-burst45"):
            self.assertEqual(int(r["done"]) + int(r["rejected429"]) +
                             int(r["other_incomplete"]), int(r["submitted"]))

    def test_retrieval(self):
        keys = set()
        for r in rows("retrieval"):
            key = r["profile"], r["window_k"], r["clients"]
            self.assertNotIn(key, keys)
            keys.add(key)
            self.assertLessEqual(int(r["exact"]), int(r["done"]))
            self.assertLessEqual(int(r["done"]), int(r["clients"]))
            self.assertLessEqual(int(r["fields"]), int(r["possible"]))
            self.assertLessEqual(float(r["first_max_s"]), float(r["end_max_s"]))
            self.assertLessEqual(float(r["first_p50_s"]), float(r["first_max_s"]) + .001)
        self.assertEqual(len(keys), 45)

    def test_priority_bursts(self):
        data = rows("priority45")
        self.assertEqual(len(data), 270)
        for length in ("191", "262"):
            profiles = ("before", "after") if length == "191" else ("before", "three", "four", "after")
            for version in profiles:
                batch = [r for r in data if (r["hr_rows"], r["profile"]) == (length, version)]
                self.assertEqual(len(batch), 45)
                for g, n in zip(replay.GROUPS, replay.MIX[45]):
                    group = [r for r in batch if r["group"] == g]
                    self.assertEqual(len(group), n)
                    self.assertEqual({int(r["index"]) for r in group}, set(range(n)))
                    self.assertTrue(all(0 <= float(r["queue_ms"]) <= float(r["first_s"]) * 1000
                                        <= float(r["end_s"]) * 1000 for r in group))
                hr = [r for r in batch if r["group"] == "hr"]
                self.assertEqual(sum(r["replica"] == "a40" for r in hr),
                                 1 if version == "before" else (4 if length == "262" and version in ("four", "after") else 3))
                self.assertTrue(all((int(r["input_tokens"]) > 26000) == (length == "262")
                                    for r in hr))
                self.assertEqual(summarize.summarize(batch)[:5], (45, 45, 45, 0, 0))
        rows_22k = [r for r in data if r["hr_rows"] == "191" and r["group"] == "hr"]
        for version, expected in (("before", 120.0275), ("after", 45.5145)):
            group = [r for r in rows_22k if r["profile"] == version]
            self.assertAlmostEqual(summarize.summarize(group)[-2], expected)

    def test_live_comparison(self):
        table = rows("public-vs-live")
        self.assertEqual(len(table), 4 * 45 + 3 * 50)
        for clients in (45, 50):
            profiles = ["live", "public", "fixed"]
            if clients == 45:
                profiles.append("params")
            for profile in profiles:
                batch = [r for r in table if r["clients"] == str(clients) and r["profile"] == profile]
                self.assertEqual(len({(r["group"], r["index"]) for r in batch}), clients)
                counts = tuple(sum(r["group"] == g for r in batch) for g in replay.GROUPS)
                self.assertEqual(counts, replay.MIX[clients])
                sent, done, correct, limited, other, *_ = summarize.summarize(batch)
                self.assertEqual(sent, clients)
                self.assertEqual(done + limited + other, sent)
                self.assertEqual(other, 0)
                self.assertEqual(correct, done)
                for r in batch:
                    if r["done"] == "1":
                        self.assertTrue(r["replica"])
                        self.assertEqual(r["contains_all"], "1")
                        self.assertLessEqual(float(r["first_s"]), float(r["end_s"]))
                        self.assertGreaterEqual(float(r["queue_ms"]), 0)
                    else:
                        self.assertEqual(r["status"], "429")
                        self.assertEqual(r["correct"], "0")
                        self.assertFalse(r["first_s"] or r["queue_ms"] or r["replica"])

    def test_summary_excludes_failures_from_latency(self):
        good = dict(status="200", done="1", correct="1", first_s="2", end_s="6")
        rejected = dict(status="429", done="0", correct="0")
        cut = dict(status="200", done="0", correct="0")
        self.assertEqual(summarize.summarize([good, rejected, cut]), (3, 1, 1, 1, 1, 2, 2, 6, 6))
        self.assertEqual(summarize.summarize([cut])[-4:], (None,) * 4)

    def test_data_format(self):
        for f in ROOT.glob("*.csv"):
            table = rows(f.stem)
            self.assertTrue(table)
            for row in table:
                self.assertNotIn(None, row)
                for value in row.values():
                    self.assertRegex(value, r"^[A-Za-z0-9._-]*$")


class Replay(unittest.TestCase):
    def test_hr_size_and_material_control(self):
        old = list(replay.jobs(45, "local", 0, True))
        wide = list(replay.jobs(45, "local", 0, True, hr_rows=262))
        shared = list(replay.jobs(45, "local", 0, True, hr_rows=262, shared_fixture=True))
        self.assertEqual(len(wide), 45)
        for before, after in zip(old, wide):
            if before[0] == "hr":
                self.assertGreater(len(after[3]), len(before[3]))
            else:
                self.assertEqual(before, after)
        hr = [json.loads(r[3])["messages"] for r in shared if r[0] == "hr"]
        self.assertEqual(len({m[0]["content"] for m in hr}), 6)
        self.assertTrue(all(messages[1:] == hr[0][1:] for messages in hr))
        self.assertEqual(len({tuple(r[2]) for r in shared if r[0] == "hr"}), 1)

    def test_fixtures(self):
        for clients in replay.MIX:
            counts = dict.fromkeys(replay.GROUPS, 0)
            for kind, _, codes, raw in replay.jobs(clients, "local", 0, True):
                counts[kind] += 1
                if kind != "quick":
                    prompt = "\n".join(m["content"] for m in json.loads(raw)["messages"])
                    self.assertEqual(re.findall(r"K\d+S\d+", prompt), codes)
                    self.assertTrue(replay.matches(" ".join(codes), codes))
                    self.assertFalse(replay.matches(" ".join(reversed(codes)), codes))
                    self.assertFalse(replay.matches(" ".join(codes) + " D123-1", codes))
            self.assertEqual(tuple(counts.values()), replay.MIX[clients])
            self.assertEqual(sum(counts.values()), clients)

    def test_stream(self):
        from email.message import Message
        job = next(replay.jobs(1, "local", 0, False))
        chunk = b'data: {"choices":[{"delta":{"content":"OK"}}]}\r\n\r\n'
        for body, done in [(chunk, 0), (chunk+b"data: [DONE]\n\n", 1), (b"data: [DONE]\n\n", 0)]:
            response = io.BytesIO(body)
            response.status = 200
            response.headers = Message()
            response.headers["Content-Type"] = "text/event-stream"
            with patch.object(replay, "build_opener") as factory:
                factory.return_value.open.return_value = response
                row = replay.run_one(job, "https://example.invalid/v1/chat/completions",
                                     "", threading.Barrier(1), 2)
            self.assertEqual((row["done"], row["correct"]), (done, done))
        with patch.object(replay, "build_opener") as factory:
            factory.return_value.open.side_effect = HTTPError("", 429, "busy", {}, None)
            row = replay.run_one(job, "https://example.invalid/v1/chat/completions",
                                 "", threading.Barrier(1), 2)
            self.assertEqual((row["status"], row["done"]), (429, 0))
            self.assertEqual(factory.return_value.open.call_count, 1)


if __name__ == "__main__":
    unittest.main()
