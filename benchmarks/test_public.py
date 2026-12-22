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

    def test_data_format(self):
        for f in ROOT.glob("*.csv"):
            table = rows(f.stem)
            self.assertTrue(table)
            for row in table:
                self.assertNotIn(None, row)
                for value in row.values():
                    self.assertRegex(value, r"^[A-Za-z0-9._-]*$")


class Replay(unittest.TestCase):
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
