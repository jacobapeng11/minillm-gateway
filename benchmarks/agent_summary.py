"""Summarize the per-turn and prefix-cache CSVs. Standard library only."""
from collections import Counter
import csv
import json
import math
from pathlib import Path
import statistics
import sys


def read(path):
    with path.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def times(rows, field):
    vals = sorted(float(r[field]) for r in rows if r[field])
    if not vals:
        return None
    return [round(statistics.median(vals), 2), round(vals[math.ceil(.95 * len(vals)) - 1], 2)]


def summarize(rows, cache):
    answered = [r for r in rows if r["answer_http"] == "200" and r["error"] == "0" and r["first_s"]]
    scored = [r for r in rows if r["rejected"] == r["error"] == "0"]
    ok = [r for r in scored if r["correct"] == "1"]
    tools = [r for r in rows if r["tool_http"] == "200"]
    handoff = [r for r in tools if r["answer_http"] == "200" and r["tool_node"] and r["answer_node"]]
    previous = {(int(r["client"]), int(r["turn"]) + 1): r["answer_node"] for r in handoff}
    pairs = [(previous.get((int(r["client"]), int(r["turn"]))), r["tool_node"]) for r in tools]
    consecutive = [(a, b) for a, b in pairs if a and b]
    hits = sum(int(r["hits"]) for r in cache if r["hits"])
    prompt = sum(int(r["prompt"]) for r in cache if r["hits"])
    calls = len(rows) + sum(bool(r["answer_http"]) for r in rows)
    correct = Counter(r["client"] for r in ok)
    return dict(turns=len(rows), calls=calls, rejected=sum(int(r["rejected"]) for r in rows),
                errors=sum(int(r["error"]) for r in rows), correct=len(ok), scored=len(scored),
                accuracy_pct=round(100 * len(ok) / len(scored), 3) if scored else None,
                first_s=times(answered, "first_s"), end_s=times(answered, "end_s"),
                visible=len(answered), tool_s=times(tools, "tool_signal_s"),
                first_correct_s=times(ok, "first_s"), end_correct_s=times(ok, "end_s"),
                tool_ok=[sum(int(r["tool_ok"]) for r in tools), len(tools)],
                five_correct=sum(v == 5 for v in correct.values()),
                handoff=[sum(r["tool_node"] == r["answer_node"] for r in handoff), len(handoff)],
                successive=[sum(a == b for a, b in consecutive), len(consecutive)],
                hits=hits, prompt=prompt, cache_pct=round(100 * hits / prompt, 3) if prompt else None,
                excluded=sum(int(r["calls"]) for r in cache if not r["hits"]),
                external=any(int(r["external"]) for r in cache))


def report(path):
    rows = read(path / "agent50.csv")
    cache = read(path / "cache.csv")
    for profile in dict.fromkeys(r["profile"] for r in rows):
        sample = [r for r in rows if r["profile"] == profile]
        data = [r for r in cache if r["profile"] == profile]
        print(profile, json.dumps(summarize(sample, data)))


if __name__ == "__main__":
    report(Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parent / "2026-12-25")
