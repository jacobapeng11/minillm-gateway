"""One bounded synthetic burst. Preview by default. Python 3.10+, standard library."""
import argparse
import csv
from concurrent.futures import ThreadPoolExecutor
import hashlib
from http.client import HTTPException
import json
import math
import os
import re
import threading
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from fixtures import make_messages

GROUPS = ("quick", "hr", "finance", "legal")
MIX = {1: (1, 0, 0, 0), 3: (0, 1, 1, 1), 45: (9, 6, 18, 12), 50: (10, 7, 20, 13)}
SPECS = {"hr": ("人资", 982, 191), "finance": ("财务", 723, 522), "legal": ("法务", 865, 876)}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def jobs(clients, model, seed, qwen, hr_rows=191, shared_fixture=False):
    for group, count in zip(GROUPS, MIX[clients]):
        for i in range(count):
            if group == "quick":
                messages = [{"role": "user", "content": "只返回两个大写英文字母 OK。"}]
                codes = ["OK"]
            else:
                domain, base, rows = SPECS[group]
                if group == "hr":
                    rows = hr_rows
                material_seed = base + seed + (0 if shared_fixture else i)
                messages, codes = make_messages(domain, material_seed, rows)
                nonce = hashlib.sha256(f"{group}-{i}-{seed}".encode()).hexdigest()[:12]
                messages[0]["content"] = f"核验批次 {nonce}。" + messages[0]["content"]
            body = dict(model=model, messages=messages, stream=True, temperature=0,
                        max_tokens=16 if group == "quick" else 160,
                        stream_options={"include_usage": True})
            if qwen:
                body["chat_template_kwargs"] = {"enable_thinking": False}
            yield group, i, codes, json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode()


def events(response):
    lines = []
    for raw in response:
        line = raw.rstrip(b"\r\n")
        if line.startswith(b"data:"):
            lines.append(line[5:].lstrip(b" "))
        elif not line and lines:
            yield b"\n".join(lines)
            lines.clear()


def matches(text, codes):
    if codes == ["OK"]:
        return text.strip() == "OK"
    return re.findall(r"K\d+S\d+", text) == codes and not re.search(r"D\d+-\d+", text)


def run_one(job, endpoint, key, gate, timeout):
    group, index, codes, body = job
    headers = {"Content-Type": "application/json", "Accept": "text/event-stream"}
    if key:
        headers["Authorization"] = "Bearer " + key
    opener = build_opener(ProxyHandler({}), NoRedirect())
    req = Request(endpoint, body, headers)
    row = dict(group=group, index=index, status=0, done=0, correct=0,
               input_tokens="", first_s="", end_s="", issue="")
    text = []
    gate.wait(timeout=30)
    start = time.monotonic()
    try:
        with opener.open(req, timeout=timeout) as res:
            row["status"] = res.status
            if res.status != 200 or res.headers.get_content_type() != "text/event-stream":
                row["issue"] = "unexpected_response"
            else:
                for data in events(res):
                    if data.strip() == b"[DONE]":
                        row["done"] = int(bool(text))
                        row["correct"] = int(matches("".join(text), codes))
                        break
                    part = json.loads(data)
                    if part.get("error"):
                        row["issue"] = "stream_error"
                        break
                    tokens = (part.get("usage") or {}).get("prompt_tokens")
                    if type(tokens) is int and tokens >= 0:
                        row["input_tokens"] = tokens
                    for choice in part.get("choices", []):
                        delta = (choice.get("delta") or {}).get("content")
                        if isinstance(delta, str) and delta:
                            if not text:
                                row["first_s"] = round(time.monotonic() - start, 4)
                            text.append(delta)
                if not row["done"] and not row["issue"]:
                    row["issue"] = "incomplete"
    except HTTPError as e:
        row.update(status=e.code, issue="http")
        e.close()
    except (HTTPException, OSError, ValueError, TypeError, AttributeError) as e:
        row["issue"] = type(e).__name__
    row["end_s"] = round(time.monotonic() - start, 4)
    return row


def p95(rows, field):
    values = sorted(r[field] for r in rows if r["done"] and r[field] != "")
    return values[math.ceil(.95 * len(values)) - 1] if values else "-"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clients", type=int, default=1, choices=sorted(MIX))
    parser.add_argument("--model", default="qwen4-35b-a3b")
    parser.add_argument("--qwen", action="store_true", help="disable thinking via chat_template_kwargs")
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--hr-rows", type=int, default=191, choices=(191, 262),
                        help="synthetic HR records per request. Check actual input tokens on your backend")
    parser.add_argument("--shared-fixture", action="store_true",
                        help="reuse each group’s source material, keeping per-request batch prefixes")
    parser.add_argument("--timeout", type=int, default=360, help="socket timeout, seconds")
    parser.add_argument("--base-url", help="OpenAI-compatible local test endpoint ending in /v1")
    parser.add_argument("--csv", help="new output file, no overwrites")
    parser.add_argument("--run", action="store_true", help="actually submit the burst")
    args = parser.parse_args()
    if not 0 <= args.seed <= 999999 or args.timeout <= 0:
        parser.error("expected a seed in 0..999999 and a positive timeout")
    tasks = list(jobs(args.clients, args.model, args.seed, args.qwen,
                      hr_rows=args.hr_rows, shared_fixture=args.shared_fixture))
    print("Plan", dict(zip(GROUPS, MIX[args.clients])), "bytes", sum(len(t[3]) for t in tasks))
    if not args.run:
        print("Preview only. No network requests made.")
        return
    url = urlsplit(args.base_url or "")
    if (url.scheme not in ("https", "http") or not url.hostname or url.username is not None
            or url.query or url.fragment or not url.path.rstrip("/").endswith("/v1")):
        parser.error("--run requires an explicit http(s) base URL ending in /v1 without credentials")
    endpoint = args.base_url.rstrip("/") + "/chat/completions"
    key = os.environ.get("BENCH_API_KEY", "")
    gate = threading.Barrier(args.clients)
    out = open(args.csv, "x", encoding="utf8", newline="") if args.csv else None
    try:
        with ThreadPoolExecutor(max_workers=args.clients) as pool:
            futures = [pool.submit(run_one, task, endpoint, key, gate, args.timeout) for task in tasks]
            rows = [f.result() for f in futures]
        if out:
            writer = csv.DictWriter(out, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    finally:
        if out:
            out.close()
    for group in (*GROUPS, "all"):
        selected = [r for r in rows if group == "all" or r["group"] == group]
        if selected:
            print(group, "submitted", len(selected), "done", sum(r["done"] for r in selected),
                  "correct", sum(r["correct"] for r in selected),
                  "429", sum(r["status"] == 429 for r in selected),
                  "first_p95_s", p95(selected, "first_s"), "end_p95_s", p95(selected, "end_s"))
    if not all(r["done"] and r["correct"] for r in rows):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
