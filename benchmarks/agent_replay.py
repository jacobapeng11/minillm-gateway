"""Burst a synthetic read-only tool locally. No arbitrary model-directed execution."""
import argparse
import concurrent.futures
import json
import os
import secrets
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

from agent_fixture import GROUPS, TOOLS, fixture, group, lookup_record, question


def request(url, key, alias, messages, session, rid, barrier=None):
    body = json.dumps(dict(model=alias, messages=messages, tools=TOOLS, tool_choice="auto",
                           stream=True, stream_options={"include_usage": True}, temperature=0,
                           max_tokens=640, user=session), ensure_ascii=False).encode()
    req = urllib.request.Request(url + "/chat/completions", body, headers={
        "Authorization": "Bearer " + key, "X-Session-ID": session, "X-Request-ID": rid,
        "Content-Type": "application/json"})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    if barrier:
        barrier.wait(timeout=45)
    start = time.monotonic()
    elapsed = lambda: round(time.monotonic() - start, 4)
    stats = dict(http=0, done=False, first=None, signal=None, total=None, prompt=0,
                 cached=None, out=0, finish="", rid=rid, launched=round(start, 4))
    calls, text = {}, []
    try:
        with opener.open(req, timeout=350) as r:
            stats["http"] = r.status
            for line in r:
                if not line.startswith(b"data:"):
                    continue
                data = line[5:].strip()
                if data == b"[DONE]":
                    stats["done"] = True
                    break
                d = json.loads(data)
                if d.get("error"):
                    break
                usage = d.get("usage") or {}
                if usage:
                    stats.update(prompt=usage.get("prompt_tokens", 0), out=usage.get("completion_tokens", 0),
                                 cached=(usage.get("prompt_tokens_details") or {}).get("cached_tokens"))
                for c in d.get("choices") or []:
                    if c.get("finish_reason"):
                        stats["finish"] = c["finish_reason"]
                    delta = c.get("delta") or {}
                    if delta.get("content"):
                        stats["first"] = stats["first"] or elapsed()
                        text.append(delta["content"])
                    for tool in delta.get("tool_calls") or []:
                        item = calls.setdefault(tool.get("index", 0), dict(id="", name="", arguments=""))
                        item["id"] += tool.get("id") or ""
                        for k in ("name", "arguments"):
                            item[k] += (tool.get("function") or {}).get(k) or ""
                        if item["name"] or item["arguments"]:
                            stats["signal"] = stats["signal"] or elapsed()
    except urllib.error.HTTPError as e:
        stats["http"] = e.code
        e.close()
    except (OSError, ValueError, TypeError, AttributeError, EOFError) as e:
        stats["finish"] = type(e).__name__
    stats["total"] = elapsed()
    return stats, list(calls.values()), "".join(text)


def run_turn(index, turn, args, history, barrier, emit):
    session = f"{args.batch}-{index:03}"
    messages, codes = history
    code = codes[turn - 1]
    info = dict(client=index, turn=turn, group=GROUPS[group(index)])
    prompt = messages + [question(turn)]
    tool, calls, _ = request(args.url, args.key, args.model, prompt, session,
                             secrets.token_hex(16), barrier)
    valid = False
    if tool["done"] and tool["finish"] == "tool_calls" and len(calls) == 1:
        call = calls[0]
        try:
            valid = bool(call["id"] and call["name"] == "lookup_record" and
                         json.loads(call["arguments"]) == {"code": code})
        except (ValueError, TypeError):
            pass
    emit(dict(info, phase="tool", valid=valid, **tool))
    if not valid:
        return False
    # Local stub is only invoked for the exact expected allowlisted call.
    answer = lookup_record(code)
    prompt.extend([{"role": "assistant", "content": "", "tool_calls": [{
        "id": call["id"], "type": "function", "function": {
            "name": call["name"], "arguments": call["arguments"]}}]},
        {"role": "tool", "tool_call_id": call["id"], "content": json.dumps({"verification": answer})}])
    final, extra, content = request(args.url, args.key, args.model, prompt, session, secrets.token_hex(16))
    valid = bool(final["done"] and final["finish"] == "stop" and not extra and content.strip() == answer)
    emit(dict(info, phase="answer", valid=valid, **final))
    if final["done"] and not extra and content:
        messages[:] = prompt + [{"role": "assistant", "content": content}]
    return valid


def play(args, before=None, after=None):
    histories = [fixture(i, args.batch) for i in range(args.clients)]
    lock = threading.Lock()
    with args.log.open("x", encoding="utf-8") as f, concurrent.futures.ThreadPoolExecutor(
            max_workers=args.clients) as executor:
        def emit(event):
            with lock:
                print(json.dumps(event), file=f, flush=True)

        for turn in range(1, args.turns + 1):
            if before:
                before(turn)
            barrier = threading.Barrier(args.clients)
            start = time.monotonic()
            results = [executor.submit(run_turn, i, turn, args, h, barrier, emit) for i, h in enumerate(histories)]
            ok = sum(task.result() for task in results)
            print("turn", turn, "correct", ok, "of", args.clients, "seconds",
                  round(time.monotonic()-start, 3), flush=True)
            if after:
                after(turn)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clients", type=int, choices=range(1, 51), default=1)
    parser.add_argument("--turns", type=int, choices=range(1, 6), default=1)
    parser.add_argument("--log", type=Path, required=True)
    parser.add_argument("--model", default="local-chat")
    args = parser.parse_args()
    args.url = os.environ["BASE_URL"].rstrip("/")
    args.key = os.environ["BENCH_API_KEY"]
    args.batch = secrets.token_hex(5)
    play(args)
