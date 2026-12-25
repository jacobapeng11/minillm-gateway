"""Synthetic five-turn tool fixture. Contains no real records or user input."""
import hashlib
import json

GROUPS = ("finance", "legal", "hr", "ops")
TITLES = ("财务", "法务", "人资", "运营")
TOOLS = [{"type": "function", "function": {
    "name": "lookup_record", "description": "按最终生效的编号查询凭证，返回校验码。",
    "parameters": {"type": "object", "properties": {"code": {"type": "string"}},
                   "required": ["code"], "additionalProperties": False}}}]


def group(i):
    return 0 if i < 20 else 1 if i < 33 else 2 if i < 40 else 3


def fixture(i, batch, rows=380):
    topic = TITLES[group(i)]
    codes = [f"R{(i * 817 + j * 497 + 6131) % 90000 + 10000}" for j in range(5)]
    markers = dict(zip([3, rows // 4, rows // 2, 3 * rows // 4, rows - 3], range(5)))
    records = []
    for n in range(rows):
        records.append(
            f"【{topic}归档 {i+100}-{n:05}】2025年{n%12+1}月{n%26+1}日，综合组与示例单位{n%17}就批次 {i*721+n*7:07} 留档，"
            f"状态为已复核，引用条款 {n%21}.{n%17}.{n%7}。附件目录与主表逐条比对，历史草案已撤销。"
            f"本条仅用于内部归档核对，后续记录如有冲突，以终审记录为准。复核单 25-{n*13%9900:04}。")
        if n in markers:
            k = markers[n]
            records.append(f"【第{k+1}节终审记录】作废编号 D{n:06}，最终生效编号为 {codes[k]}。")
    return [{"role": "system", "content": f"模拟档案 {batch}-{i:03}。你是资料核验助手。每轮按节号调用工具，拿到工具结果后只输出校验码。"},
            {"role": "user", "content": "以下是核验用的模拟材料。\n" + "\n".join(records)},
            {"role": "assistant", "content": "材料已收到。"}], codes


def question(turn):
    return {"role": "user", "content": f"请从材料找到第{turn}节终审记录的最终生效编号，用它调用 lookup_record 一次。取得结果后仅输出校验码。"}


def lookup_record(code):
    return "V" + hashlib.sha256(("demo#" + code).encode()).hexdigest()[:8].upper()
