"""Capability matching and optional, configurable quality policy."""
import re

def validate(payload, default_output):
    if not isinstance(payload, dict):
        raise ValueError("Expected an OpenAI request object")
    messages = payload.get("messages")
    if not isinstance(messages, list) or not messages:
        raise ValueError("A nonempty messages array is required")
    for message in messages:
        if not isinstance(message, dict):
            raise ValueError("Each message must be an object")
        content = message.get("content")
        if content is None or isinstance(content, str):
            continue
        if not isinstance(content, list) or not content or any(
            not isinstance(part, dict) or not isinstance(part.get("type"), str)
            or (part["type"] == "text" and not isinstance(part.get("text"), str))
            for part in content
        ):
            raise ValueError("Invalid message content")
    if type(payload.get("stream", False)) is not bool:
        raise ValueError("stream must be boolean")
    if "chat_template_kwargs" in payload and not isinstance(payload["chat_template_kwargs"], dict):
        raise ValueError("Invalid template options")
    if payload.get("chat_template") is not None or payload.get("truncate_prompt_tokens") is not None:
        raise ValueError("The scheduler uses the configured template and complete input")
    aliases = [key for key in ("max_completion_tokens", "max_tokens") if payload.get(key) is not None]
    if len(aliases) == 2 and payload[aliases[0]] != payload[aliases[1]]:
        raise ValueError("Specify only one output token budget")
    output = payload[aliases[0]] if aliases else default_output
    if type(output) is not int or output < 1:
        raise ValueError("The output token budget must be a positive integer")
    if payload.get("n", 1) != 1 or payload.get("best_of", 1) != 1 or payload.get("use_beam_search", False):
        raise ValueError("The scheduler supports one completion per request")
    payload.pop("max_completion_tokens", None)
    payload["max_tokens"] = output
    return output


DEFAULT_PATTERNS = {
    'finance': (
    r"财务|会计|对账|关账|应计|入账|过账|账龄|账务|发票|应收|应付|汇率|汇兑|放款|付款|报销"
    r"|预算|合计税额|税率|递延|年费|审计|工资核算|记账|账款|结算|税额|贷款|出纳"
    r"|\b(accounting|accruals?|bookkeeping|invoices?|payables?|receivables?|reconciliation"
    r"|payments?|payroll|reimbursements?|tax rate|exchange rate|general ledger|financial statement)\b"
    ),
    'hr': r"薪资|薪酬|人资|人力资源|劳动合同|招聘|离职|员工绩效|\bhuman resources\b",
    'exclude': (
    r'人事|人资|人力资源|员工|考勤|劳动合同|离职|入职|薪酬|薪资|工资|绩效|招聘|排班|培训假|年假|休假|请假|社保|调薪|打卡|在岗|试用期|录用|候选人|主管|考核|出勤|部门经理|实习生|面试|职级|职等'
    r'|离岗|年休|聘用|晋升|人岗|劳务|定薪|加班|轮班|在职|人工成本|休息日|请休假|福利|劳动争议'
    r'|\b(?:hr|hrbp|staff|human resources|payroll|employee[s]?|hiring|salary|recruitment|performance review|headcount|onboarding|finance|accounting|invoice[s]?|payment[s]?)\b'
    r'|(?:输出|返回|生成|严格|只给|only|return|output|respond).{0,18}(?:json|yaml|xml)|json\s*(?:对象|格式|only|schema)'),
    "lookup_domain": "财务|会计|对账|应收|应付|关账|报销|税务|发票",
    "approved": "终审|生效|核准|最终|签署|已审核",
    "lookup": "找出|找到|查找|检索|提取|摘录|列出|引用|返回原文",
    "decision": "计算|核算|是否|判断|扣税|决策|能否|执行付款|发起|批准|放款|建议|推算|汇总|合计",
}


def compile_policy(settings):
    if not isinstance(settings, dict) or settings.keys() - DEFAULT_PATTERNS.keys() - {"enabled", "tail_chars"}:
        raise ValueError("unknown policy setting")
    enabled = settings.get("enabled", False)
    tail = settings.get("tail_chars", 320)
    if type(enabled) is not bool or type(tail) is not int or tail < 1:
        raise ValueError("invalid policy switch or tail length")
    try:
        patterns = {k: re.compile(settings.get(k, v), re.I) for k, v in DEFAULT_PATTERNS.items()}
    except (TypeError, re.error):
        raise ValueError("invalid policy expression") from None
    return dict(patterns, enabled=enabled, tail_chars=tail)


def thinking_options(payload, default_off):
    """Normalize explicit overrides before capability checks and tokenization."""
    opts = payload.get("chat_template_kwargs", {})
    flags = [s["enable_thinking"] for s in (payload, opts) if "enable_thinking" in s]
    efforts = [s["reasoning_effort"] for s in (payload, opts) if s.get("reasoning_effort") is not None]
    if (any(type(v) is not bool for v in flags) or len(set(flags)) > 1 or
            any(not isinstance(v, str) or not v for v in efforts) or len(set(efforts)) > 1):
        raise ValueError("invalid thinking settings")
    forced = efforts[0] not in ("off", "none") if efforts else None
    if flags and forced is not None and flags[0] != forced:
        raise ValueError("conflicting thinking settings")
    if not default_off:
        return
    enabled = flags[0] if flags else bool(forced)
    payload.pop("enable_thinking", None)
    opts = dict(opts, enable_thinking=enabled)
    if not enabled:
        opts.pop("reasoning_effort", None)
        payload.pop("reasoning_effort", None)
    payload["chat_template_kwargs"] = opts


def tool_exception(node, payload, required):
    """A lookup worker only gets explicitly enabled, named function tools."""
    if required != {"tools"} or not node.tool_allowlist:
        return False
    tools = payload.get("tools")
    if not isinstance(tools, list) or not tools:
        return False
    names = set()
    for tool in tools:
        if not isinstance(tool, dict) or tool.get("type") != "function":
            return False
        fn = tool.get("function")
        name = fn.get("name") if isinstance(fn, dict) else None
        if not isinstance(name, str) or not name:
            return False
        names.add(name)
    return node.tool_allowlist == ["*"] or names.issubset(node.tool_allowlist)


def inspect_payload(payload):
    """Collect capabilities and user text without running full-document policy scans."""
    required = set()
    texts = []
    if payload.get("tools") or payload.get("tool_choice"):
        required.add("tools")
    if "response_format" in payload or "structured_outputs" in payload:
        required.add("structured")
    template = payload.get("chat_template_kwargs", {})
    effort = payload.get("reasoning_effort", template.get("reasoning_effort"))
    if (template.get("enable_thinking") or payload.get("enable_thinking")
            or effort not in (None, "none", "off")):
        required.add("thinking")
    for message in payload["messages"]:
        if message.get("role") == "tool" or message.get("tool_calls"):
            required.add("tools")
        content = message.get("content")
        if isinstance(content, list):
            for part in content:
                if part["type"] in ("image_url", "input_image"):
                    required.add("vision")
                elif part["type"] == "input_audio":
                    required.add("audio")
                elif part["type"] != "text":
                    required.add("other")
            content = "\n".join(part["text"] for part in content if part["type"] == "text")
        if message.get("role") == "user" and isinstance(content, str):
            texts.append(content)
    return required or {"text"}, texts


def classify(payload, policy):
    """Return required capabilities, guarded flag and lookup eligibility."""
    required, texts = inspect_payload(payload)
    return required, *apply_policy(payload, policy, required, texts)


def apply_policy(payload, policy, required, texts):
    guarded = "tools" in required
    text = "\n".join(texts)
    if policy["enabled"] and (policy["finance"].search(text) or policy["hr"].search(text)):
        guarded = True
    lookup = required == {"text"} and plain_lookup(payload, texts, text, guarded, policy)
    return guarded, lookup


def plain_lookup(payload, texts, text, guarded, policy):
    safe_fields = {"model", "messages", "max_tokens", "stream", "stream_options", "temperature",
                   "top_p", "top_k", "seed", "stop", "frequency_penalty", "presence_penalty",
                   "n", "user", "chat_template_kwargs"}
    if payload.keys() - safe_fields or not texts:
        return False
    if payload.get("chat_template_kwargs", {}).keys() - {"enable_thinking", "reasoning_effort"}:
        return False
    for m in payload["messages"]:
        if m.get("role") not in ("user", "system", "assistant") or not isinstance(m.get("content"), str):
            return False
        if policy["enabled"] and policy["exclude"].search(m["content"]):
            return False
    if not policy["enabled"] or not guarded:
        return True
    tail = texts[-1][-policy["tail_chars"]:]
    return bool(policy["lookup_domain"].search(text) and policy["approved"].search(text)
                and policy["lookup"].search(tail) and not policy["decision"].search(tail))
