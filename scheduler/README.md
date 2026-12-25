# MiniLLM GPU 调度器

[阅读分配算法、算例与 45 并发前后对照](../docs/scheduling.md)

一个进程管理一组已经启动的推理副本。客户端只看到一个模型名。调度器按模型能力、上下文预算、队列和健康状态选择副本。每个副本可以是单卡，也可以是一组已经分好卡的 vLLM 或 llama.cpp 服务。它不加载权重、不安装驱动，也不直接给进程分配显卡。

开源版把现场使用的员工路由、推理池和 llama.cpp 适配器合到了同一个 Python 服务中。算法沿用现场实现，去掉了内部地址、节点名称匹配和凭据依赖。针对短请求排序和零等待队列做了修正。现场历史数据见[部署复盘](../docs/field-notes.md)。

## 1. 先在没有显卡的机器上验证

以下命令从仓库根目录运行。需要 Python 3.11 或更高版本。Windows 在激活环境时使用 `.venv\Scripts\Activate.ps1`。

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r scheduler/requirements.txt
python -m scheduler demo
```

演示模式只在本机回环地址启动，内部自带两个模拟后端。它不读取密钥，也不会调用外部模型。另开终端执行以下命令。

```sh
for size in 16 256; do
  curl -iN http://127.0.0.1:8000/v1/chat/completions \
    -H 'Content-Type: application/json' \
    -d '{"model":"local-chat","messages":[{"role":"user","content":"Hi"}],"max_tokens":'"$size"',"stream":true}'
done
curl -s http://127.0.0.1:8000/status
```

第一条会看到 `demo-short`，第二条是 `demo-long`。模拟分词按字符计，演示分界为 128。两条流都应正常结束。按 Ctrl+C 后再启动正式服务。

## 2. 接入一台真实后端

先确认引擎的根地址和模型 ID。下面假定 vLLM 在本机 8080 端口提供服务。将示例中的模型 ID 替换成后端 `GET /v1/models` 实际返回的值。

```sh
python -m scheduler init .runtime \
  --backend vllm --url http://127.0.0.1:8080 --upstream-model YOUR_SERVED_MODEL
python -m scheduler check .runtime/scheduler.toml
python -m scheduler serve .runtime/scheduler.toml
```

初始化只创建新文件，已有配置不会被覆盖。模板按 128K 窗口、单节点最多 4 条、共享 196,608 token 预算举例。**正式接流量前，按后端实际窗口、最大并发、可用 KV 和已验证能力修改这些值。** 例如一个 32K 单槽服务可以设置 `context_limit = 32768`，节点的 `context = 32768`、`budget = 32768`、`limit = 1`、`long_limit = 0` 和 `large_limit = 0`。其余全局队列参数可按需收紧。

| 生成文件 | 用途 |
|---|---|
| `.runtime/scheduler.toml` | 调度器配置。入口模型名默认为 `local-chat` |
| `.runtime/scheduler.key` | 网关到调度器的服务凭据。也用于直接调用调度器 |
| `.runtime/gateway.yaml` | 配套的 Go 网关配置，默认只启用本地通道 |
| `.runtime/client.key` | 客户端到 Go 网关的应用凭据，与调度器密钥不同 |

后端另有密钥时，在对应的 `[[nodes]]` 内设置 `api_key_file = "worker.key"` 或 `api_key_env = "WORKER_TOKEN"`。文件路径相对于 TOML 所在目录。调度器只向后端发送该节点自己的凭据。节点地址填写根地址，末尾不带 `/v1`。默认禁用环境代理和跨地址重定向。

另开终端验证。以下请求不经过 Go 网关。

```sh
curl -i http://127.0.0.1:8000/health
curl -s http://127.0.0.1:8000/status \
  -H "Authorization: Bearer $(cat .runtime/scheduler.key)"
curl -N http://127.0.0.1:8000/v1/chat/completions \
  -H "Authorization: Bearer $(cat .runtime/scheduler.key)" \
  -H 'Content-Type: application/json' \
  -d '{"model":"local-chat","messages":[{"role":"user","content":"Reply OK"}],"stream":true,"max_tokens":32}'
```

## 3. 可选的 Go 统一入口

Go 网关和调度器默认分别监听回环端口 8020 和 8000。下面从配置目录启动 Go 进程，使其能按相对路径读取密钥。Go 网关使用原项目要求的 Go 1.23 或更新版本。

```sh
go build -trimpath -o .runtime/gateway .
(cd .runtime && ./gateway -config gateway.yaml -check)
(cd .runtime && ./gateway -config gateway.yaml)
```

客户端改用 `http://127.0.0.1:8020/v1` 和 `.runtime/client.key`。如需修改公开别名，请同步更新 TOML 的 `model`、Go provider 的三份模型列表和客户端的 `allow`。仅将网关的业务路径交给外层反向代理。不要对员工开放后端端口、服务凭据或管理接口。外部模型通过 Go 网关的独立 provider 显式授权，本地过载不会触发外发。

## 4. 用 Docker 部署调度器

镜像构建目录为 `scheduler/`。默认使用 Python 3.12 slim。离线环境可附加 `--build-arg PYTHON_IMAGE=your-local-image:tag`，指定已有 Python 3.11+、pip 和满足 requirements.txt 的依赖的可信基础镜像。以下示例在 Linux 上使用主机网络，默认仅绑定回环，便于连接同主机的推理引擎。调度器本身无需 GPU 权限。用创建配置的用户运行容器，以便读取私有密钥。

```sh
docker build -t minillm-scheduler:local scheduler
# 已完成第 2 步初始化时，跳过下面两条初始化命令
mkdir -p .runtime
docker run --rm --user "$(id -u):$(id -g)" -v "$PWD/.runtime:/config" \
  minillm-scheduler:local init /config --backend llama_cpp \
  --url http://127.0.0.1:8080 --upstream-model YOUR_SERVED_MODEL
# 编辑配置并停止占用同一端口的演示或本机调度器后再启动
docker run -d --name minillm-scheduler --restart unless-stopped \
  --network host --read-only --cap-drop ALL --security-opt no-new-privileges \
  --user "$(id -u):$(id -g)" -v "$PWD/.runtime:/config:ro" \
  minillm-scheduler:local
```

若使用桥接网络，容器里的回环指向容器自身。需要改用容器网络内可达的引擎地址，设置调度器监听容器网卡，并只发布给可信调用方。避免把包含其他应用密钥的整个目录挂进生产容器，实际部署可单独挂载调度配置与所需密钥。

## 5. 部署混合负载调度策略

[集群模板](fleet.example.toml)默认启用经过现场 45 并发对照的规则。单后端模板和没有 `[scheduling]` 的旧配置保留原调度方式。升级前保留原配置和镜像。一个调度进程管理一批副本，切换前排空旧进程，避免两套队列对相同卡组重复放行。

### 先在本机试跑

完成第 1 节的依赖安装后，停掉同端口的演示进程。以下命令仅使用回环地址。单元测试启动临时端口并自动退出，最后一条命令持续提供模拟服务。

```sh
python -m unittest scheduler.test_fleet -v
python -m scheduler demo --fleet
```

另开终端发送三条流式请求，查看 `X-Scheduler-Node`、`X-Scheduler-Lane` 与结束标记。默认模板下依次可看到 `short-a`、`guarded`、`dual-mix`。模拟分词按字符计数，不能用它测模型质量或真实 GPU 速度。

```sh
python - <<'PY'
import json
from urllib.request import build_opener, ProxyHandler, Request
http = build_opener(ProxyHandler({}))
for text in ("Hi", "人资" + "甲" * 30000, "法务" + "乙" * 100000):
    body = dict(model="qwen4-35b-a3b", stream=True, max_tokens=48,
                messages=[dict(role="user", content=text)])
    req = Request("http://127.0.0.1:8000/v1/chat/completions",
                  json.dumps(body, ensure_ascii=False).encode(),
                  {"Content-Type": "application/json"})
    with http.open(req, timeout=20) as r:
        print(r.status, r.headers["X-Scheduler-Node"], r.headers["X-Scheduler-Lane"])
        assert b"data: [DONE]" in r.read()
PY
```

测试中的 `test_mixed_demo_streams` 同时提交 9 条短问答、6 条人资、18 条财务和 12 条法务，检查流式完成、分配范围与资源归还。测试不会调用用户的模型。请勿将免鉴权演示暴露到公网。

### 连接真实后端

先结束演示。可通过 `python -m scheduler init .runtime --fleet` 生成完整的 13 个文本副本和 1 个专用副本模板。替换其中的所有 `.invalid` 占位地址。或者按下例只选择已有的卡组，命令只会写入列出的条目。两种初始化方式选一种，在新的目录操作。

```sh
python -m scheduler init .runtime --fleet \
  --replica short-c=http://127.0.0.1:8101 \
  --replica short-b=http://127.0.0.1:8102 \
  --replica guarded=http://127.0.0.1:8103 \
  --replica ada-a=http://127.0.0.1:8104
# 对照后端实际配置编辑 .runtime/scheduler.toml，再执行以下两行
python -m scheduler check .runtime/scheduler.toml
python -m scheduler serve .runtime/scheduler.toml
```

示例假定前三个地址分别是独立的 vLLM 引擎，最后一个是 llama.cpp。**请先核对每个节点的 `model`、`backend`、上下文、并发、KV 总预算、分词组和能力。** 只有一个后端时从第 2 节开始。模板名用于初始化，调度依据是角色标记，节点可自由改名。不要把同一份 GPU 容量通过多个 URL 重复登记。部分节点缺席时不会自动补足容量，未配置专用多模态后端的请求可能返回 400。

| 模板节点 | 配置角色与用途 |
|---|---|
| `short-a`、`short-c` | `interactive = true` 专用短问答。前者禁止保护类请求，后者允许。健康且符合能力的专用副本满载时排队，全部不适用或离线时才回退到其他合格的短文副本 |
| `short-b`、`short-d`、`short-e` | 通用中等长度文本副本。支持普通和受保护文本 |
| `guarded` | `shared = true` 分时处理受保护的中等长度请求和长文。两类任务互斥，必须走普通推理后端的长文等候期间不再补入中等请求。取消或完成后重新调度 |
| `ada-a`、`ada-b`、`dual-d`、`dual-mix` | `lookup_only = true` 和 `fast_lookup = true`，用于通过策略检查的长文检索。后两组还可按函数白名单处理工具请求。超长文优先使用这些检索副本，减少与共享卡组争用 |
| `t4-a`、`t4-b`、`t4-c` | 仅 `lookup_only = true`，在能力和窗口允许时承担检索溢出 |
| `features` | 独立的专用能力通道。请按实际验证结果填写能力列表 |

生成的网关配置与调度器使用相同的公开模型别名，集群模板为 `qwen4-35b-a3b`。访问凭据由初始化命令随机生成，网关与调度器使用不同文件。按第 2 节验证时将请求中的 `local-chat` 换成集群别名。后端凭据用 `api_key_file` 或 `api_key_env` 单独提供。

### 会话亲和、工具回填和思考

集群模板启用以下设置。已有配置省略这些参数时保留原先的后端思考默认值，关闭亲和与工具例外。单机模板可按需加入。

```toml
# 在第一个表头之前设置
default_thinking_off = true

[affinity]
enabled = true
capacity = 4096
ttl_s = 900
tool_handoff_s = 1.5
user_fallback = true
prompt_fallback = true
```

- 每个对话用一个随机的 `X-Session-ID`，同一会话的工具回填与后续轮次保持一致，最多 256 字节。Go 入口只向 IP 为回环地址的 OpenAI 后端转发带账户标识参与计算的摘要。跨主机部署可让受信代理传递该头，或用请求体中的 `user` 传不含个人信息的对话标识。网关不会替调用方存取对话历史。
- 未传会话头时，可依次启用 `user` 与首条用户文本回退。文本至少 32 个字符，取前 4096 个字符。公共开场白、同一账号的不同对话可能被分到同一副本。多租户建议关闭两种回退，由可信入口添加租户隔离的会话标识。亲和提示不能用来鉴权。
- 调度进程用随机密钥计算摘要，在内存保存副本引用和到期时间。正常完成后刷新绑定，达到容量时淘汰最早写入或刷新的记录。重启清空，多进程各自维护，建议让入口稳定选择同一调度进程。KV 仍在推理引擎上，副本相同也可能发生缓存淘汰。请保留相同的工具列表、模板和历史前缀，动态时间戳放到尾部。
- 长文以 `finish_reason=tool_calls` 结束后，短暂为对应会话留出一个长文名额，计时从流正常结束开始。回填、到期或重新调度后释放。设为 0 可关闭预留，最大 3 秒且不能超过 TTL。若工具执行慢，优先查看实际命中和排队时长。健康、上下文、KV 预算、能力和短问答隔离仍优先。
- 在 `lookup_only` 节点设置 `capabilities = ["text", "tools"]` 和 `tool_allowlist = ["lookup_record"]` 可接收指定函数。请求中所有函数都必须被允许，需同时支持工具和思考、图片或结构化输出时不走这个例外。`["*"]` 允许所有具名函数，只适用于已验证原生工具协议的端点。回填继续带原始 tools、assistant 的 tool_calls 和对应 tool_call_id。工具由应用鉴权和执行。
- 节点可选 `tool_system_note`（不超过 1024 字符，默认空）。集群模板的两组双卡示范了通用格式提示。请求含 tools 时追加到首条纯文本系统消息，缺少系统消息时插入一条。首条为 developer 或非纯文本系统消息时保持原样。分词和生成使用同一版本的消息。若应用要求系统指令逐字透传，将此项留空。提示只影响模型生成，不修改输出或调用参数。
- 启用默认关闭后，显式传 `"chat_template_kwargs":{"enable_thinking":true,"reasoning_effort":"low"}` 可选用支持思考的副本，也支持顶层 `enable_thinking`。显式思考档位会请求思考，`off` 和 `none` 关闭。矛盾的开关返回 400。实际档位受模型模板限制。
- 用鉴权后的 `GET /status` 检查 `affinity.sessions`、`pending_handoffs` 和 `events`。其中 `same_replica`、`fallback` 统计已知会话被调度到原副本或其他副本的次数。引擎的缓存命中率要单独按 token 统计，详见[五轮实测](../docs/agent-affinity.md)。

### 参数怎么调

下表为 `[scheduling]` 中的字段。长度均含模板后的输入和预留输出，时间单位为秒。节点、全局队列和 `[policy]` 设置仍分别生效。

| 字段 | 模板值 | 行为 |
|---|---:|---|
| `enabled` | true | 开启角色分工与长文排序。缺省为 false |
| `interactive_cutoff` | 2048 | 专用短问答预算上界，超过后使用中等或长文副本 |
| `upper_mid_start` | 24577 | 共享副本最后一个中等请求位置的预算下界，含该值。节点 `short_limit = 4` 表示第 4 个位置只给 24,577 至 `split_at` 的受保护请求。调整 `short_limit` 即可改变总位置数 |
| `tokenize_grace_bytes`、`tokenize_grace_s` | 16384、0.16 | 请求体超过阈值时，在全文策略匹配和分词前给小请求让行。专用能力通道不等待。秒数设 0 关闭 |
| `slow_after_s`、`guarded_lead_s` | 30、4 | 受保护长文和超长文按到达时间排序。已等待超过 30 秒的受保护普通长文可将排序时间提前 4 秒，不能越过更早的超长请求 |
| `slow_retry_s` | 32 | 久等请求仅剩较慢副本可用时，若有健康、匹配但正忙的快速检索副本，最多再等 32 秒。有空位即调度，反复探活不重置计时。设 0 不额外等待 |
| `avoid_second_after_s` | 38 | 已等待超过 38 秒时，尽量避免给已有长文的普通推理副本叠加第二份长文。无合格快速检索副本时直接使用原有可用资源 |

全局 `guarded_long_admission_delay_s = 0.8` 给同批到达的受保护中等请求留出先入场的机会。只在符合条件的普通长文上生效，已有长文继续运行。共享节点中等请求使用 `weight = 18`，长文使用 `large_weight = 7`。所有权重都要服从健康、能力和容量约束。修改时间与阈值后执行 `check` 并重启调度进程。

[真实 GPU 上的 45 与 50 并发对照](../docs/live-comparison.md)包含 23 个长文等待位的试验配置和代价。模板仍保留 20 个等待位。

完整模板中短文本运行总上限为 20。两组专用卡不能接 32K 输入，普通 32K 请求最多同时运行 12 条，全部符合保护条件的 32K 请求最多 16 条。长文最多同时运行 12 条，等待位共 20 个，其中 4 个预留给超长文。额外观察与让行都受队列总超时 115 秒约束，分词耗时另计。各类上限随副本和在途 token 变化，不能相加推算可支持的用户数。查看带鉴权的 `/status` 中的 `scheduling`、副本角色、`pending_protected` 和各队列计数。

### 后端选择

| backend | 如何计量输入 | 要求 |
|---|---|---|
| `vllm` | 把消息、模板和工具提交给 `POST /tokenize`，读取 `count` | 引擎支持聊天分词 |
| `llama_cpp` | `POST /apply-template` 取 prompt，再调用 `POST /tokenize` 统计 tokens | 需要这两个接口，配置匹配的模板 |
| `openai` | 消息与工具 JSON 的 UTF-8 字节数估算 | 适用于没有分词接口的兼容服务。对中文可能明显高估，也无法保证覆盖额外模板，最终按引擎校验 |

相同 `tokenizer_group` 的同类节点共用一次计数，失败会尝试同组其他健康节点。只有分词器、模板、特殊 token 和相关参数等价的节点才能分组。不同组会并行收到分词请求，取可用窗口中较大的计数预留容量。**分词请求也包含原文**，只在同一数据授权范围内组池。图片、音频和其他媒体按整槽预留，具体展开由引擎检查。

### 调度决策

1. 确认公开模型名，校验正整数输出预算。未指定时取 `default_output`，同时指定两个输出上限时必须一致。每个请求只支持一个候选。
2. 识别 `text`、`tools`、`structured`、`thinking`、`vision`、`audio` 和 `other`。只让声明了所有必要能力的节点参与。专用通道由 `feature_routes` 选择。配置标签不能给后端增加能力。
3. 计算输入和输出之和。≤ `split_at` 进入 short，≤ `extended_after` 进入 long，其余进入 extended。长文另加 `safety_tokens`，总预留不超过全局窗口。是否接受还要检查节点窗口和可用预算。启用 256K 时同时调整 `context_limit`、`lane_limits.extended`、`waiting_limits.extended` 与节点的 `context`、`budget`、`extended_limit`。
4. 排除超额副本。启用亲和后优先选择仍在候选集内的原副本，否则按 `(活跃数 + 1) / 权重` 从小到大选取。相同分值时优先用加入本次请求后预算占比更低的节点。长文可独立设置 `large_weight`，保护类可设置 `guarded_weight`。
5. 无空位就进有界队列。开启 `prioritize_short` 后，先取能执行的短请求，较小预算优先。基础模式启用超长预留时优先处理达到 `very_long_min_tokens` 的请求。集群模式另按上表对久等的受保护长文排序。保持全局与单节点上限，无法接单的队首不会阻挡其他合格节点。
6. 整个流式响应期间持有名额。取消、超时和正常结束都会释放。开始生成后不重放请求。JSON 和 SSE 中的模型名统一改成公开别名，工具参数及工具调用 ID 保留。上游中途断流会关闭连接，不补写结束标记。

### 主要配置项

| 位置 | 字段 | 含义 |
|---|---|---|
| 全局 | `limit`、`large_limit`、`lane_limits` | 总活跃数、long 与 extended 共用的活跃上限、各档上限 |
| 全局 | `max_inflight`、`body_mib`、`tokenize_parallel` | 含读入和等待的请求总数、单请求大小、并行分词数 |
| 全局 | `max_waiting`、`waiting_limits`、`waiting_timeouts`、`retry_after` | 总等待数、各档等待数、等待秒数、限流时建议稍后再试的秒数。等待数设 0 仍可立即执行 |
| 全局 | `very_long_wait_reserve` | 在 long 队列内为超长文预留的等待位，不能另算成运行位 |
| 全局 | `health_interval_s`、`health_timeout_s`、`tokenize_timeout_s`、`connect_timeout_s`、`read_timeout_s` | 探活周期和各阶段超时，单位秒 |
| 节点 | `context`、`budget`、`min_request_tokens` | 单请求窗口、同时在途的总 token 预算、最小请求预算 |
| 节点 | `limit`、`short_limit`、`long_limit`、`extended_limit`、`large_limit` | 副本总活跃数、分档上限、两档长文共用上限 |
| 节点 | `allow_guarded`、`lookup_only` | 是否承接受保护请求、是否只接通过普通文本检索规则的请求 |
| 节点 | `short_max_tokens`、`guarded_short_max_tokens` | 可接普通短文和受保护中短请求的上限。超出普通上限的受保护短文同一时刻最多一条 |
| 节点 | `guarded_short_head_start_s` | 给受保护的中短请求先做预填充的时间。全局 `guarded_long_admission_delay_s` 可让同时到达的受保护普通长文稍等 |
| 节点 | `health_path`、`disable_thinking`、`effort_map` | 默认探测 /v1/models 并校验模型 ID，其他探活路径检查 200。后两项用于兼容特定模型模板 |

可选的 `[policy]` 默认关闭，示例集群开启中文办公规则。正则字段 `finance`、`hr` 识别受保护用户消息，`exclude` 排除不适合检索副本的内容。受保护的财务资料检索还需符合 `lookup_domain`、`approved` 和 `lookup`，并避开 `decision`。最后两项只检查末条用户消息的最后 `tail_chars` 个字符。工具调用默认受保护。规则只帮助选后端，业务权限与财务审批仍须在调用方落实。

## 6. 监控、排障和升级

- `GET /health` 无需密钥，仅表示是否至少一个副本健康。要判断某档业务能否使用，请再检查带鉴权的 `GET /status`。
- `/status` 返回各档活跃、等待、最久等待、超时和拒绝计数、分档预留、各节点健康、累计接单数、峰值和在途预算。默认不返回地址、密钥或正文。临时打开 `expose_routing` 后，直接调用调度器可读 `X-Scheduler-Node`、`X-Scheduler-Lane`、`X-Scheduler-Wait-Ms`。
- HTTP 400 先检查请求格式、窗口和声明的能力，401 检查所在层的密钥，429 看入口与各档计数，503 检查健康、分词接口与可用节点，502/504 检查上游响应和超时。不能只看队列是否满。
- `check` 只校验静态配置和密钥可读性。健康检查不会代替真实生成验证。启动后至少分别验证普通请求、流式结束和目标模型的工具能力。
- 每组物理资源只运行一个管理这些名额的调度进程。队列和计数保存在内存，启动两个独立调度器指向同一批 GPU 会重复计算容量。更改配置后先验证并排空，再重启。Go 网关的热加载不会重载 Python 调度器。

```sh
python -m unittest discover -s scheduler -t . -v
```

测试使用本地模拟后端。真实压测方法见[基准说明](../benchmarks/README.md)。源码按 [配置与校验](config.py)、[路由策略](policy.py)、[准入和队列](core.py)、[HTTP 和后端适配](server.py) 分开维护。

## 长文工具回填与独立预算

[工具池配置样例](tool-pool.example.toml)包含两组 4090 系列、两组双 4080 和三组双 T4 的 llama.cpp 端点，以及一个共享的 vLLM 工具副本。请单独配置实际推理地址、鉴权和经过验证的函数名。保持同一会话的标识稳定，使用受信任的租户隔离标识。样例只允许额外的检索副本接收 lookup_record。上游需要原生支持工具、模板分词与流式回填。

- [affinity] 下的 `reserve_replica = true` 启用严格预留，需要同时启用亲和并设置非零 `tool_handoff_s`。长文工具调用正常结束后，保护原副本的槽位、长文容量和 token 预算。同会话、末条消息角色为 tool 的请求才可以使用该预留。实际执行时仍按完整请求重新计数，不能突破预算或能力限制。相同会话标识只保存一个待回填位置，应用应串行处理一条会话的工具链。
- `handoff_extra_tokens = 1024` 为工具输出增长留出余量。每份预留不超过副本窗口及预算。超时自动释放并唤醒等待队列。它是调度层的额度，实际 KV 仍由推理引擎控制。
- 每个节点可以用 `tool_max_tokens` 单独限制工具请求的输入、输出与安全余量之和，默认 0 表示仅按原窗口限制。示例新增路径限制为 49,152，纯文本窗口保持原值。仅在模板、格式要求和 tokenizer 完全一致时共享 tokenizer_group。
- `/status` 中的 affinity 提供 reserved_tokens、by_replica 和 handoff_started、handoff_matched、handoff_fallback、handoff_expired 计数。若准备扩大等待队列，请一起核对可用运行位、超时、超长文预留与 60 秒内正确交付数量。

[50 人连续五轮容量对照](../docs/tool-reservations.md)
