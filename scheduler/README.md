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

## 5. 扩展到多卡集群

从[单节点模板](scheduler.example.toml)复制 `[[nodes]]` 即可增加副本。也可以参考[13 个文本副本和 1 个专用副本](fleet.example.toml)。其中的 `.invalid` 地址仅作占位。请替换根地址、后端模型名、认证方式，再用自己的压测数据调参。示例中的 20 个短文运行位、12 个共享长文位和 4 个专用位是这套硬件的设置，不是通用容量保证。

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
4. 排除超额副本，按 `(活跃数 + 1) / 权重` 从小到大选取。相同分值时优先用加入本次请求后预算占比更低的节点。长文可独立设置 `large_weight`，保护类可设置 `guarded_weight`。
5. 无空位就进有界队列。开启 `prioritize_short` 后，先取能执行的短请求，较小预算优先。启用超长预留时，同一 long 队列内优先处理达到 `very_long_min_tokens` 的请求。保持全局与单节点上限，无法接单的队首不会阻挡其他合格节点。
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
