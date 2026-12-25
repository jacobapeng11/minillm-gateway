# MiniLLM Gateway

用同一套 OpenAI Chat Completions 接口访问本地推理服务与 Gemini，也可以直接使用 Gemini 原生生成接口。Go 网关可以独立运行。多卡、多副本场景可以接入仓库内的 Python GPU 调度器。两者都无需数据库。

## 为什么我手搓了这个网关

我负责深信服智能体广场。财务要核对关账台账，法务要找出多版合同里最终签署的条款，人资也有材料必须留在内网。另一边，部分应用又需要接入外部定制模型。当时我们在用的算力网关还没覆盖这个组合，我手里的卡也很杂，从 T4、RTX 8000 到 A40、4080 和 4090 系列都有。

我给自己出了道题。**如果 50 位同事同时点发送，怎样让看合同的人有进度，也让只问一句的人少等一会儿？**

一次 45 人突发测试给了我教训。把长文运行位从 4 个加到 8 个，只多完成了 4 条请求，短问答首字 P95 却从 1.65 秒涨到了 21.52 秒。后来我把入口和调度分开，按卡组实测选引擎、量化和并发。在[45 和 50 并发混合实测](docs/live-comparison.md)中，50 条请求里有 33 条长文。修正版把 429 从 3 次降到 0，财务整答中位数却多了 18.15 秒。两版在 90 秒内都答对 43 条，我保留了现网策略。

[40K 起步，50 人连续五轮工具实测](docs/agent-affinity.md)　50 人同步发起五轮带工具的长文请求。最终首字中位数从 156.42 秒降到 34.9 秒，整答从 156.98 秒降到 35.14 秒。每组 250 轮中，429 从 215 次降到 140 次。 加入通用格式提示后，受理的 110 轮中答对 109 轮，达到相对下降不超过 5% 的要求。当时采用了这一配置。该轮有 56.00% 的轮次被限流，不能承诺 50 个长会话同时连续完成。

[12 月 26 日工具池容量对照](docs/tool-reservations.md)　新增 4080 与 T4，保护工具回填的原副本和 token 额度。50 人同步发起五轮，429 从 140 次下降到 0 次。60 秒内答对从 101 轮提高到 184 轮。最终整答中位数为 41.08 秒，P95 为 74.02 秒。

[Higress 四组对照与异构 Wasm 插件](docs/higress-comparison.md)　相同的六个工具运行位，自研插件与 MiniLLM 都拒绝了 140 轮。插件改善了选路，容量仍由后端和准入策略决定。

**[部署 GPU 调度器](scheduler/README.md)** · [读我的部署复盘](docs/field-notes.md) · [看架构与卡组分工](docs/architecture.md) · [下载实验数据、运行复测](benchmarks/README.md)

这是个人工程实践，数据来自特定硬件与合成负载。仓库包含网关、调度器完整源码、脱敏配置和评测工具。推理引擎与模型权重由使用者自行准备。

## 这个项目解决了什么

同样 45 个请求，两轮都完成 45 条、没有 429。把短问答分到专用卡后，我继续调整双 A40 上中等请求与长文的共享方式。原题中，**人资整答中位数从 120.03 秒降到 45.51 秒**，财务也更快。代价是法务整答中位数多了 9.09 秒。两轮使用同一批 13 个文本副本和合成题，各测一次。

[扩展到约 30K 的 4 轮对照](docs/scheduling.md)使用同样的 45 人突发配比。四轮都避开了一组有直连任务的卡，固定 12 个副本。人资整答中位数从 281.89 秒降到 49.53 秒，90 秒内答对数从 37 条增至 43 条。仍有两条人资超过 100 秒。文中保留了让财务最慢一条变得更慢的中间方案。

[调度算法与实测取舍](docs/scheduling.md) 解释了哪些请求可以去哪些卡、空闲卡为什么有时不能接单、什么时候不值得加调度器。读者可以直接[离线复算每条请求](benchmarks/README.md)，再用自己的卡验证。

## 直接试用生产调度策略

短问答独享副本，受保护的中等请求与长文在同一组卡上分时运行，久等的长文会重新选卡。规则在 [调度源码](scheduler/core.py) 中实现，所有节点角色和时间阈值均可用 [TOML](scheduler/fleet.example.toml) 修改。原有单节点配置保持兼容。

在仓库根目录使用 Python 3.11 及以上版本的虚拟环境。以下命令在本机启动 13 个文本模拟副本和 1 个专用模拟副本，不需要显卡或模型密钥。

```sh
python -m pip install -r scheduler/requirements.txt
python -m scheduler demo --fleet
```

[部署到自己的卡组](scheduler/README.md#5-部署混合负载调度策略) 可使用 `python -m scheduler init .runtime --fleet` 生成带独立凭据的配置，再填写后端根地址与实际模型 ID。也可用 `--replica` 只选已有的卡组。运行 `python -m unittest scheduler.test_fleet -v` 可复核调度边界和 45 条模拟流。历史性能来自现场推理服务，模拟流只验证软件行为。

## 请求怎么走

```text
OpenAI client → reverse proxy → MiniLLM Gateway (Go)
                                  ├─ openai → GPU scheduler (Python) → vLLM / llama.cpp
                                  └─ gemini → HTTPS generateContent / streamGenerateContent
```

## 先试调度器，不需要 GPU

在仓库根目录运行以下命令。需要 Python 3.11 或以上版本。

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r scheduler/requirements.txt
.venv/bin/python -m scheduler demo
```

在另一个终端发起短请求。将 `max_tokens` 从 16 改成 256，观察 `X-Scheduler-Node` 从 `demo-short` 变为 `demo-long`。演示模式只启动本机模拟后端。

```sh
curl -iN http://127.0.0.1:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"local-chat","messages":[{"role":"user","content":"Hi"}],"max_tokens":16,"stream":true}'
```

接入真实模型请看[配置初始化、Docker 与验收步骤](scheduler/README.md)。也可直接阅读[调度算法](scheduler/core.py)、[后端适配](scheduler/server.py)和[异构集群示例](scheduler/fleet.example.toml)。

## 单独启动 Go 网关

需要 Go 1.23 或更新版本，以及一台已经提供 Chat Completions 的本地服务。下面的命令适用于 Linux 和 macOS。

```sh
git clone https://github.com/jacobapeng11/minillm-gateway.git
cd minillm-gateway
go test ./...
go build -trimpath -o gateway .
umask 077
openssl rand -hex 32 > client.key
cp gateway.example.yaml gateway.yaml
```

替换配置中所有 `local-chat` 为实际模型 ID，修改本地 `base_url`。如果本地服务需要认证，在对应 provider 下增加 `secret_file`。默认使用 Bearer 认证。密钥文件仅存单行密钥，至少 16 字符，生产环境请通过密钥挂载提供。

```sh
./gateway -config gateway.yaml -check
./gateway -config gateway.yaml
```

在另一个终端里测试。下例使用示例模型名。

```sh
curl -sS http://127.0.0.1:8020/v1/models \
  -H "Authorization: Bearer $(cat client.key)"

curl -N http://127.0.0.1:8020/v1/chat/completions \
  -H "Authorization: Bearer $(cat client.key)" \
  -H "Content-Type: application/json" \
  -d '{"model":"local-chat","stream":true,"messages":[{"role":"user","content":"Hello!"}]}'
```

## 配置规则

- `providers.*.models` 列出该上游可配置的模型 ID。跨上游 ID 必须唯一，仅允许字母、数字、点、下划线和连字符。内部与外部使用同一 ID。
- `enabled` 控制发布，`stream_enabled` 控制流式能力。后者必须为前者的子集。应用仅能看到且调用其 `allow` 与已发布模型的交集。
- 启用 Gemini 前，在 `external` 下将示例 ID 替换为服务商提供的实际值。为获准的应用新建独立 key 和 allow 列表。按租户要求指定 `auth_header` 为 `x-goog-api-key`、`api-key` 或 `Authorization`。最后一种自动加 Bearer 前缀。可设置 `https_proxy` 指向获准的无凭证代理。
- `base_url` 指向 API 版本前缀，末尾不要加斜杠。请求主机由管理员配置，外部上游要求 HTTPS。未启用时无需供应商密钥。
- `max_inflight` 是单进程并发上限，Gemini 必填且为正数。满载返回 429。限制在热加载时按配置快照独立生效。服务端不自动重试、不跨模型回退、不截断会话。
- `body_limit_mib` 限制单条请求，`buffer_limit_mib` 限制在途请求体预算，未知长度按单条上限预留。响应 JSON 与单条 SSE 事件上限均为 16 MiB。这些上限不代表整个进程内存用量。
- Linux 使用 `kill -HUP <pid>` 重新加载配置和密钥，现有请求沿用旧配置。无效配置保留上个版本。变更监听地址需要重启。

## 协议范围

| 适配器 | 请求 | 响应 |
|---|---|---|
| openai | 原始 JSON，支持上游已有的工具与推理参数 | 普通 Chat Completions JSON，或以 [DONE] 正常结束的 SSE |
| gemini 兼容接口 | 单候选多轮对话，图片、音频、文件、函数工具和工具结果，JSON Schema、采样参数、输出上限和思考档位 | 可见文本、tool_calls、签名、结束原因、可用时的 token 用量和 SSE 增量 |
| Gemini 原生生成接口 | 按原生格式转发 contents、tools、generationConfig 等请求字段 | 保留原生 JSON 或 SSE 的候选、工具、签名、安全及引用信息 |

### Gemini 调用方式

兼容入口使用 `POST /v1/chat/completions`。将图像放入 user 的 content 数组，传入 `{"type":"image_url","image_url":{"url":"data:image/png;base64,..."}}`。推荐内联数据。HTTPS 图片链接仅转交给服务商解析，网关不下载链接，服务商可能不支持该网址。音频用 `input_audio`，PDF 和视频用 `file.file_data` 的 data URI。请求体上限包括 Base64 和 JSON 开销。

自定义工具使用 `tools[].type=function` 和 `tool_choice`。客户端先汇总流式 tool_calls 的各个 index，保留 id、function 以及 `extra_content.google.thought_signature`，把完整 assistant 消息和对应 tool_call_id 的 tool 消息一并回传。业务程序负责鉴权、参数校验与执行。接口会转交参数 Schema，供应商的严格约束语义可能和 OpenAI 不同。请在业务端再次校验返回值。

如需原生多模态、搜索、代码执行、思考设置或完整响应字段，请使用以下路径。请求体按服务商的 GenerateContent 格式发送，实际可用项由所选模型和供应商账户决定。

- `POST /v1beta/models/{model}:generateContent`
- `POST /v1beta/models/{model}:streamGenerateContent?alt=sse`

原生接口沿用已发布的 Gemini 模型、应用授权、流式开关和并发限制。通过 Authorization Bearer 或 x-goog-api-key 二选一传入网关密钥。禁止通过 URL 传密钥。原生接口保持 SSE 格式，结束时不追加 OpenAI 的 [DONE]。兼容接口拒绝不认识的请求字段。上游中断时不伪造正常结束事件。客户端应检查完成标记，区分主动作废、排队拒绝和流中断。

## 运维边界

网关只绑定回环地址。同机进程可以访问未认证的 `/healthz` 和 `/metrics`。对外仅开放需要的业务路径，使用 TLS、来源限制和可信的反向代理。代理应重写 X-Request-ID、关闭响应缓冲和重复提交，并使超时覆盖实际排队与首字时间。日志以 JSON 输出，请求事件包含通道、阶段、用时与状态，省略正文和密钥。首字计时从收到请求开始计算。

外部模型会收到应用提交的全部上下文。为内部业务和公开资料应用分配不同密钥，客户端切换通道时清空不适合外发的历史。用密钥白名单控制模型访问，应用负责数据分类。

## 扩展与测试

同协议增加配置即可。新协议实现 `adapter.build` 和 `adapter.relay`，注册到 `adapters` 后重新构建。转换层不直接发网络请求。测试使用进程内模拟上游，不消耗真实模型额度。

```sh
go vet ./...
go test -race -cover ./...
```

参考 [Gemini 原生接口](https://ai.google.dev/api/generate-content)、[OpenAI Chat Completions](https://platform.openai.com/docs/api-reference/chat/create) 与 [Higress AI 代理](https://higress.cn/docs/latest/plugins/ai/api-provider/ai-proxy/)。

## License

MIT
