# MiniLLM Gateway

一个轻量 Go 模型网关。应用用同一套 OpenAI Chat Completions 接口访问本地推理服务与 Gemini 原生文本接口。一个进程、一份 YAML，无数据库依赖。

```text
OpenAI client → TLS reverse proxy → gateway on loopback
                                      ├─ openai → local inference scheduler
                                      └─ gemini → HTTPS generateContent / streamGenerateContent
```

## 快速开始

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
| gemini | 单候选多轮文本，开头的 system、user 和 assistant，temperature、top_p、max_tokens 或 max_completion_tokens | 可见文本、结束原因、可用时的 token 用量和 SSE 增量 |

Gemini 的图片、工具及未知选项会被拒绝。上游中断时不伪造正常结束事件。客户端应检查完成标记，区分主动作废、排队拒绝和流中断。

## 运维边界

网关只绑定回环地址。同机进程可以访问未认证的 `/healthz` 和 `/metrics`。对外仅开放两个业务路径，使用 TLS、来源限制和可信的反向代理。代理应重写 X-Request-ID、关闭响应缓冲和重复提交，并使超时覆盖实际排队与首字时间。日志以 JSON 输出，请求事件包含通道、阶段、用时与状态，省略正文和密钥。首字计时从收到请求开始计算。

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
