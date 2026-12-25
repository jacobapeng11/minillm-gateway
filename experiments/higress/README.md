# Higress 异构调度对照实验

[四种方案与数据说明](../../docs/higress-comparison.md) · [调度策略](policy.go) · [Wasm 入口](main.go) · [实验适配器](adapter.py)

这是单进程、单 worker 的合成工具回放环境。所有实验端口只绑定回环地址。静态配置不包含业务鉴权，禁止对外发布内部路由或管理接口。

## 准备

1. 复制仓库的 scheduler/fleet.example.toml 到仓库外私有目录。配置 guarded、dual-d、dual-mix 的地址与凭据，前者为 vLLM，另两个为支持模板和工具的 llama.cpp 实例。所有副本需要真实的 /metrics。其他节点保持不可路由占位值即可运行 B/C/D，复测 A 时按原始基线仅让这三个节点接收长工具请求。提供独立的 scheduler.key。不要把私有配置提交到仓库。
2. 在独立环境安装 scheduler/requirements.txt，使用仓库根目录作为 Python 模块搜索路径。使用对应版本的 Higress Gateway 可执行文件，实验采用 2.2.8 的官方数据面。B 使用官方 ai-load-balancer 2.0.5 的 prefix_cache 和临时 Redis 7.2.12，C 使用 ai-endpoint-picker 2.0.4 默认评分。官方二进制由使用者自行准备。B 需要独立 Redis 仅监听 127.0.0.1 的 18367 端口。
3. 在本目录构建 D 插件，修改 hetero.example.json 与 render.py 中的回环地址时同时更新 adapter.py 的对应端口。实验构建工具为 Go 1.27.5。

```sh
go test -v policy.go policy_test.go
GOOS=wasip1 GOARCH=wasm go build -buildvcs=false -trimpath -buildmode=c-shared -o hetero.wasm .
python3 render.py
```

运行下列命令时保证 Python 能导入仓库中的 scheduler 包。

```sh
PYTHONPATH=../.. python3 adapter.py /path/to/private/scheduler.toml
```

每个数据面用独立进程启动，示例命令为 `envoy -c /hg/generated/hg3.json --concurrency 1 --disable-hot-restart`。将实验目录只读映射至 /hg，三个文件名分别为 ai-load-balancer.wasm、ai-endpoint-picker.wasm 和 hetero.wasm。使用同一个受信网络命名空间。每次只发起一组回放。

| 组 | 配置 | 适配器端口 | 内部数据面 | 管理端口 |
|---|---|---:|---:|---:|
| B | hg1.json | 18331 | 18341 | 18351 |
| C | hg2.json | 18332 | 18342 | 18352 |
| D | hg3.json | 18333 | 18343 | 18353 |

先确认三组主机都健康。通过环境注入 BENCH_API_KEY，值与私有调度器凭据一致。先用 1 人 1 轮检查，再在空闲算力上运行完整实验。A 使用用户自己的 MiniLLM 入口。D 的回放示例如下。

```sh
BASE_URL=http://127.0.0.1:18333/v1 python3 ../../benchmarks/agent_replay.py \
  --model qwen4-35b-a3b --clients 50 --turns 5 --log trial-D.jsonl
```

## 选路与限制

适配器在鉴权和分词后重建 x-token-budgets、x-running、x-reserved-tokens 三个整数向量，按 Nodes 顺序以逗号分隔。x-session-id 使用受控会话标识。后端以单次授权、请求体摘要、设备运行位和预算做二次保护。外部调用者不能直接填写这些调度字段。实验只接受合成脚本的特定请求标识和关闭思考的工具调用。应用负责执行只读工具。

插件检查节点健康、工具与思考能力、窗口、槽位和预算。原副本仍符合条件时优先回原副本。其他情况下计算下式，选择分数最低者。

```text
score = (1 + active + pending) / weight + (reserved + request) / budget
```

pending 计入短期内其他会话可能回填的工具任务。活跃数和预计回填数之和达到上限时加 1000 分。实际位置已满时直接排除。仅完整的成功流更新绑定。TTL 900 秒，最多 4096 条记录，工具交接窗口 1.5 秒。插件输出 x-policy-route 仅供核对，适配器不执行模型建议的外部操作。

插件使用 Higress 扩展的 GetUpstreamHosts 和 SetUpstreamOverrideHost。工作线程内的状态无法替代跨进程预算协调。适配器共用 6 个运行位、16 个等待位、115 秒排队上限。它是受控实验代码，未覆盖通用生产鉴权、跨租户隔离和多进程一致性。
