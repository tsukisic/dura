# Dura

Dura 是一个用 Go 从零独立实现的持久化 Agent 运行时与本机常驻守护进程（无外部 Agent 框架），以单一可执行文件提供终端交互（`dura`）、单写者常驻守护进程（`durad`）和标准 ACP v1/v2 服务端（`dura-acp`）三种入口。持久化执行原语借鉴了 Durable Execution 的事件日志与意图/回执分离思想，面向真实工程环境的崩溃恢复、受控文件安全写、OS 级沙箱与跨会话长期记忆而构建。

核心能力覆盖五层：

1. **Durable 会话与崩溃恢复**：统一使用 SQLite WAL 持久化任务树、工具意图（Intent）与回执（Receipt）；受控文件写入/编辑由 `FileJournal` 在落盘前保存原像与 SHA-256 校验，崩溃后先验校验和再逐字节还原重放，原像遭篡改时触发 `ErrJournalFrozen` 冻结保护现场。
2. **树形子代理编排**：在单一 SQLite WAL 库中以多 Conversation 共享事务结算并按稳定轮次键去重，通过无角色枚举的正交能力组合（`sandbox`：`read-only` / `workspace-write` / `inherit` 与 `network`）配合写租约隔离，崩溃恢复时零已完成步骤重做、零父会话重复投递。
3. **常驻守护与标准 ACP v1/v2**：`durad` 统一持有会话与记忆单写者锁（`durad.lock` / `memory-writer.lock`），提供 `OwnerHandle` 单消费接管、启动崩溃监督器、确定性幂等 Event Queue / Scheduler，通过 `acp.sock` 为多客户端并发提供标准 ACP v1/v2 协议协商、非阻塞排队 prompt、交互审批、表单提问与内置斜杠命令。
4. **分层 OS 沙箱、审批降噪与客户端 Deferred MCP Proxy**：跨 CLI / `dura-acp` / `durad` 共用 `internal/policy`，正交拆分 `sandboxMode`、`networkAccess` 与子代理权限；支持 macOS Seatbelt（联网模式仅放行 IPv4/IPv6 与 DNS，持续阻断 `AF_UNIX` 本机套接字提权）与 Linux `bwrap`；内置高危 Bash 拦截（`bash_guard`）、策略审批中间件与按 server 折叠的客户端 Deferred MCP Proxy（静态裸名目录稳定上游 Prompt Cache）。
5. **跨会话长期记忆**：纯 Markdown 一等公民 + 两阶段增量整理（静置会话归档 → 薄核总览与主题卡画板原子演进），通过 `dura mcp`（3 工具：`memory_add` / `memory_context` / `memory_recall`）与 `dura hook` 向多宿主提供按需上下文注入与精准召回。

---

## 系统架构

```text
终端 TUI / 无头 CLI (`dura`)         ACP 客户端 (`dura-acp` stdio proxy)        外部宿主 Hook / MCP (`dura hook` / `dura mcp`)
            │                                      │                                              │
            └──────────────────────────┬───────────┴──────────────┬───────────────────────────────┘
                                       ▼                          ▼
                          ┌───────────────────────────────────────────────────┐
                          │   durad（单写者常驻守护进程：acp.sock / durad.sock）  │
                          │  ┌─────────────────────┐  ┌─────────────────────┐ │
                          │  │ Durable 会话与子代理  │  │  跨会话长期记忆引擎   │ │
                          │  │ SQLite WAL (v9)     │  │  memory.db +        │ │
                          │  │ FileJournal / 监督器 │  │  Markdown 目录树     │ │
                          │  └──────────┬──────────┘  └──────────┬──────────┘ │
                          │  ┌──────────▼────────────────────────┘            │
                          │  │ internal/policy · codingtools (Seatbelt/bwrap) │
                          │  │ ApprovalMiddleware · Deferred MCP Proxy · Hook │
                          │  └──────────┬─────────────────────────────────────┘
                          └─────────────┼─────────────────────────────────────┘
                                        ▼
                      OpenAI 兼容模型端点 / AI 网关（Chat Completions / Responses）与外部 MCP
```

| 入口名 | 等价子命令 | 职责 |
| --- | --- | --- |
| `dura` | 默认入口 | 终端 TUI（Bubble Tea）、无头文本/JSON 模式、会话观测、子代理/记忆/Hook/MCP 子命令 |
| `durad` | `dura daemon` / `dura durad` | 本机常驻守护进程（`run` / `status` / `logs` / `approve`） |
| `dura-acp` | `dura acp` | 标准 ACP v1/v2（NDJSON-RPC 2.0 over stdio），统一代理至运行中的 `durad` `acp.sock`（未启动 `durad` 时显式报错） |

---

## 实测与量化评测

以下指标均在真实宿主进程与隔离 `durad` 实例上经独立审计核验，均标明测试口径与设计边界：

### 1. 崩溃恢复与受控写安全（SQLite WAL + `FileJournal`）

| 评测项 | 测试条件与范围 | 实测结果 |
| --- | --- | --- |
| **`durad` 启动巡检 + 生产 `edit` `SIGKILL` E2E（PR-4）** | 真 `durad` + `acp.sock` 启动巡检配对强杀 + 真实 `toolruntime.Build` 组装生产 `codingtools.Edit` 与 `FileJournal`；显式断言子进程被 `syscall.SIGKILL` 强杀 | **`13/13` 通过（含 4 个父用例 + 9 个叶用例）**：Safe 只读 `3/3` 自动续跑至 `Completed`；Unsafe 外部 HTTP 计数桩 `3/3` 判定 `replay_unsafe_interrupted` 挂起 `NeedsAttention` 且外部计数严格 `== 1`（`0` 盲重放）；生产 `edit` 写后回执前强杀自动逐字节还原并单次重放；篡改原像破坏 SHA-256 触发 `ErrJournalFrozen` 冻结保护且 `0` 盲重放 |
| **树形子代理协同强杀** | 3 类父子交接窗口（子代理中途、并发 fan-out、完成待父消费）× 7 轮真 `SIGKILL` | **`21/21` 通过**（`0` 已完成步骤重做、`0` 父会话重复投递） |
| **ACP 断连续跑与局部恢复微基准** | ACP v2 `detachOnDisconnect`、v1 `session/load`、显式 `session/cancel`；局部原像恢复 + SQLite reopen 50 轮微基准 | 断连续跑 `3/3`、重连 `3/3`、显式取消 p50 **`1.90 ms`**（max `2.19 ms`）；局部原像恢复 + SQLite reopen p50 **`12.53 ms`** / p99 **`21.18 ms`**（仅测局部恢复与重开库，非完整任务重跑延迟） |

### 2. 客户端侧 Deferred MCP 延迟加载

基于 Dura 真实生产序列化路径（含固定提示与静态裸名目录的 Chat 首轮真实出站请求体字节，默认单 server `> 8` 工具或 Schema `> 8 KiB` 触发折叠）：

| 挂载场景 | 直出整包字节 | 折叠后整包字节 | 净降幅 | 说明 |
| --- | ---: | ---: | ---: | --- |
| **45 工具混合挂载（5 常驻核心 + 40 延迟折叠）** | `39,255 B` | **`5,426 B`** | **`-86.2%`** | 纯 `tools` JSON `39,055 B → 4,401 B`（`-88.7%`），静态目录 `797 B` |
| **20 工具单大服** | `22,576 B` | **`2,198 B`** | **`-90.3%`** | 纯 `tools` JSON `22,376 B → 1,466 B`（`-93.5%`） |
| **50 工具单超大服** | `47,923 B` | **`2,649 B`** | **`-94.5%`** | 纯 `tools` JSON `47,723 B → 1,466 B`（`-96.9%`） |

单工具精确发现往返仅 `1,544 B`（本机匹配延迟 p50 `0.007 ms`），静态裸名目录保持工具前缀稳定、避免打断上游 Prompt Cache。*（注：上述数值代表固定提示的首轮请求体字节，不等同总耗时或缓存命中率。）*

### 3. OS 沙箱、审批降噪、记忆召回与 Agentic RAG 联调

- **分层 OS 沙箱正负对照**：macOS Seatbelt + `bash_guard` 15 项攻击探针（关闭沙箱时 11/11 可运行探针确认可突破）；开启后 `bash_guard` 预拦截 5 项、Seatbelt `EPERM` 拦截 9 项（覆盖工作区外写、符号链接逃逸写、本机 `AF_UNIX` 套接字提权、越权外网 TCP 与 `~/.ssh` 等敏感凭据黑名单读取），`0` 基础设施误报、`6/6` 良性研发命令无损放行。**设计边界**：1/15 探针放行工作区外非黑名单只读文件（`AllowExternalRead = true` 以兼容系统库与编译器工具链，不宣称“绝对零外部读取”）；Linux `bwrap 0.12.0` 只读挂载隔离已在独立 Linux CI 验证。
- **策略审批降噪**：18 步混合任务中，以 `external + workspace-write + allow_always`（OS 沙箱兜底工作区内操作 + 会话授权记忆）替代逐次弹窗（`ask + allow_once`），审批弹窗由 **`15/18` 降至 `2/18`（`-86.7%`）**。
- **纯 Markdown `memory_recall`（无 FTS5 / 0 额外索引状态）**：305 篇合成语料上 `m_xxx` 与 `session_id` 锚点直达 `20/20 (100%)`，长文尾部命中居中切窗将 4 KB 摘录命中率由 `0/30` 提至 `30/30 (100%)`；313 篇真实 Markdown 记忆库（`907.3 KB`）热全扫 p50 **`23.85 ms`**（按层过滤 `layer=topics` p50 `1.17 ms`）。
- **Agentic RAG 联调（挂载 4 个只读 KB MCP 工具）**：50 题 Holdout 子集（42 可答题 + 8 负例；同模型通道对比单轮强基线）上，42 可答集 Answer Pass 由 **`52.4%` 提至 `81.0%`（`+28.6 pp`，双侧精确 McNemar `p=0.0018`）**，Grounded Pass 观察值为 `52.4% → 69.0%`（`+16.7 pp`，`p=0.0923`，在 `α=0.05` 下不显著，仅作观察值报告）；完整 50 题全集 Answer Pass `48.0% → 70.0%`；累计 193 轮调用实测前缀缓存命中率 **`98.85%`**，未缓存输入 Token 较纯本地 `bash` 方案降低 ~46%（纯本地 `bash` 方案在 42 可答集同样可作答，Answer Pass `78.6%`，但未缓存输入高 `1.85×`）。

---

## 快速开始

### 1. 安装与多入口软链

在 macOS / Linux 上使用 Go `1.27.5` 或更新版本构建（内置编码工具为 `read` / `edit` / `bash` / `bash_io`）：

```sh
bin="$HOME/.local/bin"
mkdir -p "$bin" &&
  go build -o "$bin/dura" ./cmd/dura &&
  ln -sfn dura "$bin/durad" &&
  ln -sfn dura "$bin/dura-acp"
```

### 2. 连接模型端点与终端交互

通过 `dura connect` 发现任意 OpenAI 兼容端点写入 `~/.dura/models.json`（也可直接通过环境变量 `DURA_BASE_URL`、`DURA_API_KEY`、`DURA_MODEL`、`DURA_API` 指定）：

```sh
# 发现网关或 OpenAI 兼容端点的 /v1/models 并写入 ~/.dura/models.json
dura connect http://127.0.0.1:8080/v1 --provider gateway

# 交互式 TUI（默认持久化 SQLite 会话 + workspace-write 沙箱）
dura
dura --list-models
dura --model gateway/chat-default -p '阅读 README.md 并总结架构边界'
dura --continue
dura --resume
dura --session review --fork review-branch
dura --export history.sqlite history.html
```

常用 TUI 命令：`/model` 切模型、`Ctrl+T` 调思考档位、`/effort` 查看档位、`/mode` 查看或热切执行策略（`read-only|workspace-write|danger-full-access`、`net=on|off`、`agents=on|off`）、`/rewind [n|list|<entry_id>]` 无损回退 SQLite 投影树分支（不回滚工作区文件）、`/trust` 管理项目信任、`/compact` 压缩上下文、`/session` 查用量与费用、`/resume` 跨项目切会话、`/hotkeys` 看完整快捷键。

### 3. 配置执行沙箱与正交权限

全局用户配置位于 `~/.dura/settings.json`（决定权限天花板），受信任项目可在 `<cwd>/.dura/settings.json` 中收紧（不可提权）：

```json
{
  "sandboxMode": "workspace-write",
  "networkAccess": true,
  "agents": {
    "enabled": true
  }
}
```

- `sandboxMode`：`workspace-write`（默认，工作区可写 + OS 沙箱）、`read-only`（只读工具集）、`danger-full-access`（宿主机直跑）。
- `networkAccess`：在 `workspace-write` 下独立控制网络开关；macOS Seatbelt 开启联网时仅放行 IPv4/IPv6 与 DNS，持续阻断 `AF_UNIX` 连接以隔离 `durad.sock` / `docker.sock` 等本机敏感套接字。
- 命令行可按次覆盖：`--sandbox`、`--network-access`、`--tools`、`--exclude-tools`、`--mcp-config`、`--hooks-config`、`--trust yes|no`。
- **Deferred MCP Proxy**：按命名 MCP server 独立评估阈值（默认单 server `<= 8` 工具且总 Schema `<= 8 KiB` 保持直出 Eager；超限则折叠为 `mcp_tool_search` + `mcp_tool_call`，并在系统提示注入静态 `<deferred_mcp_tools>` 裸名目录）。`read-only` 模式下仅索引并允许只读延迟工具。
- **Schema 兼容说明**：会话 SQLite schema 为 v9，打开旧版会话库会返回 `ErrUnsupportedSchema` 而不做静默迁移；旧版容器沙箱配置项（`sandboxBackend` / `sandboxImage`）已退役。

### 4. 启动常驻守护进程 `durad` 与接入 ACP 客户端

```sh
# 启动常驻守护进程（默认数据目录：macOS 为 ~/Library/Application Support/dura，Linux 为 ~/.config/dura，可用 DURA_DATA_DIR 或 --data-dir 覆盖）
durad

# 查看状态、日志与人工恢复审批
durad status
durad status --json
durad logs
durad approve <session.db> --action ack-interrupted|unfreeze|retry
```

在支持本地 ACP Provider 的客户端中将可执行路径指向 `~/.local/bin/dura-acp` 即可连接 `durad` 的 `acp.sock`，共享 `~/.dura/models.json`、`thought_level` 与模式切换。`dura-acp` 支持 **ACP v1/v2 协议协商**（`initialize` 按 `min(max(protocolVersion, 1), 2)` 协商，v1 自动兼容）、非阻塞排队 `session/prompt`、交互式审批（`session/request_permission`）、结构化提问表单（`elicitation/create`）、计划推送（`update_plan`）及 8 个内置斜杠命令（`/mode`、`/loop`、`/daemon`、`/btw`、`/context`、`/recall`、`/rewind`、`/compact`）。

### 5. 会话观测与 Go SDK 嵌入

`dura inspect` 以只读方式读取单个 `*.sqlite` 会话库（可在 `durad` 持锁运行时直接执行），生成包含拓扑、轮次、工具结果与毫秒级耗时（配合 `--trace` / `DURA_TRACE_FILE`）的 HTML/JSON 报告；传入 `--capgate-url` 与 `CAPGATE_ADMIN_TOKEN` 时可按 `trace_id` 与 `X-Request-Id` 关联 CapGate 网关记录：

```bash
dura inspect --trace /path/to/trace.jsonl /path/to/session.sqlite
dura inspect --json --trace /path/to/trace.jsonl /path/to/session.sqlite
```

第三方 Go 应用也可直接嵌入对话内核（`github.com/tsukisic/dura/durablesession` + `tui`）或独立任务运行时（`github.com/tsukisic/dura/durable`）：

```go
sess, err := durablesession.Open(ctx, "/path/to/session.sqlite", cfg)
if err != nil {
    return err
}
defer sess.Close()
return tui.Run(ctx, sess, os.Stdin, os.Stdout, nil)
```

测试校验：

```sh
go test -race -count=1 ./...
```

---

## 跨会话记忆服务配置

Dura 的长期记忆子系统（`memory` 包）以纯 Markdown 目录与单库 `memory.db` 运行，支持通过 `durad.sock` 或单写者锁仲裁后的离线 CLI / MCP / Hook 统一读写：

```sh
# CLI 操作长期记忆
dura memory add --kind decision --title "端口约定" "本机测试网关固定监听 8080"
dura memory recall "durad.sock 权限拒绝"
dura memory context
dura memory recall --target topics/example.md
dura memory consolidate --scan-sessions

# 暴露 3 个纯记忆 MCP 工具（stdio JSON-RPC 2.0：memory_add / memory_context / memory_recall）
dura mcp

# 供外部宿主调用的生命周期 Hook（详见 hooks/templates/README.md）
dura hook <host> ...
```

### 目录环境变量与 LLM 端点配置

- **存储路径环境变量**：
  - `DURA_DATA_DIR`：守护进程与记忆数据目录（默认 `os.UserConfigDir()/dura`），保存 `config.json`、`memory.db`、`daemon.db`、`durad.sock`、`acp.sock` 与写锁。
  - `DURA_MEMORY_DIR`：纯 Markdown 记忆库根目录（默认 `~/.agents/memory`），保存 `memory_summary.md`、`core/topics/`、`summaries/`、`daily/`。
- **整理与归档模型配置（`<DURA_DATA_DIR>/config.json`）**：
  - `memory/llm.go` 的内建回退默认地址指向本机兼容网关 `http://127.0.0.1:3425/v1`（默认模型 `group/ds-flash`，调用 `<apiBaseURL>/chat/completions`）。
  - 如需将记忆抽取与定期整理（`consolidate`）指向任意标准 OpenAI 兼容端点（如 OpenAI、DeepSeek、OpenRouter 或 CapGate 的 `/v1` 入口），在 `<DURA_DATA_DIR>/config.json` 中显式配置 `apiBaseURL`、`apiKey` 与 `agentModel` 即可：

```json
{
  "apiBaseURL": "https://api.openai.com/v1",
  "apiKey": "sk-your-api-key",
  "agentModel": "gpt-4o-mini",
  "consolidateHours": 6,
  "consolidateScanSessions": true
}
```

- **可选 `/systemone` 轻量分类器与平滑降级**：
  - `jevEndpoint`（默认由 `<apiBaseURL>/systemone` 推导）与 `jevModel`（默认 `~typesafe/jev-latest`）仅用于**可选**的概率分类增强——即 `dura memory recall --jev` 候选精排与 Hook 动态主题卡补注。
  - **标准 OpenAI 兼容环境无需实现 `/systemone`**：`memory_add`、`memory_context`、词法与锚点 `memory_recall` 以及 `consolidate` 整理流水线均不依赖 `/systemone`。当 `/systemone` 端点未部署、不可达或超时时，记忆引擎会自动平滑降级（`recall --jev` 保留词法排序并写入 `jevDegraded` 说明；Hook 动态路由 fail-open 返回，不阻塞正常会话）。

---

## 文档与包索引

- **仓库文档**：
  - [provider/README.md](provider/README.md)：模型注册表、`~/.dura/models.json` 多供应商配置与端点发现。
  - [hooks/templates/README.md](hooks/templates/README.md)：Codex CLI / 外部宿主记忆 Hook 与高危命令护栏模板。
  - [AGENTS.md](AGENTS.md)：仓库协作与工程边界约定。
- **核心包地图**：

| 路径 | 职责 |
| --- | --- |
| `cmd/dura` / `internal/cli` | 单一二进制三入口分发、TUI 启动、ACP stdio 代理、守护进程与记忆子命令 |
| `internal/policy` | 跨 CLI / `dura-acp` / `durad` 统一的权限快照、`settings.json` 分层合并与项目信任天花板 |
| `agent` / `provider` | 通用 Agent 循环、事件流与重试接口；OpenAI Responses / Chat Completions 协议适配与 `models.json` 目录发现 |
| `durable` / `durablesession` / `filejournal` | 独立 SQLite WAL 任务调度器、意图/回执与单消费接管；可恢复会话内核与投影树；写前原像 SHA-256 校验与冻结 |
| `codingtools` / `orchestrate` | 内建编码工具（`read` / `edit` / `bash` / `bash_io`）、macOS Seatbelt / Linux `bwrap` 沙箱与 `bash_guard`；树形子代理编排（正交能力组合）与写租约 |
| `daemon` / `acp` | `durad` 单写者守护进程、崩溃监督器、幂等 Event Queue / Scheduler；标准 ACP v1/v2 协议协商与交互审批 |
| `memory` | 跨会话长期记忆引擎（两阶段 Markdown 整理、薄核与主题卡画板、词法/锚点召回、可选 `/systemone` 精排、3 工具 MCP 与 Hook） |
| `mcpclient` / `hooks` / `internal/inspect` | 多源外部 MCP 客户端与 Deferred MCP Proxy；生命周期有序 Hook；只读 SQLite WAL 会话观测与 CapGate 调用链关联 |
| `resources` / `workspace` / `tui` / `trace` / `transcript` | 项目指令与技能发现、会话工作区封装、Bubble Tea 前端、调用追踪与会话导出 |

---

## License

本项目采用 **MIT License** 开源，详见 [LICENSE](LICENSE)。
