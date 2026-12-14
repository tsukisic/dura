# Dura

Dura 是一个用 Go 编写的可恢复 Agent 运行时与本机常驻守护进程，以单一可执行文件提供终端交互（`dura`）、常驻单写者守护进程（`durad`）和标准 ACP v1/v2 服务端（`dura-acp`）三种入口。

核心能力覆盖五层：
1. **Durable 会话与崩溃恢复**：统一使用 SQLite WAL 持久化任务树、工具意图与回执；受控文件写入/编辑前保存原内容，崩溃后先做 SHA-256 校验再还原重放，异常时冻结日志保留现场。
2. **树形子代理编排**：在单一 SQLite WAL 库中以多 Conversation 共享事务结算并按稳定轮次键去重，支持 `explorer`（只读）与 `worker`（继承执行策略与写租约）角色，经三交接窗口 `SIGKILL` 强杀验证复用、续跑与单次写回。
3. **常驻守护与多端 ACP**：`durad` 统一持有会话与记忆单写者锁（`durad.lock` / `memory-writer.lock`），通过 `OwnerHandle` 单消费接管、崩溃监督器、确定性幂等 Event Queue / Timer，以及 `acp.sock` 为 T3 Code、CLI 等多客户端并发提供标准 ACP v1/v2 会话、模型、审批与模式切换。
4. **分层沙箱与统一权限治理**：跨 CLI / `dura-acp` / `durad` 共用 `internal/policy`，将 `sandboxMode`（`workspace-write` / `read-only` / `danger-full-access`）、`networkAccess` 与子代理权限三维正交拆分，支持 macOS Seatbelt、Linux `bwrap` 隔离（Seatbelt 联网模式仅放行 IP 流量并阻断本机 Unix Socket 提权），内置高危 Bash 拦截、Deferred MCP Proxy 与顺序执行 Hook。
5. **跨会话长期记忆**：基于两阶段 Markdown 整理（单会话归档 → 薄核总览与主题卡分节画板原子演进）与轻量分类器（Jev）增量主题卡路由，经 `dura mcp`（3 工具：`memory_add` / `memory_context` / `memory_recall`）和 `dura hook` 向 Codex、Antigravity、Pi 与 Dura 自身提供按需注入与 Markdown 召回。

---

## 安装与多入口软链

在 macOS / Linux 上使用 Go 1.27.5 或更新版本构建。启用 `grep` / `find` 工具时需 `PATH` 中有 `rg` 与 `fd`（或 `fdfind`）。

```sh
bin="$HOME/.local/bin"
mkdir -p "$bin" &&
  go build -o "$bin/dura" ./cmd/dura &&
  ln -sfn dura "$bin/durad" &&
  ln -sfn dura "$bin/dura-acp"
```

| 入口名 | 等价子命令 | 职责 |
| --- | --- | --- |
| `dura` | 默认入口 | 终端 TUI（Bubble Tea）、无头文本/JSON 模式、子代理/记忆/Hook/MCP 子命令 |
| `durad` | `dura daemon` / `dura durad` | 本机常驻守护进程（`run` / `status` / `logs` / `approve`） |
| `dura-acp` | `dura acp` | 标准 ACP v1/v2（NDJSON-RPC 2.0 over stdio），统一代理至运行中的 `durad` `acp.sock`（未启动 `durad` 时显式报错） |

---

## 快速开始

### 1. 连接模型端点与常用终端命令

```sh
# 发现网关 /v1/models 并写入 ~/.dura/models.json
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

常用 TUI 命令：`/model` 切模型、`Ctrl+T` 调思考档位、`/effort` 查看档位、`/mode` 查看或热切执行策略（`read-only|workspace-write|danger-full-access`、`net=on|off`、`agents=on|off`）、`/rewind [n|list|<entry_id>]` 无损回退 SQLite 投影树分支、`/trust` 管理项目信任、`/compact` 压缩上下文、`/session` 查用量与费用、`/resume` 跨项目切会话、`/hotkeys` 看完整快捷键。

### 2. 配置执行沙箱与正交权限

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
- 高危 Bash 拦截在 `codingtools` 解码边界生效，覆盖宿主机与沙箱模式、主代理与 `worker` 子代理。
- 旧版 `sandboxBackend`、`sandboxImage` 配置项和对应 CLI 参数已退役。旧 `daemon.db` 如含镜像列，启动会明确拒绝该库，请使用新的守护进程状态库。
- 会话 SQLite schema 已升级至 v9：打开 v8 等旧版会话库会返回 `ErrUnsupportedSchema`，不做自动迁移；切换前请备份旧数据，并用新目录/新库运行。
- 命令行可按次覆盖：`--sandbox`、`--network-access`、`--tools`、`--exclude-tools`、`--mcp-config`、`--hooks-config`、`--trust yes|no`。
- **外部 MCP 延迟代理（Deferred MCP Proxy）**：按命名 MCP server 独立评估阈值（默认单 server `<= 8` 个工具且总 Schema `<= 8 KiB` 时保持直出 Eager；任一超限则整组折叠到固定的 `mcp_tool_search` 与 `mcp_tool_call` 元工具，并在系统提示中注入仅含 server 与工具裸名的静态 `<deferred_mcp_tools>` 目录以维持 Prompt Cache 与工具指纹稳定）。`read-only` 模式下仅索引并允许只读延迟工具，无可用只读工具时不暴露这两个元工具。生命周期 Hook 边界显式位于外层 `mcp_tool_call`（参数携带 `{"server","tool","arguments"}`），不对内层 `<server>__<tool>` 重复触发。

### 3. 启动常驻守护进程 `durad` 与接入 ACP 客户端

```sh
# 启动常驻守护进程（默认数据目录：macOS 为 ~/Library/Application Support/dura，可用 DURA_DATA_DIR 或 --data-dir 覆盖）
durad

# 查看状态、日志与人工恢复审批
durad status
durad status --json
durad logs
durad approve <session.db> --action ack-interrupted|unfreeze|retry
```

`durad` 在数据目录维护 `durad.lock`、`memory-writer.lock`、`durad.sock`、`acp.sock`、`daemon.db`、`memory.db` 与 `config.json`。在 T3 Code 等支持本地 ACP Provider 的客户端中将命令路径指向 `~/.local/bin/dura-acp` 即可自动连接 `durad`，共享模型目录（`~/.dura/models.json`）、`thought_level` 与 `workspace-write` / `read-only` / `danger-full-access` 模式切换。

`dura-acp` 在 `session/new`、`session/load`、`session/resume`、`session/fork` 后通过标准 `available_commands_update` 宣告并在 `session/prompt` 内拦截 8 个内置斜杠命令（未识别的 `/` 前缀如文件路径自动回落到常规模型对话）：

- `/mode [read-only|workspace-write|danger-full-access] [net=on|off] [agents=on|off]`：查看当前策略或走两阶段持久化流水线热切换并推送模式/配置更新。
- `/loop <@every <dur>|@daily [HH:MM]> <prompt>` | `/loop list` | `/loop delete <id>`：增删查 `durad` 周期调度任务（自动继承当前会话 `cwd`、模式与模型）。
- `/daemon [status|jobs|approve <session_id> [retry|resume]]`：查看守护进程运行态与待审批任务，或直接解冻/重试 `needs_attention` 会话。
- `/btw <question>`：基于近期对话只读快照发起单轮无工具旁路问答，不落盘、不修改会话历史。
- `/context`：零模型调用输出会话元数据、三维策略、投影树条目、工具目录（内建 / Eager MCP / Deferred MCP）与上下文估算。
- `/recall <query>`：以最小只读权限（仅 `memory_recall` / `memory_context`，最多 5 步、45s 超时、4,000 字节 UTF-8 上限）召回长期记忆并以 `<dura-memory>` 注入当前上下文。
- `/rewind [n|list|<entry_id>]`：纯 SQLite 投影树非破坏性分支回退/跳转，保留历史分支且不回滚工作区文件。
- `/compact [instructions]`：以前后台统一压缩流水线把较早历史折叠为摘要并保留最近 4 条消息；执行期间以 `compaction_update` 推送 `in_progress` → `completed`（含 `summary`）/ `failed` / `cancelled`。

ACP 侧另外三类增量更新：`session/fork` 从已打开或已落盘会话的活动分支复制出全新会话（源会话只读不落锁，新会话立即可 `session/prompt`）；`usage_update` 在已知金额时附带会话累计 `cost: {amount, currency: "USD"}`（费用未知时不填，绝不报 0）；`tool_call`/`tool_call_update` 携带绝对路径 `locations`（可选 1-based 行号），成功 `edit`/`write` 追加 `diff` 内容块（`oldText` 为 `nil` 表示新建文件，超过 256 KiB 自动省略）。

**ACP v2（协议协商，v1 自动回退）**：`initialize` 按 `min(max(protocolVersion, 1), 2)` 协商。声明 `protocolVersion: 2`（或更高）的客户端拿到 v2 形态：`info`（而非 `agentInfo`）与 `capabilities.session.*` presence object；`session/new`、`session/fork`、`session/resume` 内联 `configOptions`（字段名 `configId`）与 `availableCommands`，不再返回 v1 `modes`/`models`；`session/load` 与 `session/set_mode` 返回 `method not found`，改用 `session/resume`（`replayFrom: {type: "start"}` 回放历史后发 `replay_complete`）与 `session/set_config_option`。省略版本号或声明 `1` 的连接行为与 v1 完全一致。

**交互式审批、提问与计划**：`session/set_config_option` 的 `approval` 选择 `auto` / `ask`；`ask` 下每次写操作先经 `session/request_permission` 等客户端放行（v2 包成 `subject: {type: "tool_call"}`，任何非明确授权都按拒绝处理）。模型调用 `ask_user` 工具时通过 `elicitation/create`（`mode: "form"`）请求结构化表单，只接受 flat 标量 schema。模型调用 `update_plan` 时推送计划：v1 为 `plan`，v2 为 `plan_update` / `plan_removed`。等待用户期间 v2 会先把前台状态切到 `requires_action`，答复后回到 `running`。

**v2 状态机与非阻塞 prompt**：`session/prompt` 立即返回 `{messageId}`，随后以 `user_message_chunk`（同 `messageId`）与 `state_update`（`running` → `idle`，携带 `stopReason` / `usage` / `error` 与始终存在的 `background` 数组）报告轮次；`tool_call` 一律以 `tool_call_update` 发布。前台轮进行中再次 `session/prompt` 不会被拒绝，而是排队为独立 generation 续跑，绝不回退已完成的回答。子代理通过 `subagent_update`（`running` / `idle` + `stopReason`）宣告，并同步出现在 `state_update.background`；即使前台已 `idle`，后台子代理结束时仍会实时推送。

### 会话观测

`dura inspect` 读取单个 `*.sqlite` 会话库，可以在 durad 持有写锁时生成报告。HTML 和 JSON 记录会话拓扑、轮次、工具结果和门禁状态。需要模型、工具和审批的毫秒级耗时时，先打开执行 trace。直接使用 CLI 时传入 `--trace-file /path/to/trace.jsonl`，通过 ACP 使用 durad 时设置 Dura 家目录下 `settings.json` 的 `traceFile`。

```bash
dura inspect --trace /path/to/trace.jsonl /path/to/session.sqlite
dura inspect --json --trace /path/to/trace.jsonl /path/to/session.sqlite
dura inspect --trace /path/to/trace.jsonl --capgate-url http://127.0.0.1:8090 \
  --capgate-project my-project --out /path/to/report.html /path/to/session.sqlite
```

HTML 默认落在会话库旁，已有文件保留，可用 `--out -` 输出到 stdout。`--trace` 默认读取 `DURA_TRACE_FILE` 环境变量。通过 `CAPGATE_ADMIN_TOKEN` 提供管理员凭证，报告用 trace ID 查询 CapGate，再用响应头 `X-Request-Id` 对应到具体的网关记录。报告包含会话和工具输出，请按对应数据的权限分享。

### 4. 跨会话记忆、Hook 与 MCP 服务端

```sh
# CLI 操作长期记忆
dura memory add --kind decision --title "端口约定" "本机测试网关固定监听 8080"
dura memory recall "durad.sock 权限拒绝"
dura memory context
dura memory recall --target topics/example.md
dura memory consolidate --scan-sessions

# 暴露 3 个纯记忆 MCP 工具（stdio JSON-RPC 2.0）
# memory_add / memory_context / memory_recall
dura mcp

# 供 Codex / Antigravity 等宿主调用的生命周期 Hook
dura hook <host> ...
```

---

## 嵌入 Go SDK 与独立 Durable 引擎

### 嵌入对话与 TUI

第三方 Go 应用可导入 `github.com/tsukisic/dura/durablesession` 与 `github.com/tsukisic/dura/tui`，统一实现 `sdk.Conversation`：

```go
sess, err := durablesession.Open(ctx, "/path/to/session.sqlite", cfg)
if err != nil {
    return err
}
defer sess.Close()
return tui.Run(ctx, sess, os.Stdin, os.Stdout, nil)
```

取消传给 `PromptMessage` 的 `ctx` 会挂起当前工作；调用 `Resume` 或下一次提问时自动续跑；需显式终止当前回合时调用 `Abort` / `AbortPending`。

### 独立 Durable 任务运行时

仅需可恢复工作流编排时，可直接导入 `github.com/tsukisic/dura/durable`：

- 任务由名称、版本与阶段函数组成，可在同一 SQLite 事务内更新文档、创建子任务、等待信号或定时器并提交下一阶段。
- `TaskContext.Tool` 在执行外部工具前持久化意图、返回后落盘回执；崩溃发生在两者之间时，safe 工具携带同一意图 ID 重放，unsafe 工具向调用方显式报告结果未知。
- `durable.Open(path)` 落盘到 SQLite，`durable.OpenMemory()` 创建独立内存库用于测试。

```sh
go test -race -count=1 ./...
```

---

## 包地图

| 路径 | 职责 |
| --- | --- |
| `cmd/dura` | 单一二进制入口，按可执行文件名分发 `dura` / `durad` / `dura-acp` |
| `internal/cli` | CLI 参数解析、TUI 启动、ACP stdio 代理（`acp_proxy.go`）、守护进程与记忆子命令分发 |
| `internal/policy` | 跨 CLI / `dura-acp` / `durad` 统一的权限快照、`settings.json` 分层合并与项目信任天花板 |
| `agent` | 通用 Agent 循环、消息/块契约、事件流与重试接口 |
| `durable` | 独立 SQLite WAL 持久化任务调度器、意图/回执、信号、定时器与单消费接管 |
| `durablesession` | 基于 `durable` 的可恢复会话内核、摘要压缩、挂起续跑与只读快照投影 |
| `filejournal` | 受控文件写入/编辑前置日志、SHA-256 校验、崩溃回滚重放与现场冻结 |
| `codingtools` | 内建编码工具、macOS Seatbelt / Linux `bwrap` 沙箱与高危 Bash 拦截（`bash_guard.go`） |
| `orchestrate` | 树形子代理编排、`explorer` / `worker` 角色定义、写租约与多窗口 `SIGKILL` 恢复 |
| `daemon` | `durad` 单写者守护进程、多连接 ACP 会话注册表、崩溃监督器、幂等 Event Queue / Scheduler 与安全检查 |
| `acp` | 标准 ACP v1/v2（NDJSON-RPC 2.0）协议协商服务端、双向交互审批、流式事件映射与会话生命周期管理 |
| `memory` | 跨会话长期记忆引擎（两阶段 Markdown 整理、薄核与主题卡分节画板、Jev 全量打分增量路由、Markdown 检索重排、3 工具 MCP 服务与 Hook 适配器） |
| `mcpclient` | 多源外部 MCP 客户端管理（Streamable HTTP / stdio）、Deferred MCP Proxy 与工具路由 |
| `hooks` | 工具调用前后生命周期 Hook、策略阻断与乱序完成后的有序回调 |
| `provider` | OpenAI Responses / Chat Completions 协议适配与 `models.json` 目录发现 |
| `internal/inspect` | 只读 SQLite WAL 会话快照导出（HTML/JSON）与 CapGate `X-Request-Id` 调用链关联 |
| `resources` / `workspace` / `tui` / `trace` / `transcript` | 项目指令与技能发现、会话工作区封装、Bubble Tea 前端、调用追踪与导出 |

交互与会话行为早期参考 [Pi 源码](https://github.com/earendil-works/pi/tree/d4d188646c6bbd5d103238cbd05f1e5c01feb9e4)。
