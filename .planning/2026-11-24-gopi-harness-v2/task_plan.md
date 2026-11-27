---
plan: 2026-11-24-gopi-harness-v2
created: 2026-11-24
---

# Task Plan: gopi-harness-v2 (Plan C)

## Goal
以“简历级往上、绝不搞复杂或无用抽象”为原则，按方案 C 交付控制面与执行面解耦的轻量 Go Agent Harness：**标准外部契约与五维身份 → 可插拔执行后端 + 容器沙箱与二维 `Contained` 恢复（含 `SIGKILL` 故障注入）+ 两档阶段态权限收敛 → 执行侧运行时观测 → 最外层薄多实例编排底座与最小只读 Fork-Join 拓扑**，为未来 Workflow / `/swarm` 留齐低成本敞口而不写死窄抽象。

## Scope and Constraints
- **In scope**:
  - **阶段 0（基线锁定）**：按方案 C 更新计划文档，按显式路径将上一轮重构工作树提交为干净基线 commit。
  - **阶段 1（标准外部契约与五维身份）**：在 `agent` 定义小型不可变请求身份（`TraceID` / `AgentID` / `ParentAgentID` / `ToolCallID` / `IntentID` + 按请求解析凭据钩子）；`provider.Client.Stream` 透传追踪头与动态委托 token（不污染 `ModelRouteVersion`/`DurableProviderVersion`，过期不回退配置密钥，脱敏覆盖错误回显，禁重定向）；新增极简 `mcpclient/`（仅依赖 `agent`）并通过本地 mock 契约测试（真实 `gateway` 联调暂挂起）。
  - **阶段 2（可插拔执行后端 + 沙箱 `Contained` 恢复 + 垂直权限 + `SIGKILL` 故障注入）**：抽极简执行后端接口，统一收口 `codingtools` 文件工具与 `bash`（堵死 `resolvePath`/symlink 逃逸），提供受限宿主后端与 Docker 无网临时容器后端（`--network=none`/`--read-only`/`--cap-drop=ALL`/资源限额/`IntentID` 派生容器名）；落地两档阶段态能力收敛（`readonly` / `execute`）；实现可实例化 `WorkspaceHandle`（`ReadOnly` / 独立 `PrivateCopy` + 不可变快照 + 导出 Unified Diff）；扩展 `durable` schema v6 → v7（零内部依赖）实现 `ReplaySafe / Contained / External` 与遇 `Contained` 整轮串行降级；落地真实子进程 5 窗口 `SIGKILL` 故障注入（`bash` 先通再扩到写工具）。
  - **阶段 3（执行侧运行时观测）**：host 注入的可选白名单 JSONL `trace` recorder（原生带 `agent_id` / `parent_agent_id`，记录状态机跃迁、journal 恢复处置、容器耗时/退出码/强杀原因与编排边，SQLite receipt 为唯一结算真源）与只读 `gopi trace` 查看命令。
  - **阶段 4（最外层通用多实例编排底座 + 最小只读 Fork-Join + 验收数据）**：在最顶层建薄编排底座（`orchestrate/`：按规格创建 `session` 或 `durablesession` 自治实例、注入两档能力集与 `WorkspaceHandle`、覆盖父 `IntentID`、Host 共享有界并发信号量、三态级联取消），首版仅在其上挂 1 个最小只读 Fork-Join 工具（默认 `ReplayUnsafe`、深度 1、结构化截断结果）并接入 `gopi trace` 产出多代理 DAG 与 `-race` 零泄漏验证；采集全部实测数据落盘 `progress.md`。
- **Out of scope（显式挂起或坚决不做，防 Scope 膨胀）**:
  - **显式挂起（留好敞口，v3 再做）**：`/gateway` 实机联调（`/Users/boobyyang/project/gateway` 仍在规划期）、Workflow 编排、`/swarm` 黑板 Actor、多写者 worktree 自动合并、受控联网白名单代理（若开网必须降级 `External`）。
  - **坚决不做**：K8s/OpenSandbox/warm 长驻容器池、Code Mode 去 Bash、手写 eBPF/syscall 拦截、共享 checkout 原地自动回滚、通用 MCP 断线重连全规范、独立 trace 数据库、每轮 Git 备份/RSI、与项目一重叠的流量/TTFT/Prompt Cache/RAG 观测指标。
- **Constraints（硬红线）**:
  - **反过度工程红线**：只在确有两个真实实现处抽接口（如受限宿主后端 vs Docker 容器后端，`session` vs `durablesession`），不造工厂套工厂、插件注册中心或闲置配置项。
  - **包依赖红线**（每阶段强制 `go list -buildvcs=false` 校验）：
    - `agent`、`durable`、`resources`：0 仓内依赖。
    - `codingtools`、`provider`、`sdk`、`transcript`、`mcpclient`：仓内直接依赖仅允许 `agent`。
    - `durablesession`、`examples/durabletool`：`.Deps` 闭包排除 `gopi/session`。
    - `tui`、`internal/tui`、`internal/preferences`：`.Deps` 闭包排除 `gopi/session`、`gopi/durable`、`gopi/durablesession`、`gopi/sdk/durabletool`、`modernc.org/sqlite`。
  - **体量预算**：将 **1,500–2,200 行新增非测试 Go 代码**作为裁剪预算上限；超预算优先裁边缘项，不破坏边界清晰度。
  - **安全与兼容红线**：
    - `Contained` 降级为 `External` 仅作用于新调用，禁止 reopen 时静默降级既有持久化 `Contained` intent；
    - 委托凭据失败/过期禁止静默回退到配置 API key；
    - 保留既有宿主机模式与 schema v6 历史库兼容。

## Phases

### 阶段 0：基线锁定
- [x] 更新 `task_plan.md` / `findings.md` 为方案 C（清零全部阻塞项、修正仓库路径为 `/Users/boobyyang/project/gopi`），验证方式是计划内容完整一致
- [x] 按显式路径提交上一轮已完成重构基线（排除 `.planning/2026-11-24-gopi-harness-v2/`），验证方式是 commit `4f9c11e` 成功且 `TMPDIR=/tmp go test -buildvcs=false -count=1 ./...` 全绿
- **Status:** complete

### 阶段 1：标准外部契约与五维身份（通用插口，mock 验通）
- [x] 在 `agent` 定义不可变请求身份上下文（`TraceID`、`AgentID`、`ParentAgentID`、`ToolCallID`、`IntentID` 及按请求解析凭据钩子），在 `durablesession/tools.go` 与 `durablesession/tool_tasks.go` 桥接 `block.ID` 与 `intent.ID` 并保持 reopen 后 `TraceID` 连续，验证方式是单元测试覆盖普通工具、可恢复工具、子身份覆盖与 reopen 连续性
- [x] 更新 `provider.Client.Stream` 及脱敏/禁重定向边界，透传 `X-Trace-Id`、`X-Agent-Id`、`X-Parent-Agent-Id`、`X-Tool-Call-Id` 与按请求解析的委托 token（不污染 `ModelRouteVersion`/`DurableProviderVersion`、过期不回退主密钥、错误正文脱敏、禁重定向），验证方式是单元测试覆盖全部安全边界与版本稳定性
- [x] 新增极简 `mcpclient/` 包（仅依赖 `agent`、禁重定向、限响应大小与超时），实现 `initialize → notifications/initialized → tools/list → tools/call`（协议版本协商、可选会话头、分页、JSON/SSE 响应、RPC 错误与 `isError`），仅受信白名单只读工具开放 `ReplaySafe`，其余保持 `External` 并透传 `IntentID` 作 `X-Idempotency-Key`，验证方式是本地 mock 契约测试与依赖红线校验全绿（真实 `gateway` 联调标为挂起）
- **Status:** complete

### 阶段 2：可插拔执行后端 + 沙箱 `Contained` 恢复 + 垂直权限 + 故障注入
- [x] 扩展 `durable` 普通工具 journal（schema v6 → v7 新增 `snapshot_ref` 与不透明 prepare/recover/cleanup 回调，保持 `durable` 零内部依赖与 `DurableTool` 独立），验证方式是带 pending safe/unsafe 与终态 receipt 的 v1/v2/v4/v5/v6 旧库迁移回归测试全绿
- [x] 在 `codingtools` 抽出极简执行后端接口（统一收口文件工具与 `bash`，消除 `resolvePath` 绝对路径/`~`/`..`/symlink 逃逸）并落地两档阶段态能力集（`readonly` / `execute`），同时实现受限宿主后端，验证方式是全量逃逸测试与阶段能力集边界测试通过
- [x] 新增 `sandbox/` 包：实现可实例化 `WorkspaceHandle`（`ReadOnly` 视图 / 独立 `PrivateCopy` + 不可变 SHA-256 快照 + 原子目录切换 + 导出 Unified Diff，快照/SQLite/trace 位于挂载外）与 Docker 临时无网容器后端（`--network=none`/`--read-only`/`--cap-drop=ALL`/资源限额/`IntentID` 派生稳定容器名、重开先确认旧容器退出否则冻结工作区），并落地四证据齐备触发 `Contained` 与遇 `Contained` 整轮 `ToolExecutionSequential`，验证方式是真实 Docker 容器与边界/串行测试全绿
- [x] 落地真实子进程 + 阶段屏障 `SIGKILL` 故障注入套件，覆盖 5 个崩溃窗口、外部 webhook 仅收到 1 次、快照损坏/daemon 离线冻结与用户原 checkout 无污染，验证方式是 `go test -race ./sandbox` 真实 `SIGKILL` 套件全绿
- **Status:** complete

### 阶段 3：执行侧运行时观测（`trace` + `gopi trace`）
- [x] 新增可选白名单 JSONL `trace` recorder（由 host 注入，预留 `agent_id` / `parent_agent_id`，仅记 ID、状态机阶段、journal 恢复处置、容器耗时/退出码/强杀原因与编排边，绝不落盘凭据或正文）及只读 `gopi trace` CLI 命令，验证方式是白名单脱敏测试、崩溃丢末行容错与 `gopi trace` CLI 测试全绿
- **Status:** complete

### 阶段 4：最外层薄多实例编排底座 + 最小拓扑 + 验收数据
- [x] 新增最顶层 `orchestrate/` 包（不污染 `durablesession` 对 `session` 的零依赖）：实现轻量自治实例工厂（引擎可选 `session`/`durablesession`，可注入两档能力集与 `WorkspaceHandle`，强制宿主权限交集与覆盖父 `IntentID`）、Host 共享有界并发池与三态级联取消（排队/SSE/容器），验证方式是引擎双选、权限上限与 `-race` 取消零泄漏测试通过
- [x] 在 `orchestrate/` 上装配 1 个最小只读 Fork-Join 工具（复用 `readonly` 能力集、默认 `ReplayUnsafe`、深度 1、结构化截断结果）并接入 `gopi trace` 渲染多代理 DAG，验证方式是 3 任务“2 完 1 运行中中断父会话”恢复测试、三态级联取消与 DAG trace 输出通过
- [x] 完成全量验收与简历实测数据采集：4 条依赖红线、全量 `go test -count=1 ./...` 与核心包 `-race`、恢复/回滚/容器耗时/取消止损延迟/新增非测试 LOC 统计全部如实写入 `progress.md`
- **Status:** complete

## Decisions
| Decision | Rationale |
|---|---|
| 采纳 **方案 C**（标准契约 → 可插拔沙箱/`Contained`/垂直权限 → 执行观测 → 最外层薄编排+最小 Fork-Join） | 合并了单实例安全解耦与自治多实例敞口：不把多代理写死成狭窄的进程内子代理，又完整交付简历所需的全部实测证据；Workflow / `/swarm` 明确挂起。 |
| 严守“**简历级往上，零无用抽象**” | 只在确实存在双实现处抽极简接口（受限宿主 vs Docker 容器；`session` vs `durablesession` 复用既有 `sdk.Conversation`），拒绝工厂套工厂和闲置扩展点。 |
| 工作区交付方式拍板为**私有托管工作副本 + 导出 Unified Diff** | akane 已确认：确保单写者所有权使 `Contained` 完整闭环成立，不误伤原 checkout 未保存改动，且作为一等交付工作流。 |
| `gateway` 实机联调先挂起，阶段 1 用本地 mock 验通标准契约 | akane 已确认 `/Users/boobyyang/project/gateway` 仍在规划期未进入实现；GoPi 保持通用 Harness，留标准追踪头/委托凭据/MCP 接口。 |
| 两档阶段态工具收敛（`readonly` / `execute`）取代复杂审批规则 | `readonly` 物理不暴露写工具/`bash`，`execute` 在无网容器私有副本内零审批跑完导出 diff，外部写入靠网关令牌+幂等键；同时直接复用作多实例权限模板。 |
| `Contained` 落点选 **方案 A（扩展 `durable` schema v6 → v7，零内部依赖）**，遇 `Contained` 整轮降级 `ToolExecutionSequential` | 复用现有 `runTool` 三段式与整轮串行机制，避免复制第二套状态机；承诺口径为“从同一已验证基线重新执行，工作区仅保留一次尝试的效果”。 |
| 最外层编排允许按规格选 `session` 或 `durablesession` 与注入工作区句柄，首版仅装 1 个只读 Fork-Join（默认 `ReplayUnsafe`） | 不把引擎和只读权限写死在底层架构，同时首版受预算与安全策略收口到只读，避免并发多写合并复杂度。 |

## Remaining Risks
- **P0 · 宿主文件工具逃逸风险**：[codingtools/tools.go:125](file:///Users/boobyyang/project/gopi/codingtools/tools.go#L125) 现有 `resolvePath` 允许绝对路径、`~` 与相对上跳；必须让全部文件工具与 `bash` 统一走受限后端并防 symlink 逃逸。
- **P0 · `SIGKILL` 后容器孤儿写者**：重开回滚前必须按持久化 `IntentID` 派生名确认旧容器已退出，Docker daemon 不可达时冻结工作区。
- **P0 · 凭据与幂等键误用**：子实例必须覆盖父 `IntentID`；委托 token 过期禁止回退配置 API key；错误脱敏覆盖动态 token 回显。
- **P1 · 本机 Docker daemon 状态与跨平台差异**：需核查本机 Docker daemon 是否已启动，仅对实际实测过的平台声明容器验证通过。
- **P1 · 裁剪预算约束（1,500–2,200 新增非测试 LOC）**：每阶段完成后统计增量 LOC，避免过度封装导致代码膨胀。
