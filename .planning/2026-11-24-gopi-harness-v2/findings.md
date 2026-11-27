# Findings

只记需求、证据、发现、开放问题和资源。技术决策写在 `task_plan.md` 的 Decisions 表里，不在这里重复。

## Requirements
- **双项目简历定位（边界零重叠、端到端咬合）**：
  - 项目一 `gateway`（`/Users/boobyyang/project/gateway`，当前仍在规划期）：跨协议流式网关（Chat ↔ Responses）、EdDSA 委托令牌 + 分布式准入/异步结算、无状态 Streamable HTTP `/mcp` Agentic RAG、**流量与知识侧观测**（TTFT/TPOT/成本/Cache/RAG 漏斗）。
  - 项目二 `gopi`（本仓 `/Users/boobyyang/project/gopi`，客户端/运行时）：轻量 Go Agent Harness——(1) 标准追踪头/委托凭据/`/mcp` 插口，(2) 控制面在容器外 + 可插拔执行后端 + 两档阶段态垂直权限 + 私有托管工作副本/Diff 闭环 + `Contained` 崩溃恢复与 `SIGKILL` 故障注入，(3) 白名单 JSONL 执行观测与 `gopi trace`，(4) 最外层通用薄多实例编排底座 + 最小只读 Fork-Join 拓扑（Workflow / `/swarm` 留敞口挂起）。
- **开发哲学**：简历级往上、大道至简、拒绝复杂或无用抽象、不破坏上一轮重构建立的全部包依赖红线。

## Evidence and Discoveries
- **仓库基线核查（2026-11-25，`/Users/boobyyang/project/gopi`）**：
  - 上一轮重构基线全量测试 `TMPDIR=/tmp go test -buildvcs=false -count=1 ./...` 全绿，全仓非测试 Go 代码约 **30,461 行**（待按显式路径提交为基线 commit）。
  - `session` 与 `durablesession` 已在 [workspace/workspace.go](file:///Users/boobyyang/project/gopi/workspace/workspace.go#L22-L149) 统一于 `sdk.Config` + `sdk.Conversation`；`durablesession` 已原生具备 `ToolControl{Terminate: true}`（[sdk/durabletool/tool.go](file:///Users/boobyyang/project/gopi/sdk/durabletool/tool.go#L108-L111)）、`ToolPark{Signals, Until}`、`SetModel` 平滑切换与 `Fork`，天然支持未来扩展 `/swarm` 而无需改造底层内核。
- **关键源码审计锚点（含 GPT-6.2-Astra 咨询结论）**：
  - **工具 journal 与两套执行状态机**：普通工具走 [durable/tools.go](file:///Users/boobyyang/project/gopi/durable/tools.go#L151) `runTool`（SQLite schema v6，[durable/runtime.go](file:///Users/boobyyang/project/gopi/durable/runtime.go#L356)）；可恢复工具 `DurableTool` 走独立状态机（[durablesession/tool_tasks.go](file:///Users/boobyyang/project/gopi/durablesession/tool_tasks.go#L96)）。
  - **身份桥接点**：普通工具在 [durablesession/tools.go](file:///Users/boobyyang/project/gopi/durablesession/tools.go#L249) 同时持有 `block.ID` 与 `intent.ID`；可恢复工具在 [durablesession/tool_tasks.go](file:///Users/boobyyang/project/gopi/durablesession/tool_tasks.go#L214) 已有 `ToolInvocation.IntentID`；发包统一经过 [provider/provider.go](file:///Users/boobyyang/project/gopi/provider/provider.go#L173) `Client.Stream`；CLI 脱敏与路由位于 [internal/cli/models.go](file:///Users/boobyyang/project/gopi/internal/cli/models.go#L264)。
  - **宿主逃逸与大输出产物**：[codingtools/tools.go](file:///Users/boobyyang/project/gopi/codingtools/tools.go#L125) `resolvePath` 接受绝对路径、`~` 与相对上跳；[codingtools/bash.go](file:///Users/boobyyang/project/gopi/codingtools/bash.go#L209) 截断输出落盘宿主临时目录；[internal/tui/bash.go](file:///Users/boobyyang/project/gopi/internal/tui/bash.go#L66) TUI 手工 `!` bash 走独立入口。
  - **整轮串行机制**：[agent/tool_batch.go](file:///Users/boobyyang/project/gopi/agent/tool_batch.go#L29)、[durablesession/phases.go](file:///Users/boobyyang/project/gopi/durablesession/phases.go#L230) 与 [durablesession/tool_round.go](file:///Users/boobyyang/project/gopi/durablesession/tool_round.go#L35) 已支持整轮降级为 `ToolExecutionSequential`。
  - **观测能力边界**：[durable/commits.go](file:///Users/boobyyang/project/gopi/durable/commits.go#L89) `ObserveCommits` 无法区分“复用旧 receipt”还是“回滚重跑”，须由 host 注入可选白名单 JSONL recorder 落执行轨迹。

### 二维副作用模型与恢复矩阵

| 处置类型 | 典型工具 | 成立前提（运行时证据） | 缺回执崩溃恢复策略 |
| --- | --- | --- | --- |
| **`ReplaySafe`** | `read`/`grep`/`find`/`ls`；受信白名单只读 MCP 工具 | 工具声明无副作用 | 以原 `IntentID` 和原参数直接重跑 |
| **`Contained`** | 无网容器内私有副本的 `bash`、`write`、`edit` | **四证据齐备**：(a) `--network=none`；(b) 单写者私有托管副本；(c) 挂载外不可变基线快照有效；(d) 恢复前已确认旧容器退出 | 确认旧容器退出 → 从原快照还原新目录并原子切指针 → 原 `IntentID`/参数重跑（保证工作区仅保留一次尝试效果） |
| **`External` (`ReplayUnsafe`)** | MCP `save`、外部 HTTP、共享 checkout 原地写入、开网容器、Fork-Join 批次 | 副作用越出容器、不可可靠回滚或涉及外部计费 | 绝不自动重放；透传 `IntentID` 作幂等键；缺回执落中断态交模型/人工决策 |

### `Contained` 崩溃窗口对照（方案 A：schema v6 → v7）

| 崩溃窗口 | 恢复语义 |
| --- | --- |
| 1. 快照发布后，intent 未提交 | SQLite 无引用时允许回收孤儿快照，不启动工具 |
| 2. intent 已提交，执行前或执行中 | 确认旧容器退出 → 校验快照引用 → 还原工作副本 → 原 `IntentID`/参数执行 |
| 3. 回滚途中再次崩溃 | 保留原 intent 与不可变快照，下次重头恢复；快照损坏或 daemon 不可达时冻结工作区 |
| 4. 执行完成，receipt 未提交 | 仍确认旧容器退出并从原快照恢复后重跑，绝不把脏目录拍成新基线 |
| 5. receipt 已提交，父轮未推进 | 直接返回原 receipt，不回滚也不重跑；可回收快照 |
| 6. 活进程取消/中止（`ctx` cancel） | 停止容器并恢复基线后再释放工作区；恢复未完成保持待恢复态 |

## Open Questions
- 无当前阻塞项（私有托管副本、先提交重构基线、`gateway` 路径 `/Users/boobyyang/project/gateway` 且实机联调挂起、方案 C 与“简历级往上”口径均已由 akane 拍板）。
- **后续挂起项**：
  1. `gateway` 实现就绪后补齐 `/v1` 与 `/mcp` 实机联调核对。
  2. Workflow / `/swarm` 顶层编排拓扑在 v3 按需扩展。

## Resources
- **GPT-6.2-Astra 对抗式咨询线程**：[GPT-6.2-Astra architectural consultation on GoPi v2 4-step plan](t3-thread://v2/6c44253a-bcd6-423d-b570-0a2eb0f5c283/thread:delegated-task:command%3Amcp%3Acbfb4a45-e430-42b3-8129-2f317ccd977f%3Adelegate-task%3Aconsult-v2-4step-plan-astra-v1)
- **前序参考线程**：
  - [厘清 Pi 对比与 Durable 实现需求](t3-thread://v2/6c44253a-bcd6-423d-b570-0a2eb0f5c283/e3d61233-b40c-4ed0-b668-9064f980eea0)
  - [厘清 Gateway、沙箱恢复与执行观测的关系](t3-thread://v2/6c44253a-bcd6-423d-b570-0a2eb0f5c283/964133c5-f953-4145-846e-c2789198113e)
- **关键源码入口**：
  - Durable 账本与 schema：[durable/tools.go](file:///Users/boobyyang/project/gopi/durable/tools.go)、[durable/runtime.go](file:///Users/boobyyang/project/gopi/durable/runtime.go)、[durable/commits.go](file:///Users/boobyyang/project/gopi/durable/commits.go)
  - Durable 会话与工具任务：[durablesession/tools.go](file:///Users/boobyyang/project/gopi/durablesession/tools.go)、[durablesession/tool_round.go](file:///Users/boobyyang/project/gopi/durablesession/tool_round.go)、[durablesession/tool_tasks.go](file:///Users/boobyyang/project/gopi/durablesession/tool_tasks.go)、[durablesession/phases.go](file:///Users/boobyyang/project/gopi/durablesession/phases.go)
  - 双引擎统一层：[workspace/workspace.go](file:///Users/boobyyang/project/gopi/workspace/workspace.go)、[sdk/session.go](file:///Users/boobyyang/project/gopi/sdk/session.go)、[session/session.go](file:///Users/boobyyang/project/gopi/session/session.go)
  - 模型与工具边界：[agent/context.go](file:///Users/boobyyang/project/gopi/agent/context.go)、[agent/types.go](file:///Users/boobyyang/project/gopi/agent/types.go)、[provider/provider.go](file:///Users/boobyyang/project/gopi/provider/provider.go)、[codingtools/tools.go](file:///Users/boobyyang/project/gopi/codingtools/tools.go)、[internal/cli/models.go](file:///Users/boobyyang/project/gopi/internal/cli/models.go)
