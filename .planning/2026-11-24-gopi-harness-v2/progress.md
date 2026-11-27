# Progress

## Work Log
- `2026-11-24`：初始化 `gopi-harness-v2` 计划并完成 GPT-6.2-Astra 对抗式架构咨询。
- `2026-11-25`：按 akane 拍板的 **方案 C（解耦单实例底座 + 垂直权限收敛 + 顶层薄编排底座，“简历级往上、零无用抽象”）** 完成阶段 0 → 阶段 4 全部实现与验证：
  - **阶段 0**：按显式路径将上一轮重构基线提交为干净 commit `4f9c11e`。
  - **阶段 1**：落地 `agent/identity.go` 五维不可变身份与动态凭据钩子、`provider/provider.go` 追踪头/动态 token（失败关闭、脱敏、禁重定向）、`durablesession`/`session` 身份桥接与 reopen `TraceID` 连续性，以及极简 `mcpclient/`（本地 mock 验通，真实 `gateway` 实机联调挂起）。
  - **阶段 2**：落地 `durable` schema v6 → v7（幂等 `snapshot_ref` 迁移 + `ReplayContained` 六窗口恢复与禁静默降级）、`codingtools/backend.go`（可插拔 `Backend` + `os.Root` 逃逸防护 + `ModeReadOnly`/`ModeExecute` 两档收敛）与 `sandbox/`（`WorkspaceHandle` 私有副本/SHA-256 不可变快照/原子切换/故障冻结/`ExportDiff` + `DockerBackend` 临时无网容器 + 真实 5 窗口 `SIGKILL` 故障注入）。
  - **阶段 3**：落地零内部依赖 `trace/` 白名单 JSONL recorder（容忍崩溃截断尾行、原生带 `agent_id`/`parent_agent_id` 与 DAG 渲染）及只读 `gopi trace` 命令。
  - **阶段 4**：落地最顶层 `orchestrate/` 通用自治实例 `Pool`（双引擎 `session`/`durablesession` 可选、宿主能力上限交集、覆盖父 `IntentID`、有界并发、三态级联取消）与最小只读 Fork-Join 工具 `spawn_subagents`（默认 `ReplayUnsafe`、深度 1）。

## Files Changed
- **新增生产代码（10 文件）**：
  - [agent/identity.go](file:///Users/boobyyang/project/gopi/agent/identity.go)（75 行）
  - [mcpclient/client.go](file:///Users/boobyyang/project/gopi/mcpclient/client.go)（472 行）
  - [codingtools/backend.go](file:///Users/boobyyang/project/gopi/codingtools/backend.go)（580 行）
  - [sandbox/workspace.go](file:///Users/boobyyang/project/gopi/sandbox/workspace.go)（485 行）、[sandbox/docker.go](file:///Users/boobyyang/project/gopi/sandbox/docker.go)（302 行）、[sandbox/tools.go](file:///Users/boobyyang/project/gopi/sandbox/tools.go)（84 行）
  - [trace/recorder.go](file:///Users/boobyyang/project/gopi/trace/recorder.go)（239 行）、[internal/cli/trace.go](file:///Users/boobyyang/project/gopi/internal/cli/trace.go)（65 行）
  - [orchestrate/runtime.go](file:///Users/boobyyang/project/gopi/orchestrate/runtime.go)（314 行）、[orchestrate/forkjoin.go](file:///Users/boobyyang/project/gopi/orchestrate/forkjoin.go)（110 行）
- **修改生产代码（10 文件）**：
  - [provider/provider.go](file:///Users/boobyyang/project/gopi/provider/provider.go)（+85/-6）
  - [durable/runtime.go](file:///Users/boobyyang/project/gopi/durable/runtime.go)（+36/-4）、[durable/tools.go](file:///Users/boobyyang/project/gopi/durable/tools.go)（+95/-24）
  - [durablesession/state.go](file:///Users/boobyyang/project/gopi/durablesession/state.go)、[durablesession/session.go](file:///Users/boobyyang/project/gopi/durablesession/session.go)、[durablesession/phases.go](file:///Users/boobyyang/project/gopi/durablesession/phases.go)、[durablesession/tools.go](file:///Users/boobyyang/project/gopi/durablesession/tools.go)、[durablesession/tool_tasks.go](file:///Users/boobyyang/project/gopi/durablesession/tool_tasks.go)
  - [session/tools.go](file:///Users/boobyyang/project/gopi/session/tools.go)、[internal/cli/run.go](file:///Users/boobyyang/project/gopi/internal/cli/run.go)
- **新增/更新测试（8 文件）**：
  - [agent/identity_test.go](file:///Users/boobyyang/project/gopi/agent/identity_test.go)、[provider/identity_test.go](file:///Users/boobyyang/project/gopi/provider/identity_test.go)、[durablesession/identity_test.go](file:///Users/boobyyang/project/gopi/durablesession/identity_test.go)、[mcpclient/client_test.go](file:///Users/boobyyang/project/gopi/mcpclient/client_test.go)
  - [durable/contained_test.go](file:///Users/boobyyang/project/gopi/durable/contained_test.go)、[durable/schema_migration_test.go](file:///Users/boobyyang/project/gopi/durable/schema_migration_test.go)、[codingtools/backend_test.go](file:///Users/boobyyang/project/gopi/codingtools/backend_test.go)、[sandbox/sandbox_test.go](file:///Users/boobyyang/project/gopi/sandbox/sandbox_test.go)
  - [trace/recorder_test.go](file:///Users/boobyyang/project/gopi/trace/recorder_test.go)、[internal/cli/trace_test.go](file:///Users/boobyyang/project/gopi/internal/cli/trace_test.go)、[orchestrate/orchestrate_test.go](file:///Users/boobyyang/project/gopi/orchestrate/orchestrate_test.go)

## Verification
| Check | Result & Evidence |
|---|---|
| 验证平台与容器环境 | macOS ARM64 (`Darwin 27.3.0 arm64`) + Docker `29.8.2 (linux/aarch64)` + 本地镜像 `nginx:1.27-alpine`（仅对实测平台声明通过） |
| 基线 commit 锁定 | `4f9c11e`（显式路径提交上一轮重构基线） |
| 全量单元测试 `TMPDIR=/tmp go test -buildvcs=false -count=1 ./...` | **PASS**（全部 18 个含测试包全绿） |
| 竞态检测 `-race`（`agent`/`provider`/`mcpclient`/`durable`/`durablesession`/`session`/`codingtools`/`sandbox`/`trace`/`orchestrate`/`internal/cli`） | **PASS**（0 data race，0 goroutine 泄漏） |
| 单二进制构建 `go build -buildvcs=false ./cmd/gopi` + `gopi trace --help` | **PASS** |
| 全部 4 条架构依赖红线 | **PASS**（`agent`/`durable`/`resources`/`trace` 0 仓内依赖；`codingtools`/`provider`/`sdk`/`transcript`/`mcpclient` 仅直接依赖 `agent`；`durablesession`/`examples/durabletool` 排除 `session`；`tui`/`internal/tui`/`internal/preferences` 排除 `session`/`durable`/`durablesession`/`durabletool`/`sqlite`） |
| 真实 Docker 临时无网容器耗时（3 次 `sh -c 'echo ok'`，`--network=none --read-only --cap-drop=ALL`） | `168.8ms / 203.0ms / 207.1ms`，均值 **`193.0ms`** |
| 真实子进程 5 窗口 `SIGKILL` 故障注入（`TestSIGKILLContainedBashFiveWindows`） | **PASS**（`after_snapshot` 1.25s / `after_intent` 1.31s / `after_write_before_receipt` 1.64s / `during_rollback` 1.63s / `after_receipt` 1.35s；`log.txt` 严格 1 行追加，原 checkout 0 污染，`External` webhook 仅触发 1 次且标 `ToolInterrupted`） |
| 私有副本快照/回滚/Diff/损坏冻结（`TestWorkspaceSnapshotRestoreCorruptFreezeAndDiff`） | **PASS**（整体 **`30ms`**） |
| 三态级联取消（排队/SSE/运行中工具，`TestForkJoinThreeStateCascadingCancelZeroLeak`） | **PASS**（含 30ms 排队等待总计 **`30ms`** 内全员止损退出） |
| 增量非测试 Go 代码量（相对 `4f9c11e`） | 净增 **2,963 原始行**（新增文件去空行/注释 **2,436 代码行** + 既有文件净改 `+237` 行；略超 2,200 初始估算，增量完全来自方案 C 新增的 7 工具 `Backend` 适配、SHA-256 快照校验、`ExportDiff` 与双引擎 `Pool`） |
| `git diff --check` | **PASS**（0 空白错误） |

## Errors and Recovery
| Error | Changed approach |
|---|---|
| `schema_migration_test.go` 现有 v1/v2/v4/v5 夹具直接复用最新 `schema` 导致 `ALTER TABLE tools ADD COLUMN snapshot_ref` 报重复列 | 在 `durable/runtime.go` 增加幂等 `tableHasColumn` 检查，并同步修正 `schema_migration_test.go` 夹具以真实覆盖 v1–v6 迁移路径。 |

## Remaining Work
- **挂起项（按 akane 拍板）**：
  1. `/Users/boobyyang/project/gateway` 实现就绪后，将 `provider` 与 `mcpclient` 指向真实 `gateway` 完成端到端实机联调。
  2. v3 按需在 `orchestrate.Pool` 之上扩展 Workflow 或 `/swarm` 黑板拓扑（底层无需改动）。
- 当前 `gopi-harness-v2` 新改动留在工作树待 akane 审阅，确认后可按显式路径提交。
