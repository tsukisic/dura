# AGENTS.md

Dura 是一个用 Go 编写的可恢复 Agent 运行时与本机常驻守护进程，以单一二进制提供 `dura`、`durad` 与 `dura-acp` 三种入口。

## 包边界地图

### 公开稳定面（外部 Go 嵌入与集成契约）
- `durablesession`：基于 `durable` 的可恢复会话内核、挂起/续跑、压缩与只读快照投影。
- `tui`：面向 `sdk.Conversation` 的 Bubble Tea 终端前端。
- `durable`：独立 SQLite WAL 持久化任务运行时、意图/回执、信号、定时器与单消费接管（`OwnerHandle`）。
- `sdk`：对话与事件流公共接口契约。

### 内部实现包（顶层布局保持稳定，但按内部实现维护，可随重构演进）
- `cmd/dura`、`internal/cli`、`internal/policy`、`internal/toolruntime`：多入口分发、CLI/ACP 代理、统一权限快照与工具装配。
- `daemon`、`acp`：单写者守护进程（`durad`）、ACP v1 服务端、监督器、调度器与 Outbox。
- `agent`、`codingtools`、`filejournal`、`orchestrate`：Agent 循环、内建编码工具与 OS/Docker 沙箱、受控文件前置日志、树形子代理编排。
- `memory`、`mcpclient`、`hooks`、`provider`、`resources`、`workspace`、`trace`、`transcript`：跨会话记忆引擎、外部 MCP 客户端、生命周期 Hook、模型协议适配、工作区与导出支撑。

> 架构冻结期不将顶层包大挪进 `internal/`；改动公开面签名或持久格式时必须同步核对调用方与恢复兼容性。

## 唯一验收命令

工具版本由 [mise.toml](mise.toml) 统一锁定（`go`、`golangci-lint`、`govulncheck`）：

- **日常开发快环**：`mise run check`
  依次执行 `golangci-lint fmt --diff ./...`、`go vet ./...`、`golangci-lint run ./...`、`go test -short -race -shuffle=on -count=1 ./...`。
- **提交前 / CI 全环**：`mise run check:full`
  在快环基础上跑全量竞态测试（不含 `-short`），并追加 `go mod tidy -diff`、`go mod verify`、`govulncheck ./...`。

## 硬红线

1. **禁止静默丢错**：状态机流转、持久化写库（SQLite / journal / daemon.db / outbox）与锁操作绝不允许裸 `_ =` 静默吞错；无法向上传播时必须写入结构化事件或明确告警日志，且禁止引入无说明的 `//nolint`。
2. **新代码贯通 `ctx`**：所有新增 I/O、数据库、子进程与网络路径必须显式接收并传递 `context.Context`，禁止在新路径中暗自回退 `context.Background()`（明确需要独立于取消状态的清理/回滚路径除外）。
3. **测试彻底隔离宿主环境**：单测必须使用 `t.TempDir()` 与 `t.Setenv("HOME", ...)`（及必要的 `DURA_DATA_DIR` / `DURA_MEMORY_DIR`）隔离状态，严禁读写本机真实 `~/.dura`、`~/.control` 或真实用户数据目录。
4. **删改同步清理**：删除或重构功能时必须一并清理死函数、废弃配置与过时测试，保持 `golangci-lint run ./...` 零告警与 `gofmt -l .` 为空。
