# 可停驻的审批工具

从 GoPi 根目录编译示例。两次调用由不同进程打开同一个 SQLite 文件。

```sh
demo_dir=$(mktemp -d)
go build -o "$demo_dir/approval" ./examples/durabletool
"$demo_dir/approval" "$demo_dir/session.sqlite" start
"$demo_dir/approval" "$demo_dir/session.sqlite" approve
```

第一次调用列出状态为 `sleeping` 的任务并退出。第二次调用持久化审批信号、继续会话并查询同一任务的回执。模型只接收文本 `Approved: true`。调用方在回执的 `result.structuredOutput` 读取 `{"approved":true}`。

用另一个 SQLite 文件运行 `start`，再执行 `abort`，可以观察清理回调收到上次停驻的 checkpoint，以及任务的 `canceled` 回执。

另一个 Go 模块可以复制 `main.go`，用 `go mod edit -require=github.com/tsukisic/gopi@v0.0.0 -replace=github.com/tsukisic/gopi=/绝对路径/gopi` 接入本地代码，再运行 `go mod tidy` 和 `go build`。

Workspace 的 RPC 客户端可用 `get_tool_tasks` 发现任务，用 `signal_tool` 提交含 `taskId`、`key` 和 `value` 的信号，再发 `resume` 推进会话。`get_tool_receipt` 按 `taskId` 查询结果。`cancel_tool` 只取消指定调用，随后由 `resume` 执行清理。`abort` 可直接取消并结算停驻的整个会话。
