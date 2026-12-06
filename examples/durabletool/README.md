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

另一个 Go 模块可以复制 `main.go`，用 `go mod edit -require=github.com/tsukisic/dura@v0.0.0 -replace=github.com/tsukisic/dura=/绝对路径/gopi` 接入本地代码，再运行 `go mod tidy` 和 `go build`。

通过 `Workspace.DurableTools()` 获取控制接口。用 `ToolTasks` 查询任务，用 `SignalTool` 提交信号，再调用会话的 `Resume`。用 `ToolReceipt` 查询回执。用 `CancelTool` 取消指定任务并在恢复时执行清理，或用 `AbortPending` 终止整个停驻会话。
