# 证据
- 上游基线 https://github.com/earendil-works/pi/tree/d4d188646c6bbd5d103238cbd05f1e5c01feb9e4 。功能范围来自 coding-agent/docs 和 durable/docs/spec.md。
- 上游 v1.5.2 的普通与 Durable 内核均已通过 Magpie GPT 和 CommandCode 的单工具回填对照。SQLite 实验在工具调用中杀进程后，unsafe 总调用一次并标记中断，safe 总调用两次。
- Go 标准 plugin 无卸载 API。macOS 临时实验以标准输入输出子进程实现加载、排空与回收。

- Go 消费者在独立 module 中通过 `go test -race ./...`。两进程持库互斥、任务和文档恢复、fork/compact 后继续、工具代际排空、两种回执策略与相同 intent ID 通过。safe 重放测试的两次进程须注册同一个工具定义，变化的声明触发恢复时的指纹校验。
- macOS 中间产品验收的普通和 Durable 两种内核，分别经 Magpie 的 GPT 与 CommandCode 读取临时目录私有 nonce，四组均完成了首次回填和重开后的回答。PTY 捕获含输入、等待模型、Esc 取消和退出，两个内核均退出 0。
- Codemode 采用 Pi 所用 quickjs-wasi 3.6.2 的 WASM guest，由 wazero 限制内存与执行，保留 JavaScript 模型脚本语法。GoPi 进程扩展通过 JSON-RPC 注册命令和工具。

- akane 确认现有 Pi TypeScript 扩展可以迁移到跨进程协议。扩展可直接使用 Node，普通与 Durable 内核均通过同一宿主加载工具与命令。订阅登录排除，MCP 服务的 OAuth 是独立能力。

- 复核上游 main 的 942842439e1f1d65f68a61857ddb7590b80c5a92；相对参考提交 d4d1886 的四笔提交只改 apps/p3。coding-agent、durable、chord、tui 源码树一致。
- 独立模块可调用公开 tui.Run 接入自定义 Conversation 或 Durable，并验证取消传入活动请求。durable 的项目内依赖列表只有 durable 自身。
- Codemode 在 SQLite 对嵌套调用逐项持久化意图、回执与交付顺序。真实子进程故障与分歧回归通过，记录在 codemode/nested_recovery_test.go。

- akane 选择一次性导入上游 Pi Durable 历史，目标以 GoPi 原生格式继续运行。以旧数据库及 Chord 已持久化操作为导入源。未完成的原 TypeScript 任务属于历史，不应由 Go 擅自重新执行。
- 导入合同：历史任务 ID 保留在源 scope，作为原始回执与 task-owned 文档地址的引用。Go 调度器为新任务独立分配 TaskID。归档选中会话、祖先链和选中会话的后代，保留各自分支；用于续聊的 head 取选中会话。按数据库实际保留的 base/delta 提供快照和原始操作，已被上游清理的历史保持缺失，fork 以存储的物化 base 为准。

- akane 确认通用 Durable SDK 存储范围为 SQLite 文件与内存后端。GoPi 普通会话采用的 JSONL 格式继续用于 transcript。
