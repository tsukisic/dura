# Pi 对照表

对照基线：
`earendil-works/pi@d4d188646c6bbd5d103238cbd05f1e5c01feb9e4`

已对照 main `858357fe555e90cee09057cf843e001f63fbe56d`，其 `packages/` 目录与基线树相同。

本文件区分四种状态：

- **完成**：Go 实现提供了等价能力，并有行为证据。
- **原生等价**：机制不同，但满足同一使用目标。
- **部分**：主路径存在，缺少上游的边界或操作面。
- **缺口**：当前没有对应能力。

## 独立审查与复验

Claude Opus 通过模块外程序复现了取消时丢失成功工具回执、实时进度保留全部大对象。修复后，safe 和 unsafe 各执行一次，混合工具批次保留成功结果。五秒连续工具输出结束后，SQLite 只保留一条 2 字节的空进度值；最终回答和工具回执保存在各自的历史记录中。见 `/tmp/gopi-reviewed-cancel-fixed.log` 和 `/tmp/gopi-reviewed-growth-fixed.log`。

Gemini Carbon 复现了提示词后面的选项进入模型输入、热重载打断扩展确认框、Durable 重试和 overflow 的事件顺序差异。混排选项的双内核请求捕获、两个内核重载中完成旧确认框和新代事件隔离均已复验。扩展定向 race 连跑三轮通过，见 `/tmp/gopi-review-extension-drain.log`。上游 MCP 文档规定 `--tools read` 保留 direct MCP，GoPi 据此处理工具选择。

本轮独立模块、Magpie 两模型 × 两内核及 macOS arm64 构建已通过。Durable RPC 的重试/压缩事件及工作区新文件、创建取消的回滚已修复。模块外 API 和实际 CLI 复验后，含 Magpie 的全仓 race 通过，日志 `/tmp/gopi-audit-integrated-latest.log`。新的独立进程探针 `/tmp/gopi-int/probe/probe.mjs` 复现了进程协议在自定义补全、动态编辑器与请求变换上的差异，修复后已用相同探针、macOS PTY、双内核 RPC 和三种协议端点验收。

## CLI

公开命令以 [Pi 1.6.0](https://github.com/earendil-works/pi/blob/cb1205e4661723c7a8c9fb01acd38b7691f97797/packages/coding-agent/docs/slash-commands.md) 为准。核心注册 24 项，随附扩展另注册 mcp 和 llama。GoPi 在隔离配置下通过两个引擎的实际补全协议均返回 33 项，交集 23，额外 10，有意移除 3。项目资源注册的命令单列。

| 能力 | 状态 | GoPi 实现与差异 |
|---|---|---|
| 接口选择 | 完成 | `auto/text/json/rpc/tui`；终端自动进入 TUI，重定向时进入文本模式，`--print` 输出最终文本。 |
| 首条输入与附件 | 完成 | 支持位置提示、stdin、`@path` 文本和 PNG/JPEG/GIF/WebP。 |
| 模型选择 | 完成 | `models.json`、provider/id、别名、thinking 后缀、`--provider`、`--api-key`、`--thinking`、`--list-models`。支持直连 `--api`、`--base-url`、`--model`。 |
| 会话选择 | 完成 | `--continue/-c`、`--resume/-r`、`--session`、`--session-id`、`--session-dir`、`--no-session`、`--fork`、`--name`。 |
| 存储引擎 | 原生等价 | `--engine session` 使用 JSONL；`--engine durable` 使用 SQLite。两者接入同一 `workspace.Workspace` 和 TUI/RPC 契约。 |
| 工具选择 | 完成 | `-t/--tools`、`--exclude-tools`、`--no-tools`；支持 allowlist、`+/-` 修改和通配模式。 |
| MCP/Codemode | 完成 | `.gopi/mcp.json`、direct/deferred/codemode/hidden exposure、QuickJS codemode、工具搜索和嵌套工具调用。 |
| 扩展 | 原生等价 | 使用 JSONL JSON-RPC 子进程协议加载 tool、command 和订阅事件；支持新旧 generation 排空。 |
| 会话管理 | 完成 | continue、resume、new、clone、import、open、export、name；JSONL 与 SQLite 可经 workspace 切换。 |
| 包命令 | 完成 | 支持安装、移除、列举、交互配置和指定包更新，个人/项目两种范围均可选。`update --models` 刷新三种常用供应商的目录，`--self` 和 `--all` 可更新版本化的 Go 安装。 |
| 自动压缩 | 完成 | `--compact-at`、`--keep-messages`；主动阈值压缩和 overflow 后至多一次重试覆盖两个引擎。 |
| 导出 | 完成 | `--export INPUT [OUTPUT]`，HTML/JSONL；JSON/HTML 导出长格式与 Pi 不完全相同。 |
| 认证命令 | 完成（API key 范围） | 已实现 `auth login/logout/check/print-api-key`、掩码输入和 端点专属 key。shell check 支持退出码 0/1/2 和显式输出凭据。订阅账户 OAuth 与其 bearer token 命令由用户排除。 |
| 资源 flags | 完成 | 支持 `-e/--extension`、`--skill`、`--prompt-template`、`--theme`、`--use-theme`、`--append-system-prompt`、`--no-context-files`、`--no-skills`、`--no-prompt-templates`、`--no-themes`、`--no-extensions`、`--no-mcp` 和 `builtin:mcp`。 |
| 进程/显示 flags | 部分 | 已有 `--models`、`--no-builtin-tools`、`--verbose`、`--approve/--no-approve`、`-version/--version`；已接入 `--offline`、`-v`、主屏与全屏两种终端模式，均通过 macOS PTY。 |
| 会话选择边界 | 完成 | 支持路径、完整 ID、唯一前缀和跨目录 fork。运行时 switch 会识别 JSONL / SQLite，错误时保留原会话。 |
| MCP 管理命令 | 完成 | `mcp add/remove/list/enable/disable/exposure/login/logout` 已公开；stdio 配置实际连接和工具发现已验证。OAuth 已覆盖 PKCE、回调 state、token 持久化、refresh 和 logout；连接的是本地 OAuth fixture。 |

## Slash Commands

公开命令以 [Pi 1.6.0](https://github.com/earendil-works/pi/blob/cb1205e4661723c7a8c9fb01acd38b7691f97797/packages/coding-agent/docs/slash-commands.md) 为准。核心注册 24 项，随附扩展另注册 mcp 和 llama。GoPi 在隔离配置下通过两个引擎的实际补全协议均返回 33 项，交集 23，额外 10，有意移除 3。项目资源注册的命令单列。

| 上游命令 | 状态 | GoPi 对应 |
|---|---|---|
| `/settings` | 简版 | 支持个人设置持久化、可信项目覆盖、技能管理、默认项目信任。已接入工具展开、思考块显示、TUI 模式、候选行数、两类队列、自动压缩和已配置主题。Follow new output 属于当前视图。Pi 1.6.0 主选择器的 35 项还包括独立的图像、Mermaid、终端显示及网络等选项，GoPi 当前只覆盖其中一部分。 |
| `/model` | 部分 | 支持选择、个人默认和轮换。已结算的分支重开后采用启动模型，Pi 可从所选历史节点恢复模型。 |
| `/thinking` | 交互不同 | Pi 无参数打开档位选择器；GoPi 无参数显示当前值，选择器在 /model。 |
| `/new`、`/resume`、`/name`、`/session` | 部分 | 可创建、命名和选择会话；恢复选择器枚举当前会话目录。Pi 可切所有项目。GoPi /session 输出路径和活动消息数，Pi 还有按模型归属的 token、缓存及费用。 |
| `/tree`、`/fork` | 原生等价 | `/tree` 在会话树中导航，`/fork` 选择旧用户消息，将其之前的历史复制进新会话，并将选中的文本送回编辑器。 |
| `/clone`、`/import`、`/compact` | 部分 | 可复制、导入和压缩。导入保留条目树，导出时采用目标会话 ID 和 cwd；Pi 导入保留原 ID 与 cwd。GoPi TUI /compact 接收保留消息数，Pi 接收摘要指令；GoPi 的 RPC/SDK 可传指令。 |
| `/copy`、`/export`、`/share` | 部分 | 复制、导出 HTML/JSONL、通过 gh 创建 secret gist。Pi /share 也支持 Radius 及 viewer 链接。 |
| `/trust` | 已验收 | 首次有项目资源时询问，支持仅本次授信、保存当前或父目录决定和拒绝。面板显示最近保存决定、继承来源及当前有效值；保存后 /reload 应用。个人全局默认、启动参数覆盖、非交互启动及 MCP 管理命令均遵守有效信任。 |
| `/reload`、`/hotkeys`、`/quit` | 完成 | 资源/工具 reload、快捷键面板、退出。 |
| `/mcp` | 部分 | GoPi 裸命令显示状态，通过参数管理服务器，并可 reload。Pi 打开交互管理器，可单独 reconnect 指定服务器。 |
| `/scoped-models` | 交互不同 | 裸命令列轮换集合；交互勾选入口已并入 /model。Pi 裸命令打开选择器。 |
| `/login`、`/logout` | 完成（API key 范围） | 已支持 API-key 登录/登出和掩码输入；订阅认证由用户排除。 |
| `/llama` | 按产品取舍移除 | 网关发现和模型切换由 `connect` 与 `/model` 提供。 |
| 资源命令 | 完成 | prompt templates、`/skill:name`、扩展注册命令可进入 TUI 和 RPC host command 表。 |
| GoPi 额外命令 | 10 | /config、/exit、/help、/models、/theme、/sessions、/open、/continue、/start、/fork-at。旧 /auth 来自 GoPi 对 shell auth 的包装，已从命令注册中移除。 |

## RPC Commands

公开命令以 [Pi 1.6.0](https://github.com/earendil-works/pi/blob/cb1205e4661723c7a8c9fb01acd38b7691f97797/packages/coding-agent/docs/slash-commands.md) 为准。核心注册 24 项，随附扩展另注册 mcp 和 llama。GoPi 在隔离配置下通过两个引擎的实际补全协议均返回 33 项，交集 23，额外 10，有意移除 3。项目资源注册的命令单列。
`/tmp/gopi-research.F8oZz1Do/pi/packages/coding-agent/docs/rpc.md`
和 `/tmp/gopi-research.F8oZz1Do/pi/packages/coding-agent/docs/rpc-commands.md`

已完成：

- JSONL 使用 LF 分帧，stdout 只写协议记录，诊断写 stderr。
- 可选 `id` 在 response 中原样返回；prompt 先返回 `disposition: started`，再持续输出会话事件，并在结束后写 `agent_end`、`agent_settled`。
- 支持 `prompt`、`steer`、`follow_up`、`abort`、`resume`、`get_state`、`get_messages`、`get_last_assistant_text`。
- 支持 `get_commands`、`set_model`、`compact`、`fork`、`get_entries`、`get_tree`、`get_fork_messages`、`get_session_stats`。
- 支持 workspace `new_session`、`switch_session/clone/import/export/export_html`，以及已注册的 slash/host commands。
- 事件包含 message delta/end、tool execution、compaction、branch change；真实 RPC 路径已通过。
- 支持 model cycling、thinking level、scoped models、queue mode、auto compaction/retry、queue clear、session name，以及独立 bash/abort bash。

### 客户端行为

- `steer`/`follow_up` 支持文本及图像块，两个内核通过实际请求验证图片和交付顺序。
- `new_session(parentSession)` 新建空会话，把父路径写入 sidecar；重开可查父引用，导出后可在 Pi 会话头读取。
- 扩展对话框通过 `extension_ui_request` 和 `extension_ui_response` 双向传递，适用于独立进程客户端。
- 模型和压缩重试分别发事件，自动恢复结束后再发 `agent_settled`。`agent.DeferredProvider` 支持受理与轮询，GoPi 的 RPC 通过 `deferred_poll` 提供下次轮询时间。Durable 持久化 token、重试次数与 deadline，重开继续轮询同一请求，显式取消清理已受理的请求。

## Extensions

公开命令以 [Pi 1.6.0](https://github.com/earendil-works/pi/blob/cb1205e4661723c7a8c9fb01acd38b7691f97797/packages/coding-agent/docs/slash-commands.md) 为准。核心注册 24 项，随附扩展另注册 mcp 和 llama。GoPi 在隔离配置下通过两个引擎的实际补全协议均返回 33 项，交集 23，额外 10，有意移除 3。项目资源注册的命令单列。
`/tmp/gopi-research.F8oZz1Do/pi/packages/coding-agent/docs/extensions.md`

| 能力 | 状态 | GoPi 实现与差异 |
|---|---|---|
| 扩展入口 | 原生等价 | trusted path 中的 executable、JSON launch manifest、Node JS/TS 入口由独立进程加载。进程声明的 string/bool 长选项出现在顶层 `--help`，实际值在资源发现前送达声明进程。 |
| Tools/commands/events | 完成 | 注册 tool、slash command 和会话事件订阅；tool progress、取消和 `$/cancelRequest` 可用。 |
| Hooks | 原生等价 | `before_request`、`input`、`tool_call`、`tool_result` 与按轮选择模型、thinking 和工具的 before_agent_start、改写 HTTP 请求体的 before_provider_request、after_provider_response、model_response、切换/分叉/压缩决策和结果通知均通过进程协议提供。 |
| Reload/排空 | 完成 | 新 generation 验证后发布，旧 generation 等 active call 和 session pinned request 排空后再关闭。 |
| Extension UI | 原生等价 | 提供对话框、通知、状态、widget、快捷键、footer、编辑器按键、消息/工具渲染和多步骤组件。TUI 与 RPC 接收结构化声明并异步交互。前端持有草稿，扩展可热装卸编辑器、接管按键并提供补全。流式渲染获得宽度、主题与展开状态。 |
| Dynamic registration | 原生等价 | 进程可声明虚拟模型、工具、命令、MCP 服务和资源文件。运行时通过 `resources/update` 原子发布，冲突保留原目录，已有请求用旧目录排空。 |

原生等价边界：

- 上游在 Pi/Bun 进程内暴露 TypeScript Extension API；GoPi 使用跨进程 JSON-RPC 1 协议。
- 上游扩展可直接导入 Pi 类型和 TUI 组件；GoPi 扩展通过稳定 JSON Schema、command 调用和事件通知交互。

### 运行行为

- `resources_discover` 在启动和重载时收集技能、提示词和主题，成功热更新 MCP 注册时发送 `mcp_servers_change`。GoPi 对声明短 TTL 的无状态 Chat Completions 与 Responses 路由调度已完成请求的预热，默认 idle，扩展可用 `cache_warming_decision` 覆盖预热决策。当前 Pi 默认 Magpie `group/ds-flash` 未配置 TTL。双内核已用本地 HTTP 和可控时钟验证触发时点、覆盖、取消与关闭。
- 可迁移的 footer、编辑器、快捷键、消息/entry 渲染已验证。直接运行 Pi 自定义 TUI 组件的 ABI 不属于进程协议。
- 扩展通过 `initialize.mcpServers` 声明 MCP 服务，可在 reload 或运行中更新。direct 与 codemode 均经过模型请求验证，双内核 RPC 回归覆盖热更新后旧 MCP 工具排空。
- akane 确认已有 Pi TypeScript 扩展迁移到 GoPi 进程协议，加载原版 Pi 扩展源码不属于验收条件。

## Durable Spec

公开命令以 [Pi 1.6.0](https://github.com/earendil-works/pi/blob/cb1205e4661723c7a8c9fb01acd38b7691f97797/packages/coding-agent/docs/slash-commands.md) 为准。核心注册 24 项，随附扩展另注册 mcp 和 llama。GoPi 在隔离配置下通过两个引擎的实际补全协议均返回 33 项，交集 23，额外 10，有意移除 3。项目资源注册的命令单列。
`/tmp/gopi-research.F8oZz1Do/pi/packages/durable/docs/spec.md`

完成：

- SQLite 单 owner，跨进程独占锁；退出后可重开。
- 上游 Pi Durable SQLite v1/v2 可一次性导入 Go 原生数据库。保留选中会话的祖先/后代、源任务/提交记录，以及存储仍保留的文档 base/delta。Chord 操作在导入时按源 seq 物化为 Go 版本，并以原始文本归档。源库的未完成任务可查询，留给原 runtime 处置。
- tasks、children、wait、sleep、signals、dedupe submission、documents/revisions/watch 均有 Go API。
- commit sequence、`ObserveCommits/WatchCommits`、task graph watch、document incarnation、task-owned document retirement 和 document lifecycle publication 已实现。
- task transition 和 document writes 在同一 SQLite transaction 提交。
- effect sandwich：先提交 tool intent，再执行外部 effect，再提交 receipt。
- `ReplaySafe` 在崩溃后以相同 intent ID 重放；`ReplayUnsafe` 在无 receipt 时记录 uncertain/interrupted，不重复执行。
- document fork 支持 current revision、as-of commit 和 initial 三种模式，并覆盖 rollback、历史快照和重开。
- DurableSession 将 generation checkpoint、model request、assistant/tool messages 和 replay policy 持久化。
- `SetTools` 对 in-flight request 做 pin；retired channel 关闭后才允许销毁旧工具 generation。
- JSONL session 的 stale writer 使用 previous-head compare 检测；Durable 使用数据库 owner lock。
- JSONL 与 SQLite 都支持 branch tree、fork、compact、重开和继续对话。
- 支持主动压缩、context overflow 压缩和单次模型 retry。

原生等价：

- 上游使用 conversation/task/document 的广义 Durable Harness；GoPi 提供更小的 Go SDK：`Runtime`、`TaskContext`、`Tx`、`DocumentDefinition`。
- `durablesession.Session` 在上述底座上实现生成、工具和 transcript。

### 运行行为

- `TransactionWithOptions` 可延迟持久化合格的临时进度文档，读取这些进度并提交其他结果时，运行时在同一事务持久化依赖。并发独立提交可共用一次 SQLite 提交，同时保留调用者各自的回滚、顺序和提交游标。
- 后台根任务、前台 idle、持久取消、可恢复的 abort handler 及 orphan/fault 终态已接入。外部 Go 模块覆盖后台边界、先子后父取消及重开。Tx.WaitTasks 支持 allSettled、any 与直属子任务 failFast，并检查依赖环。两种后端均可通过 Options.Now/SetTimer 注入时钟。
- `NewDocumentDraft` 可从快照构造 Go 编辑草稿，`Prepare` 生成补丁，`ApplyDocumentPatch` 在事务内校验基线并发布。不同字段可合并，同路径、数组受影响区间、退役及同键重建会报告冲突。新写入和上游导入复用七种 JSON 编辑操作。
- Pi Durable 规范 §8 将 generation、tool、compaction 定义为内建任务，`pi.assistant` 是 generation 写入的会话条目。GoPi 的手工、阈值和 overflow 压缩已接入独立任务，固定选区、分支和模型，摘要与终态回执原子提交。
- 两引擎支持并行及顺序工具批次。完成事件按实际结束顺序，模型历史按调用顺序。Durable 的可停驻工具支持独立任务、外部信号、子任务等待、取消、结构化回执和回合 terminate/handoff。第三方可导入 `sdk/durabletool`，核心 `sdk.Conversation` 保持独立。
- Codemode 有 QuickJS、工具目录、搜索、描述、超时/内存/调用/输出上限，以及 safe/unsafe 外层 effect policy。
- Codemode 已实现 `store()/load()`，提供 memory、file、durable store；CLI 回归覆盖 reload、switch 和 reopen。未共享 store 的分支保持隔离。
- Codemode 在 SQLite 按嵌套调用位置写入 intent、回执和交付顺序，恢复时核对数量、顺序与参数。已完成的调用复用回执；中断的 safe 调用用同一 intent 重试，unsafe 调用报告结果未知。见 `codemode/nested_recovery_test.go`。非聊天模型目录、分类和出图支持 SDK 注入和 HTTP 配置，调用也写入 journal，已用本地 HTTP fixture 和进程崩溃验证。脚本保留失败前输出、图片、临时路径及结构化 Bash/MCP 返回。支持显式启用 Responses 原生脚本和 Lark 约束；已通过实际 GPT 路由执行。
- 用户确认的文件和内存后端均已接入。文件库支持重开，内存库通过私有 SQLite 内存连接复用同一套事务与调度。CLI 的 `--engine durable --no-session` 直接使用内存。真实模型应答后，隔离的工作目录、配置目录和临时目录都没有残留文件。

## 本轮证据

- 存储与 race：`/tmp/gopi-core-race-final.log`、`/tmp/gopi-mcp-race-final.log`。
- 外部 module：`/tmp/gopi-independent.3NmuZ0`。
- 独立存储验收：`/tmp/gopi-store-independent.log`。
- CLI 矩阵：`/tmp/gopi-final.session-ds.arMY2E`、`/tmp/gopi-final.session-sol.RaXNmU`、`/tmp/gopi-final.durable-ds.KFO2YQ`、`/tmp/gopi-final.durable-sol.m3j5pI`。
- PTY TUI：`/tmp/gopi-product.CMz3hg/pty-integrated-session/tui.raw`、`/tmp/gopi-product.CMz3hg/pty-integrated-durable/tui.raw`。
- RPC：`/tmp/gopi-product.CMz3hg/rpc-nonce-integrated/out.jsonl`。
- MCP+Codemode 文本模式：`/tmp/gopi-product.CMz3hg/mcp-codemode/out.txt`。
- RPC+MCP+Codemode：`/tmp/gopi-product.CMz3hg/mcp-codemode/rpc-js.out.jsonl`；当前源码最终构建复验为 `/tmp/gopi-product.CMz3hg/mcp-codemode/final-rpc.out.jsonl`。
- Opt-in CLI 矩阵：`GOPI_TEST_MAGPIE=1 go test -count=1 ./cmd/gopi`，日志 `/tmp/gopi-final-magpie-acceptance.log`。
- macOS arm64 全仓竞态（含 Magpie）通过。分模型的 CLI 记录见 `/tmp/gopi-final-magpie-matrix.log`，全仓记录见 `/tmp/gopi-shipped-race.log`。
- 两个外部 Go module 从文件模块代理安装同一个版本，无本地 replace，独立模块竞态和 go install 均通过。见 `/tmp/gopi-shipped-sdk.log`。
- 普通与 Durable 的终端和 RPC 对扩展的运行时装卸、补全过期、Unicode 光标、编辑器按键、主题和调整窗口大小均已验证。见 `/tmp/gopi-acceptance-autocomplete.log`、`/tmp/gopi-acceptance-editor.log`、`/tmp/gopi-durable-autocomplete-final.log`、`/tmp/gopi-durable-editor-final.log`。安装版在两内核上运行第三方探针的结果见 `/tmp/gopi-shipped-probe.log`。
- 三种 provider 原生请求体和工具参数变换以真实进程扩展和本地 HTTP 端点校验。见 `/tmp/gopi-ext-native-payload.log`。
