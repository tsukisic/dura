# 进度
2026-11-19 确认实施第三档终端产品和第三方可用的 Durable SDK，建立 Go 模块及模型、工具契约。实现分工为普通 Session、provider 和通用 Durable。独立验证与探索使用 DS 4.1 Flash。

原生 Go 外部 module 已经通过 Magpie 的 CommandCode Chat Completions 和 GPT Responses 两路单工具 nonce 回填，分别记录了路由响应头。DS 发现三种协议在长度截断时丢失部分工具意图，回归测试已落入 provider/stream_test.go，Sol 正在处理。两种内核正在接入同一前端。

已编译中间版 macOS CLI，包括 print/Bubble Tea、文件会话、两种内核、工具和资源。最终产品正接入 RPC、MCP、沙箱 JavaScript Codemode、扩展进程代际排空和跨会话工作区；三种协议长度截断测试已通过 race。独立测试目录 /tmp/gopi-independent.3NmuZ0，产品矩阵证据 /tmp/gopi-product.CMz3hg。Durable 的 safe 工具崩溃重放测试有一项失败，已交回检查；未据此认定 SDK 交付完成。

已编译含 QuickJS、MCP、RPC、热扩展、主题和双内核工作区的 CLI。macOS 首轮全仓 go vet 和 go test -race 已过。独立外部消费者的 safe/unsafe 崩溃回归复测全绿。DS 正在对最终入口执行 RPC、MCP 和 Codemode 联动测试。

集成二进制已走通 RPC 下的真实 nonce 往返和 MCP + QuickJS 嵌套调用，终端录屏确认两个内核都可输入、取消与退出。上游 before-compaction、large-session fixture 通过 race；CLI 导出 Pi v3 后成功导入两个内核，RPC 读到原有八条消息。随后正在补齐对照表识别的控制协议、扩展钩子与 UI、Durable 文档与任务图语义。上述已测入口的范围与后续改动分别记录。

截至本轮验收，全仓 28,909 行非测试 Go（含注释、空行和 Go 示例），测试 Go 7,215 行。普通内核与 Session SDK 2,443 行，通用 SQLite Durable 2,983 行，Durable 会话适配 1,647 行，Bubble Tea 公开入口与界面 2,432 行。

macOS arm64 构建、vet、全仓 race、独立 Go module、Magpie 两模型乘两内核、Pi 历史 fixture 和 PTY 通过。测试了同一进程的扩展 v1 到 v2、MCP 可见性、生命周期否决、跨格式切换与失败回滚、嵌套 intent/receipt 崩溃。已确认已有 TS 扩展迁移到进程协议。通用 Durable 使用 GoPi 自己的 SQLite 模式。上游文件格式互操作和其余功能差异见 parity.md。

已导入一份上游 Pi Durable / Chord 1.5.2 实际生成的 SQLite v2，保留 2 个会话、7 个 entry、2 个任务、1 个 submission 和 4 个文档记录。单独验证 v1 前缀库。目标库独立续聊以及源 task ID 查询通过，fixture 两件套增加 SHA-256 校验。最新全仓 race 与 Magpie 日志分别为 /tmp/gopi-after-import-race.log 和 /tmp/gopi-after-import-magpie.log。迁移验收目录 /tmp/gopi-durable-acceptance.ctO02k。当前非测试 Go 30,882 行，普通内核 2,510 行、Durable SDK 3,014 行、两者的 Durable 会话接线 1,659 行、Bubble Tea 2,432 行、上游历史迁移 1,798 行。

文件库与内存库通过相同外部 API 验收。macOS 测试了内存 CLI 实际 Magpie 请求、无文件残留、前后台取消和恢复、工具先结束先通知与按调用顺序回填、独立文档草稿的合并冲突，以及可迁移扩展界面。两份模块外 go test -race 均通过。全仓竞态结果 /tmp/gopi-dual-backend-final.log，真实模型矩阵 /tmp/gopi-backends-magpie.log。

本轮在 macOS 从模块外复跑 SQLite 文件与内存的共同契约、文件重开、内存独立及无文件留存。Pi 历史导入的完整包通过 race，日志在 /tmp/gopi-upstream-import-verified.log。上游 HEAD 942842439 与参考版本 d4d1886 的差异全部位于 apps/p3。Durable 专用工具协议移到 sdk/durabletool；go list -deps ./sdk ./session 已核验普通 SDK 不引入 SQLite。扩展、工具停驻、独立压缩、提交发布、RPC、Codemode 和模型管理正在集成，新工作树尚待全量复验。

macOS arm64 最新工作树通过 `go vet ./...`、`GOPI_TEST_MAGPIE=1 go test -race -count=1 ./...` 与构建，二进制 /tmp/gopi-macos-release。验收日志 /tmp/gopi-release-acceptance.log；四组真实模型运行的详细日志 /tmp/gopi-third-tier-magpie.log。后台压缩、已受理模型轮询和工具等待均验证了文件库重开；实时进度恢复、延迟写入和存储批次通过了进程故障测试。进程扩展的虚拟模型、运行时注册、资源发现、缓存预热、带类型的 CLI flags 已验证。Codemode 的原生脚本、完整 MCP 返回和 JSON 兼容入口经过双引擎 CLI。当前 40,889 行非测试 Go，含注释、空行与示例，测试 Go 15,217 行。第三方模块的独立语义和存储测试见 /tmp/gopi-integrated-consumer-tests.log 和 /tmp/gopi-integrated-semantic-tests.log。独立 CLI 核查仍待回报。

审查整改已用本地 HTTP 模型服务复验：普通、Durable 在提示词后接受 --tools、--api-key、--no-session，一次请求仅暴露 read，测试 key 只出现在认证头。认证命令在未给 --model 或显式端点时沿用 GOPI_BASE_URL，登出后原端点 check 返回 not_ready。Durable 提交键对 JSON 对象字段重排去重，保留大整数和数组顺序区别。Pi v3 bashExecution 可从 Go 原生记录导出并导入。进度中的全仓 race 仍报告 Workspace RPC 的 get_tool_tasks 与在途 MCP 握手退出两项失败，见 /tmp/gopi-audit-remediation-race.log。

Opus 原模块复跑取消时已成功的工具：safe、unsafe 均只产生一次副作用，abort handler 读到 completed。普通工具批次，以及与可停驻工具并行的批次，均保留 wrote file 回执。日志 /tmp/gopi-reviewed-cancel-fixed.log。

实时进度使用 HistorySnapshot 保留每个文档实例的最后一个落盘值。Opus 的 5 秒持续工具输出和两轮流式模型用例结束后，实时进度均仅保留一个 2 字节空对象，完整回答仍留在会话记录。测量的是逻辑行及 JSON 字节，日志 /tmp/gopi-reviewed-growth-fixed.log。第三方 provider 的 ModelRetryError 可返回退避时间，session 包不再依赖内置 provider。存储、历史迁移、两内核及 provider 的 race 日志 /tmp/gopi-audit-sdk-race.log；独立 Go 模块 /tmp/gopi-review-external.log、/tmp/gopi-review-contract.log。

坏 MCP 与正常本地服务并存，在普通 / Durable 及离线开 / 关四种组合中均能执行本地 MCP 调用、回填结果并获得最终回答。初次启动的慢连接、热切换及其余发现行为仍在进一步核验。

以 5a14e69 复核上游，packages 树哈希与最初基线相同。最新 arm64 CLI 从真实 Pi 1.5.2 的 SQLite 测试库导入 2 个会话和 7 条记录，源文件移走后重开 native.sqlite，RPC 仍读到原工具回执。证据 /tmp/gopi-final-import.3G5cYU。

热重载和模型路由同时复验通过，SDK 公开 MessageQueue、Resumer、Compactor，TUI 与 RPC 使用相同的方法签名。真实 macOS PTY 覆盖 shell、附件、模型切换、队列，两内核分支摘要与搜索已过。实时 SQLite 导出采用只读快照。复现两个硬链接指向同一 SQLite 文件却能分别取得写入权后，Runtime 和快照读者均校验路径，符号链接解析到同一数据库；所有权回归连续三轮通过。

含真实 Magpie 的全仓 race 通过 /tmp/gopi-audit-integrated-latest.log，go vet 和 arm64 构建通过。独立消费者和外部存储契约通过 /tmp/gopi-reviewed-consumer-current.log 和 /tmp/gopi-review-contract-final.log。接着按上游 getScriptReach 缩小 Codemode 对 MCP 就绪的等待范围。本地脚本直接运行，脚本点名的 namespace 单独等待，全局搜索/枚举等待整个目录。扩展协议三处仍在实现。

最终集成了运行时编辑器与流式渲染、扩展补全链、按轮模型与工具选择、原生请求体与工具参数修改。两种引擎在 macOS 伪终端和 RPC 均跑通旧配置撤除、迟到应答和 Unicode 编辑。三个 HTTP 协议使用本地捕获端点，Magpie 的 CommandCode DeepSeek 和 GPT Sol 分别与两种引擎跑通工具往返和会话重开。

Go 1.27.1 的 go vet、go mod tidy -diff、gofmt、git diff --check 和全仓 go test -race 已通过。两个独立模块使用文件模块代理安装 v0.0.0-acceptance.6，移除 replace 后分别通过 race。全仓 46,314 行非测试 Go（含示例、注释和空行），18,738 行 Go 测试。SQLite 文件和内存实例共用 runtime。历史导入以源库仍保留的数据为准，旧任务以原 ID 归档，后续请求由 Go 调度。

本地构建 /tmp/gopi-macos-release。独立安装 /tmp/gopi-shipped-sdk.log，全仓 /tmp/gopi-shipped-race.log，双引擎模型矩阵 /tmp/gopi-final-magpie-matrix.log。上游 main 858357fe 的 packages 树与 Pi 1.5.2 基线相同。

## 2026-11-20 · TUI 定向复核

- 改造了 Markdown、折行、内置工具预览、历史导航和 regular 主屏回滚，补全重试与错误的可读记录。
- macOS arm64 构建 165d6b68096466abfb385df9b3d3ece9e9ae7f644eaefcfad1e790713471e8bc。两种存储重开、60 列中文标点、1200 个编号的退出回滚和失败后的下一条 HTTP 请求经独立 PTY 驱动核验。
- 抓屏、同输入 Pi 对照、源码位置和重跑命令见 /tmp/gopi-opus-review-1120/REVIEW.md。全仓 race（含 Magpie）日志 /tmp/gopi-opus-review-1120/full-race2.log。已送 Opus 5 独立复核，待裁决。
- 最终送审文件 /tmp/gopi-opus-review-1120/gopi-release，SHA-256 6574844ae7f719bd0f589d52b3a9e616dbb5b951f3a7e5585bad323ccd4674f8。补入 bash 已截断行提示；同一文件重跑全仓竞态、双引擎 Pi JSONL 导出再分叉、两组 PTY 和同屏对照。最终索引 /tmp/gopi-opus-review-1120/RELEASE-REVIEW.md。
- Opus 5 独立重跑后对发布 SHA 的五项均给出 PASS，整体 APPROVED。/tmp/gopi-macos-release 已按字节核对并替换为该构建。真实 tmux 网格截图见 /tmp/gopi-opus-review-1120/color-screens/03-comparison.png。源码随后修正了一处极端截断场景的英文单数，发布二进制保留复核时的版本。

## 2026-11-20 · 对话阅读与终端交互

- 同一组中文提问、git 状态、50 行 README、单行 VERSION 以及文件/网页链接经旧版与候选版对跑。普通终端按角色分层，展开与思考切换另存证据，窗口宽度只用于验证重排。实际 tmux 抓屏在 /tmp/gopi-conversation-review/verbs；带终端浅色背景响应的抓屏在 /tmp/gopi-conversation-review/light。
- 已接原生鼠标选择与 OSC 8 链接；两屏模式均验证字节和目标。真实 Magpie Responses 会话证据在 /tmp/gopi-conversation-live.le9v1ymd。终端客户端的手势验收及四个产品的 Claude 美学咨询在进行中。
- Claude Opus 完成 Pi、Claude Code、Codex、agy 的视觉对照。基于反馈细调工具标题与正文的对比、工具缩进、失败标记，以及可覆写的 mdLink 链接色。最终深浅截图见 /tmp/gopi-conversation-review/{final,final-light}/conversation.png。
- 真实 GoPi PTY 接入 Chromium xterm.js 后双击 VERSION、跨行拖选与点击 README.md 均通过。真实终端抓屏的网页标签点击回调返回含查询参数的完整目标。全仓含 Magpie 的 race、vet、格式检查通过，发布入口 /tmp/gopi-macos-release。

## 2026-11-21 个人网关、模型选择和跨夜能力对账

斜杠补全按字母序显示六项，Enter 确认选中项，Tab 补草稿，Esc 取消。内建 bug、changelog 及对应的内嵌更新记录已移除。gopi connect 经 Magpie 的 /v1/models 发现路由，个人 models.json 保存连接，缓存用于离线启动。TUI /model 提供本次选择、档位、个人默认和轮换清单。Ctrl+S 和轮换设置与既有个人 settings.json 合并。/new 在当前进程应用保存的默认，Durable 的在途请求仍使用自己的检查点。

本机个人目录 /Users/boobyyang/.gopi 已连接 magpie。用独立个人目录和 tmux 验证两种引擎的选择器；真实 Magpie 三个模型路由分别成功回答。复现与日志目录 /tmp/gopi-harness-capabilities.WAtc57。关于 Pi、Pi Durable、Codex、Claude Code 和 agy 的入口与执行语义，以及独立验收目标与执行恢复的区别，见同目录 harness-capabilities.md。跨夜功能等待产品讨论。

## 2026-11-21 普通与 Durable 的日常入口

个人 PATH 中的 gop 和 god 通过相对链接启动同一个 gopi，分别选择 JSONL 和 SQLite 引擎。已从安装位置使用同一个 Magpie 模型在两边调用 read、导出会话，并向对方格式分叉；两边均可看到原工具结果。隔离 tmux 的两个入口都有六行斜杠菜单和同一个模型选择器。日志位于 /tmp/gopi-two-loops.lQZUiJ/installed.log、/tmp/gopi-two-loops.lQZUiJ/race.log。

对照上游 Pi 1.6.0 源码提交 65dda7289b7116dbcf9c1ca50494b023fed391db：coding-agent 组装 agent-core 和资源加载器；Durable 由宿主注入模型、工具和注册表，p2 演示了完整宿主。普通 plan-mode 与 Durable 计划文档分别是两个包的示例。跨夜目标、常驻唤醒与多代理调度仍属产品设计。

## 2026-11-21 共享资源、信任与终端默认交互

已安装版本的独立 HTTP 探针对 gop 和 god 使用相同的隔离目录和回环端点。授信时两边都会收到项目技能和追加指令，普通启动、授信启动、显式 --system-prompt 三种情况下模型都收到内建前缀，个人共享技能目录也未按个人资源加载。脚本及原始请求的 system 内容在 /tmp/gopi-shared-basics.mgkBFw/check.py 和该目录 baseline-*.txt；HTTP 400 为测试端点主动结束请求。Pi 对照使用 1.6.0 提交 65dda7289b7116dbcf9c1ca50494b023fed391db 的 settings-selector、system-prompt、skills 和 project-trust。旧版 /settings 四项临时开关、条件主题行和裸 /trust 状态文本仅覆盖部分功能。

本地 Git 基线 adab191 按请求保留了当时全部项目改动，包括在写的鼠标实现。a5f5076 单独删去 CLI 的 llama.cpp / GGUF router 管理，网关模型目录仍从 connect 加载。

默认全屏滚动和选择已由同一前端接管，regular 由终端接管。正式 PATH 中的 gop/god 在 macOS PTY + xterm.js 中完成滚轮、中文双击、跨行拖选释放即复制和文件链接目标验证。测试通过 macOS 剪贴板回读比较，并在退出时恢复原剪贴板。保存到文件的 regular 模式也通过。

同一安装的真实双入口 HTTP 测试通过个人、项目及 CLI 三种系统前缀、APPEND、项目指令和技能的正负对照；使用本机个人配置、不信任项目且禁用扩展时各发现 15 个技能。交互面板验证授信、父目录继承、MCP 项目加载边界，以及 Settings → Skills 切换并在重开时验证持久值。个人 defaultProjectTrust 经实际菜单从 ask 切换至 never，隔离测试目录中成功保存，两入口结果一致。证据目录 /tmp/gopi-shared-basics.mgkBFw 的 installed-summary.log、installed-trust.log、installed-mouse.log、installed-policy.log、installed-skills.log、final-race.log。

## 2026-11-21 会话命令与双引擎交互

从 Pi 1.6.0 的公开命令说明和交互分发对账。隔离个人配置、排除动态资源后，普通和 Durable 前端各返回同一组 22 个候选。轮换清单归入 /model，当前推理档位由 /effort 选择，终端诊断由 /debug 写本地文件。/share 的上传实现和菜单都已删除。/fork 与 RPC fork 按会话能力调用宿主，项目切换由 /resume 与 RPC switch_session 承接。

macOS 双引擎证据目录为 /tmp/gopi-command-closeout。probe.py 驱动真实终端完成四轮提示、指定中文摘要要求、保存诊断和查看会话账目，保存回环 HTTP 模型收到的请求。history.py 验证 Pi v3 导入的会话 ID、cwd、分支条目、模型与推理档位，再重开两个后端。pickers.py 在实际终端修复失败的 stdio 服务，核验健康服务只启动一次，随后从所有项目进入来源会话并检查工作目录和模型。用量来自实际返回的 usage 和可用价格，旧条目缺少来源信息时标记未知。验收和预算由业务宿主决定。
