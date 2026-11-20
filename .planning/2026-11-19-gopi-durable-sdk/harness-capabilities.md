# 从斜杠命令看 GoPi 的能力边界

## 一次运行要回答的两个问题

本机复现实验给 SQLite 会话发出“指定测试通过才能结束”。确定性模型只说“I will run the acceptance test next.”，返回正常的 stop。命令以 0 退出，只产生一次 HTTP 请求，重开同一会话仍是一次。与此同时，重跑杀进程恢复、混合工具批次、父任务等子任务、后台压缩重开等竞态测试通过。这两项行为可以同时成立。Durable 记录执行到了哪一步，模型给出最终答复时由宿主决定目标是否已经达成。

Pi Durable 已经提供一个更接近需求的参照：onYield 在回答产生后、提交最终结果前让扩展返回继续输入或创建判定任务。生成器可等待任务结果，再决定接纳回答还是继续。它提供这个执行时机，扩展负责具体验收规则和连续续跑的上限。GoPi 的 advance 在没有工具、steer 和 follow-up 时直接 finishTask。订阅 turn_end 可以观察，无法把判定作为同一代运行中可重开的必经阶段。

[上游最终回答处理](/tmp/gopi-research.F8oZz1Do/pi/packages/durable/src/harness/generation.ts:927) · [GoPi 回合结算](/Users/boobyyang/.t3/projects/gopi/durablesession/phases.go:394) · [实测输出](/tmp/gopi-harness-capabilities.WAtc57/baseline.txt) · [测试脚本](/tmp/gopi-harness-capabilities.WAtc57/old-behavior.py) · [恢复测试](/tmp/gopi-harness-capabilities.WAtc57/recovery.log)

## 改造前的命令基线

本节保留改造前的实测差异。当前行为见 [Pi 1.6.0 命令对照](parity.md#slash-commands)。当时基线为本机 Pi 1.5.2。表中纳入上游命令文档列出的全部内建项，动态资源单列一行。以用户操作和它改变的状态为单位。GoPi 的别名和 CLI/RPC 展开到相应行。

| 操作 | Pi 内建入口 | GoPi 所处位置 |
|---|---|---|
| 连接与选择模型 | /model、/thinking、/scoped-models、/login、/logout、/llama | 三种常用模型协议、端点凭据、网关目录发现和可替换 provider。内建 llama.cpp router 管理已按产品范围移除。用户选择了 API key 接入。轮换集合选择的是平时要轮换的模型，只有一个 Magpie 地址也可以选其中两款。当前迭代将发现、选择、默认值及轮换接成一条路径。 |
| 工作现场 | /new、/resume、/name、/session | 可新建、命名、重开。GoPi TUI 恢复列表枚举当前会话目录；Pi 可以在“当前目录”和“全部会话”间切换。GoPi 的 /session 只显示路径和活动消息数，RPC 能数工具调用；Pi /session 有按模型归属的 token、缓存和费用。 |
| 改变历史走向 | /tree、/fork、/clone | GoPi 有树、换枝、分支摘要、从旧提问派生新会话和复制会话。文件修改在工作区；换一个历史节点只会改变模型看到的历史。 |
| 管理上下文 | /compact | 两引擎已有手动和自动压缩。GoPi TUI 参数是保留消息数，Pi 参数是自由文本摘要要求。GoPi 的 RPC/SDK 已能传摘要指令，可以在 UI 层补齐。 |
| 会话搬运 | /import、/export、/copy、/share | GoPi 能导入、导出或分享，支持 Pi JSONL、HTML 和旧 Durable 库。单独核验了 Pi JSONL 的原 ID 和 cwd：普通与 Durable 都保留了测试消息的 entry ID；导入后再导出，会话 ID 和 cwd 变为目标会话及当前目录。Pi 指定保留原 ID 和 cwd。 |
| 项目资源与权限边界 | /trust、/mcp、/reload | 项目信任、MCP 连接与发现、热重载和进程扩展均有实现。信任的对象是项目配置和资源。运行时工具授权是另一个决策点，例如允许测试命令、写出指定目录须暂停。 |
| 个人偏好和操作 | /settings、/hotkeys、/quit | 设置、快捷键、退出均可用。GoPi 的工具展开、思考显示、跟随及鼠标捕获等开关修改当前 TUI。Pi 的设置面板覆盖更多运行时策略及持久偏好。 |
| 维护和反馈 | /bug、/changelog | 按个人工具的范围删除两条内建斜杠命令。 |
| 动态能力 | prompt templates、skills、扩展注册命令 | 可发现并调用。Pi 示例包提供 plan-mode、subagent、git-checkpoint、permission-gate。GoPi 采用迁移后的进程协议；提供 hook 只代表有人可以实现该能力。 |

[Pi 全部内建命令](/tmp/gopi-research.F8oZz1Do/pi/packages/coding-agent/docs/slash-commands.md) · [Pi 模型选择](/tmp/gopi-research.F8oZz1Do/pi/packages/coding-agent/docs/models.md:27) · [Pi 会话统计](/tmp/gopi-research.F8oZz1Do/pi/packages/coding-agent/src/modes/interactive/interactive-mode.ts:6888) · [GoPi 导入](/Users/boobyyang/.t3/projects/gopi/workspace/storage.go:96) · [GoPi RPC 压缩](/Users/boobyyang/.t3/projects/gopi/rpc/commands.go:424) · [Pi 扩展示例](/tmp/gopi-research.F8oZz1Do/pi/packages/coding-agent/examples/extensions)

模型选择还有一个持久性差异。Pi 会在分支中记录模型变更，重开时恢复所选节点的模型。GoPi 的 Enter 切换作用于当前打开的会话；两种引擎在已结算的会话关闭并重开后，历史仍在，下一条新请求采用启动时选出的模型。Durable 对未结算请求另有独立的模型检查点，重开时继续该请求所用模型。[普通引擎实测](/tmp/gopi-model-picker.Qyklfp/session-reopened-turns.txt) · [Durable 实测](/tmp/gopi-model-picker.Qyklfp/durable-reopened-turns.txt)

## 第三方宿主可选择的 Durable 扩展点

业务验收规则和预算由使用 SDK 的应用定义。以下对照供应用作者选型。

GoPi 的 SQLite 运行时已经可以把工具意图与回执落库，按阶段重开运行，等待信号或子任务，处理取消与后台压缩。进程崩溃时，已提交的回执能复用；未提交的外部副作用按工具的重试策略处理。上游 Durable 历史还能一次导入 Go 格式。这些能力大多没有对应的斜杠命令。

| 上游提供的宿主能力 | GoPi 对应位置 | 对跨夜运行的实际影响 |
|---|---|---|
| 在最终答复处运行可等待的验收任务 | GoPi 两个引擎提供生命周期事件，Durable advance 根据工具调用和输入队列结算 | 要求“测试通过才结束”时，仍需宿主拥有可恢复的验收步骤。 |
| 按任务拥有子会话，崩溃后按 ownerTaskId 找回原子会话 | GoPi Runtime 能派生、等待、取消子任务；Workspace 提供磁盘会话和分叉 | 并行 worker 如需独立模型上下文，第三方目前须自行关联会话身份、任务回执和取消。 |
| 以会话身份和 cwd 解析工具执行环境 | GoPi 内置 codingtools.New 在构造时绑定本地 cwd，也允许应用替换整个工具 | 当任务要在宿主与容器间选择、或各自使用独立文件系统时，执行环境由嵌入方负责。 |
| 按 run 限制工具轮数，按模型/工具归集 usage | GoPi 有故障重试上限、工具和压缩的回执、压缩用量查询 | 控制无限工具循环、总时长或总费用还需要任务级规则。上游 maxTurns 也需要与跨 run 的总预算配合。 |

[GoPi Runtime](/Users/boobyyang/.t3/projects/gopi/durable/doc.go) · [本地编码工具](/Users/boobyyang/.t3/projects/gopi/codingtools/tools.go:57) · [上游轮数和执行环境](/tmp/gopi-research.F8oZz1Do/pi/packages/durable/README.md:505) · [上游任务所有权](/tmp/gopi-research.F8oZz1Do/pi/packages/durable/README.md:882)

## 三种宿主露出的额外能力

| 用户可验收的问题 | Codex | Claude Code | agy | GoPi 内建交付 |
|---|---|---|---|---|
| 模型认为做完时，谁检查条件并继续 | /goal | /goal；/verify 是随产品提供的 skill | /goal | 工具回合、重试、队列、resume 都有；没有内建的持久目标与关口。 |
| 探索、做计划、执行之间，权限怎么变 | /plan、/permissions | /plan、/permissions、/sandbox | /plan、/permissions | 可指定参与的工具，扩展可拒绝调用；没有用户可配置的同等计划与运行授权流程。Codemode 限制的是脚本环境，宿主暴露的 bash 仍有自己的权限。 |
| 合上交互界面后谁继续，回来如何接管 | /ps 管后台终端；/agents 在本机版打开 agent 管理 | /background 脱离当前终端；/tasks 可查看后台工作 | /tasks 管后台 shell；/schedule 可唤醒 agent | Go SDK 有后台根任务、时钟、状态订阅；CLI 可以由外部进程管理器重开。没有内建 detach、列出运行、重新附着以及重启拉起这一套。 |
| 一个任务能否把验收交给独立上下文 | /agents、/review | /subtask、/code-review | /swarm 含 workers 和 verifier | 可写等待子任务的 Go 工具，或在另一个会话发起审查。GoPi 当前不附带可直接调用并重开关联的子代理会话。Pi Durable 已提供按 ownerTaskId 创建和找回 child conversation 的 API。 |
| 实际改了什么，哪一步可以撤回 | /diff、/review | /diff、/rewind 可选代码或对话 | /diff；/rewind 文档描述的是对话 | 工具记录展示单次 edit diff；Git 可经 bash 调用。没有原生的整轮变更归属、审查视图或工作区检查点。 |
| 时间、token、失败重试花在哪儿 | /status | /context、/usage | /context、/usage | 有当前占用估算、单次事件、历史用量和压缩账目；没有同一份全任务用量与停止预算。Pi Durable 有按模型和工具汇总的账目，以及每次 run 的 maxTurns。 |

本机 Codex 0.171.0 菜单实查 /goal、/ps、/agents、/plan、/review、/diff、/permissions。Claude 和 agy 按官方命令说明核对。各产品提供的账号、计费、IDE、语音或云端协作命令服务于各自产品，对本机 Magpie 编码工作流可以省去。远程定时调度、隔离多个自行修改代码的代理、整次任务的文件回滚也各有单独的工程成本。

[Codex 本机菜单](/tmp/gopi-harness-capabilities.WAtc57/codex-local.txt) · [Codex 文档](https://developers.openai.com/codex/cli/slash-commands/) · [Claude Code 文档](https://code.claude.com/docs/en/commands) · [agy 文档](https://antigravity.google/docs/cli/reference) · [Durable 运行时](/Users/boobyyang/.t3/projects/gopi/durable/doc.go) · [上游子会话所有权](/tmp/gopi-research.F8oZz1Do/pi/packages/durable/README.md:882) · [上游用量](/tmp/gopi-research.F8oZz1Do/pi/packages/durable/README.md:1012)

## 供跨夜任务讨论的最小问题

给一个本地仓库和一个可执行验收条件；用户关掉 TUI。验收失败时还能继续，超预算、有不可判定的外部操作或需要人决定时能停住并说明原因。次日可看到当前状态、最后一次验收的证据、文件改变及下一步。应分别决定谁持有进程、谁判断完成、哪些动作可无人值守执行。单机和一个 agent 就能检验这三件事；是否引入多代理、定时任务或隔离工作树，取决于真实任务。

这次跨夜部分仅对账与受控复现，尚未执行整夜负载。

## 两种内核与功能注册

上游 Pi 1.6.0 的普通 CLI 通过 `createAgentSession` 加载项目资源，构造 agent-core 的 Agent，再包装成 AgentSession。扩展的 `pi.registerCommand` 把用户命令交给 coding-agent。Durable 的宿主在打开 Harness 时传入模型与注册表，注册表收集工具、任务、钩子等定义。实验应用 p2 的 worker 演示了这条启动路径。普通 Pi 的 plan-mode 是注册 /plan 的示例扩展；Durable 的 plan-mode 示例注册 submit_plan 工具和随会话分叉的计划文档。

[普通 SDK](https://github.com/earendil-works/pi/blob/65dda7289b7116dbcf9c1ca50494b023fed391db/packages/coding-agent/src/core/sdk.ts#L191) · [普通命令注册](https://github.com/earendil-works/pi/blob/65dda7289b7116dbcf9c1ca50494b023fed391db/packages/coding-agent/src/core/extensions/loader.ts#L314) · [Durable 宿主](https://github.com/earendil-works/pi/blob/65dda7289b7116dbcf9c1ca50494b023fed391db/apps/p2/src/runtime/worker.ts#L759) · [Durable 计划文档](https://github.com/earendil-works/pi/blob/65dda7289b7116dbcf9c1ca50494b023fed391db/packages/durable/test/examples/26-plan-mode.ts#L28)

GoPi 的 gop 和 god 将同一个 TUI 和命令宿主接到两种 sdk.Conversation 实现。默认模型、轮换清单、项目技能和 MCP 都由宿主加载。已提交的对话树可跨格式分叉；挂起任务、唤醒条件和执行回执属于原数据库。对跨夜目标，决定何时接受成果的规则适合共用，验收进行到哪一步、何时再唤醒则需要引擎承接。
