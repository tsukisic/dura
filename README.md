# GoPi

GoPi 是一个可嵌入的 Go 编码代理。终端使用 Bubble Tea。模型、工具与会话事件共用一套接口，普通会话把历史写入 JSONL，Durable 会话把对话和执行进度写入 SQLite。

## 运行

在 macOS 上使用 Go 1.27.1 或更新版本构建。常用的四个工具是 read、bash、edit 和 write。启用 grep 和 find 时，分别需要 PATH 中的 rg 和 fd（或 fdfind）。

```sh
go build -o gopi ./cmd/gopi
./gopi --help

./gopi connect http://127.0.0.1:3425/v1
./gopi
./gopi --engine durable --session-id review -p '请读取 README.md 并列出启动方式'
./gopi --engine durable --session-id review -p '把上面的步骤压缩成一句话'
```

### 安装短命令

在仓库根目录运行以下命令。`bin` 取一个你自己的、已在 `PATH` 中的目录。

```sh
bin="$HOME/.local/bin"
mkdir -p "$bin" &&
  go build -o "$bin/gopi" ./cmd/gopi &&
  ln -sfn gopi "$bin/gop" &&
  ln -sfn gopi "$bin/god"
```

`gop` 等同于为本次启动指定 `--engine session`（JSONL），`god` 指定 `--engine durable`（SQLite）。两者共用 `gopi` 的可执行文件、子命令和配置。用 `-c`（`--continue`）或 `-r`（`--resume`）启动时，候选会话按本次选择的引擎筛选。显式 `--engine` 可覆盖短命令的选择，例如 `god --engine session -c`。

`gopi` 创建会话时默认使用 JSONL。启动时省略 `--engine`，`gopi --continue` 和 `gopi --resume` 会在两种格式中选择，`gopi --session PATH` 会识别已有文件的格式。进入 TUI 后，任一入口都能用 `/resume` 切换到任一格式，新会话沿用切换后的引擎。

重复执行上面的命令即可更新本地构建。通过带版本的 `go install` 安装的 `gopi` 也可使用同样两个链接，重新运行安装命令即可更新。

`gopi connect` 读取网关的 `/v1/models`，把连接保存到个人 `models.json`。默认名称为 `gateway`。用 `./gopi --list-models gateway/` 查看目录，用 `./gopi --model gateway/codex/gpt-6.2-sol` 选择指定模型。新会话省略 `--model` 时，使用默认网关目录的第一项。更换网关时用 `--provider NAME` 保存为另一个连接，原有模型选择器仍指向原网关。

模型声明 Responses 或 Chat Completions 原生端点时，GoPi 据此路由。否则使用网关的默认协议，连接时可用 `--api openai-completions` 覆盖默认的 Responses。个人 `models.json` 的 `providers` 和 `modelOverrides` 可以覆盖发现的模型属性。首次连接需要访问目录。后续发现失败时，可以显式指定模型并使用模型配置中的协议和地址。

需要认证的网关可在连接时用 `--api-key-env VAR` 指定保存密钥的环境变量。显式直连仍可用 `--base-url`、`--api` 和 `--model`，或设置对应的 `GOPI_BASE_URL`、`GOPI_API`、`GOPI_MODEL`。自定义直连读取 `--api-key` 或 `GOPI_API_KEY`，公开服务也可使用相应的 `OPENAI_API_KEY` 或 `DEEPSEEK_API_KEY`。

输入 `/` 会在编辑框上方列出最多六个候选，按字母排序。用 ↑↓ 移动，Enter 确认高亮项，Tab 将候选填入草稿，Esc 收起菜单。需要路径或其他输入的命令可在草稿中补齐参数。

在 `/model` 输入模型名搜索。Enter 切换当前会话的模型，Ctrl+T 调整高亮模型的推理档位。`/effort` 可查看或修改当前模型的档位。`/new` 继承当前会话的模型与推理档位。完整命令和快捷键见 `/hotkeys`。

| 日常操作 | 用法 |
|---|---|
| 看这次会话花了多少 | `/session` 显示历史消息和工具次数、输入输出 token、缓存及各模型费用。价格缺失时显示 unknown，已知模型的费用仍可查。 |
| 指定摘要保留什么 | `/compact 保留失败原因和已排除方案`，省略文字使用默认摘要。 |
| 打开其他项目的会话 | `/resume` 默认显示当前项目，Tab 切换到全部项目，再按名称、路径或会话 ID 搜索。 |
| 导入 GoPi 历史 | `/import PATH` 保留源会话 ID 和工作目录，选择 `/export` 可以再导出 JSONL 或 HTML。 |
| 收集终端显示问题 | `/debug` 将窗口尺寸、滚动位置和当前对话视口写入本机临时 JSON 文件。返回的路径可直接打开，文件可能含屏上可见的会话内容。 |

```sh
git diff | ./gopi -p '总结改动'
./gopi -p @README.md '指出配置示例'
./gopi --tools read,grep,find,ls --mode json '找出创建会话的入口'
./gopi --continue
./gopi --resume
./gopi --session review
./gopi --fork review --session-id review-branch
./gopi --export history.jsonl history.html
```

`GOPI_HOME` 指定用户配置和默认会话的根目录，默认取用户主目录下的 `.gopi`。会话按工作目录分组。项目的 `.gopi` 可包含设置、`models.json`、`SYSTEM.md`、`APPEND_SYSTEM.md` 和技能。用 `gopi --trust yes` 为当前目录保存信任决定，用 `gopi --trust no` 撤销。项目上下文从目录层级内的指令文件读取。

### 工作区信任、系统提示词和技能

进入交互界面后，`/trust` 显示当前目录、最近一次保存的决定（含继承来源），以及本次会话实际采用的信任状态。可以选择信任当前目录、信任父目录或不信任。保存后重启 GoPi 应用变更。

| 用途 | 配置位置或入口 |
| --- | --- |
| 替换内建编码提示词 | 个人配置根目录的 `SYSTEM.md`，或可信项目的 `.gopi/SYSTEM.md`。项目文件优先，本次启动还可用 `--system-prompt` 覆盖。 |
| 追加固定指令 | 对应目录的 `APPEND_SYSTEM.md`。可信项目的同名文件优先，`--append-system-prompt` 继续追加。 |
| 项目开发约定 | 从目录层级读取 `AGENTS.md` 等项目指令。用 `--no-context-files` 跳过。 |
| 自动发现个人技能 | 个人配置根目录的 `skills/`、操作系统用户主目录的 `.agents/skills/`。 |
| 自动发现项目技能 | 信任后的项目 `.gopi/skills/` 和沿祖先查找的 `.agents/skills/`。Git 仓库以最近的仓库根为查找边界。 |
| 查看技能和设置补全 | 在 `/settings → Skills` 按路径查看。单独关闭 `Skill command autocomplete` 会隐藏建议，已启用的技能仍可手动输入 `/skill:名称` 调用。 |

`--session` 接受文件路径、完整 ID 或唯一 ID 前缀。ID 先匹配当前项目。其他项目的会话需要终端确认后复制到当前项目，脚本可直接用 `--fork ID`。传入 `./new.jsonl` 或 `./new.sqlite` 可创建显式路径的会话。

`-v` 显示构建版本。`--offline` 或 `GOPI_OFFLINE=1` 跳过网关模型目录发现。模型请求仍可访问配置的服务。

默认的全屏模式下，Ctrl+F 搜索当前对话，Enter 和 Shift+Enter 切换匹配项，Ctrl+↑ 和 Ctrl+↓ 跳到前后提问。Ctrl+O 展开工具预览，可查看命令输出或逐行核对文件改动。模型重试时，界面显示倒计时并将错误留在当前终端对话中。

提问单独占一条色带，回复按段落显示。工具结果缩进到对应动作下，Ctrl+T 可查看模型返回的思考内容。全屏模式支持滚轮或触控板滚动、双击选词、跨行拖选；松开鼠标即复制，Ctrl+C 可再次复制选区。普通模式使用终端原生滚动历史和选择手势。支持 OSC 8 的终端可按自身的链接手势打开蓝色链接标签（macOS 通常为 ⌘ 点击）。相对文件链接按当前会话的工作目录解析。

`--tui-mode regular` 将已完成的内容写入终端滚动历史。退出保存过的会话时，最后会显示恢复命令。

## 嵌入会话

应用创建 `agent.Provider` 和 `[]agent.Tool`，将它们交给 `sdk.Config`。普通执行使用 `session.New(cfg)` 或 `session.Open(ctx, path, cfg)`，可恢复执行使用 `durablesession.Open(ctx, path, cfg)`。Durable 调用方拥有返回值并在退出时调用 `Close`。两种会话都实现 `sdk.Conversation`。

自定义模型接口可以通过实现 `agent.ModelRetryError` 的错误报告暂时性故障和建议等待时间。比如服务要求 17 秒后重试，两种内核都能读取这个值并应用当前重试策略。

```go
func ask(ctx context.Context, c sdk.Conversation, prompt string) error {
    unsubscribe := c.Subscribe(func(event agent.Event) {
        if event.Type == agent.EventMessageDelta && event.Block != nil {
            fmt.Print(event.Block.Text)
        }
    })
    defer unsubscribe()
    return c.PromptMessage(ctx, agent.Message{
        Role: "user", Content: []agent.Block{{Type: "text", Text: prompt}},
    })
}
```

自定义内核可以实现 `sdk.MessageQueue` 接收排队的文字和图片，实现 `sdk.Resumer` 恢复已有会话，实现 `sdk.Compactor` 压缩较早的历史。TUI 按这些公开接口调用内核。

从第三方 Go module 导入 `github.com/tsukisic/gopi/tui`，把现有会话或自己的 `sdk.Conversation` 交给 Bubble Tea 前端。

```go
import (
    "context"
    "os"

    "github.com/tsukisic/gopi/sdk"
    "github.com/tsukisic/gopi/tui"
)

func show(ctx context.Context, conversation sdk.Conversation) error {
    return tui.Run(ctx, conversation, os.Stdin, os.Stdout, nil)
}
```

取消传给前端的 `ctx` 会退出界面。对于 Durable 会话，取消传给 `PromptMessage` 的上下文会挂起当前工作；调用 `Resume` 或提交下一条提示词时，会先恢复挂起的工作。要终止当前回合，请在运行中调用 `Abort`，已挂起时调用 `AbortPending`。会话由打开它的调用方关闭。

`SetTools` 发布下一次模型请求可用的工具目录，并返回旧目录排空通知。收到通知后可以关闭旧工具使用的进程或连接。

## 独立 Durable SDK

第三方应用可以只导入 `github.com/tsukisic/gopi/durable`。任务由名称、版本和阶段函数组成。阶段可以在一个 SQLite 事务里更新文档、创建子任务并提交下一阶段，或者等待信号和定时器。进程重启后重新注册对应版本，再启动调度器。每个数据库同时由一个运行时持有。

`TaskContext.Tool` 在调用外部工具前持久化意图，在返回后写回执。崩溃发生在两次写入之间时，声明为 safe 的工具用同一个意图 ID 再次执行，unsafe 工具向调用方报告结果未知。第三方可将意图 ID 用作外部系统的幂等键。

`durable.Open(path)` 将任务和文档存入 SQLite 文件。每次调用 `durable.OpenMemory()` 都会创建一个独立的内存数据库；调用 `Close` 后释放数据。两种后端共用任务、事务、信号和文档订阅 API。嵌入式会话可以使用 `durablesession.OpenMemory(ctx, cfg)`，终端可通过 `--engine durable --no-session` 打开内存会话。

后台根任务设置 `Submission.Background`。运行调度器后，`WaitForIdle` 等待前台任务及其子任务，`Wait` 可等待指定的后台任务。可恢复的取消清理由 `TaskDefinition.Abort` 完成，子任务先产生终态回执，父任务再提交清理结果。

订单示例等待批准、调度报价子任务、写收据并订阅文档更新。使用同一个数据库再次运行可检查提交去重。

```sh
go run ./examples/durable -db /tmp/gopi-orders.sqlite
go doc ./durable
go test -race ./...
```

行为参考 [Pi 源码](https://github.com/earendil-works/pi/tree/d4d188646c6bbd5d103238cbd05f1e5c01feb9e4)。

## 会话与配置

- `workspace.Open(ctx, path, engine, cfg)` 为应用提供稳定的会话对象。`Switch` 和终端 `/resume` 根据文件内容识别 JSONL 或 SQLite。切换后沿用订阅，新建和克隆使用当前会话的引擎。
- `--compact-at N` 按估算的输入 token 数触发压缩，`--keep-messages N` 控制保留的最近消息数。`/tree` 可查看压缩前的消息，`/export transcript.jsonl` 导出原生 JSONL 会话树。
- `--list-models` 列出注册模型。个人配置目录内的 `models.json` 可以声明新的模型、端点和别名。在已受信任的项目中，项目目录内的 `.gopi/models.json` 可追加项目配置。
- 在线时通过端点的 `/models` 获取模型列表、协议和 limits，发现结果只保存在进程内。`--offline` 跳过发现。发现失败或离线时，可以用配置中的协议和地址直接请求，例如 `--model gateway/org/model`，或 `--base-url URL --api openai-completions --model MODEL`。不同端点的同名模型通过 `端点名/模型 ID` 区分。
- `--mode json` 首行是带 `version: 4` 的会话记录，后续每行是一个 `agent.Event`。有效工具参数保留其 JSON 类型，截断参数以 JSON 字符串保留原始文本。
