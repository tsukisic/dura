package memory

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

// The memory CLI is the same facade the MCP server offers, for a harness that
// would rather shell out or paste a hook script than speak MCP. Both go through
// memoryAccess, so a running menu bar app and a bare CLI share one database.

func runSubcommand(
	ctx context.Context,
	group string,
	args []string,
	usage func(io.Writer),
	stdout, stderr io.Writer,
	build func(action string, rest []string, flags *flag.FlagSet) (path string, req any, handled bool, err error),
) error {
	if len(args) == 0 {
		usage(stderr)
		return fmt.Errorf("%s 需要一个子命令", group)
	}
	action, rest := args[0], args[1:]
	switch action {
	case "-h", "--help", "help":
		usage(stdout)
		return nil
	}
	access, err := openMemoryAccess()
	if err != nil {
		return err
	}
	defer access.close()

	flags := flag.NewFlagSet("Control "+group+" "+action, flag.ContinueOnError)
	flags.SetOutput(stderr)
	path, req, handled, err := build(action, rest, flags)
	if err != nil || handled {
		return err
	}
	return callAndPrint(ctx, access, path, req, stdout)
}

func flagOrFirstArg(val string, flags *flag.FlagSet) string {
	if val == "" && flags.NArg() > 0 {
		return flags.Arg(0)
	}
	return val
}

func flagOrJoinArgs(val string, flags *flag.FlagSet) string {
	if strings.TrimSpace(val) == "" && flags.NArg() > 0 {
		return strings.Join(flags.Args(), " ")
	}
	return val
}

func bindCwdScopeFlags(flags *flag.FlagSet, cwd, scope *string) {
	flags.StringVar(cwd, "cwd", "", "工作目录，默认当前目录")
	flags.StringVar(scope, "scope", "", "显式 scope")
}

// RunMemoryCLI is the exported `dura memory <subcommand>` entry point.
func RunMemoryCLI(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	return runMemoryCommand(ctx, args, stdout, stderr)
}

// RunWatchCLI is the exported `dura watch <subcommand>` entry point.
func RunWatchCLI(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	return runWatchCommand(ctx, args, stdout, stderr)
}

// RunInboxCLI is the exported `dura inbox <subcommand>` entry point.
func RunInboxCLI(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	return runInboxCommand(ctx, args, stdout, stderr)
}

func runMemoryCommand(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) > 0 && args[0] == "migrate-control-db" {
		return runMigrateControlDBCommand(ctx, args[1:], stdout, stderr)
	}
	return runSubcommand(ctx, "memory", args, memoryUsage, stdout, stderr, func(action string, rest []string, flags *flag.FlagSet) (string, any, bool, error) {
		// A leading bare word is the entry text, so `Control memory add "..." --cwd
		// <dir>` reads the way it is typed. Flags after it still parse: the word is
		// taken out before the flag set sees it.
		positionalText := ""
		if action == "add" && len(rest) > 0 && !strings.HasPrefix(rest[0], "-") {
			positionalText, rest = rest[0], rest[1:]
		}
		switch action {
		case "add":
			var in MemoryAddInput
			flags.StringVar(&in.Text, "text", "", "记忆正文（必填）")
			flags.StringVar(&in.Title, "title", "", "一行标题")
			flags.StringVar(&in.Kind, "kind", "note", "记忆类型：note、decision、fact、preference、failure、success、task、hint")
			bindCwdScopeFlags(flags, &in.Cwd, &in.Scope)
			flags.StringVar(&in.Source, "source", "cli", "来源标记")
			flags.StringVar(&in.Origin, "origin", "", "调用方名称，如 claude-code、codex")
			flags.StringVar(&in.Session, "session", "", "上游会话 id")
			flags.IntVar(&in.Turn, "turn", 0, "会话轮次")
			var files string
			flags.StringVar(&files, "files", "", "相关文件，逗号分隔")
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			if strings.TrimSpace(in.Text) == "" {
				if positionalText != "" {
					in.Text = positionalText
				} else if joined := flagOrJoinArgs("", flags); joined != "" {
					in.Text = joined
				} else {
					return "", nil, false, errors.New("memory add 需要 --text 或直接给出正文")
				}
			}
			in.Cwd = resolveClientCwd(in.Cwd)
			in.Files = splitList(files)
			return "/memory/add", in, false, nil
		case "context":
			var in struct {
				Cwd   string `json:"cwd"`
				Scope string `json:"scope"`
			}
			bindCwdScopeFlags(flags, &in.Cwd, &in.Scope)
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			in.Cwd = resolveClientCwd(in.Cwd)
			return "/memory/context", in, false, nil
		case "recall":
			var in MemoryRecallInput
			flags.StringVar(&in.Query, "query", "", "当前症状、报错或问题")
			bindCwdScopeFlags(flags, &in.Cwd, &in.Scope)
			flags.StringVar(&in.Mode, "mode", "anchor", "anchor（默认）或 all")
			flags.IntVar(&in.Limit, "limit", memoryRecallDefaultLimit, "最多返回条数")
			flags.BoolVar(&in.UseJev, "jev", false, "用 Jev 精判候选")
			flags.IntVar(&in.JevTimeoutMs, "jev-timeout-ms", memoryRecallDefaultJevMS, "Jev 超时毫秒，超时自动降级")
			var files string
			flags.StringVar(&files, "files", "", "相关文件，逗号分隔")
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			in.Query = flagOrJoinArgs(in.Query, flags)
			in.Cwd = resolveClientCwd(in.Cwd)
			in.Files = splitList(files)
			return "/memory/recall", in, false, nil
		case "hook-check":
			var in HookCheckInput
			var nudgeWindow int
			flags.StringVar(&in.SessionID, "session", "", "会话 id（必填）")
			flags.StringVar(&in.EventID, "event-id", "", "可选事件 id（跨进程幂等去重与结果重取）")
			bindCwdScopeFlags(flags, &in.Cwd, &in.Scope)
			flags.StringVar(&in.ToolName, "tool", "", "工具名")
			flags.StringVar(&in.ToolArgsSummary, "args", "", "工具参数摘要")
			flags.StringVar(&in.ErrorText, "error", "", "工具错误输出，非空立即触发")
			flags.IntVar(&in.WindowSize, "window", memoryHookDefaultWindow, "全量滑窗大小")
			flags.IntVar(&nudgeWindow, "nudge-window", memoryHookDefaultNudgeWindow, "轻量提醒滑窗大小，0 关闭")
			flags.BoolVar(&in.UseJev, "jev", false, "用 Jev 精判候选")
			flags.IntVar(&in.JevTimeoutMs, "jev-timeout-ms", memoryRecallDefaultJevMS, "Jev 超时毫秒")
			var files string
			flags.StringVar(&files, "files", "", "相关文件，逗号分隔")
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			in.NudgeWindow = &nudgeWindow
			in.Cwd = resolveClientCwd(in.Cwd)
			in.Files = splitList(files)
			return "/memory/hook-check", in, false, nil
		case "trace":
			var id string
			flags.StringVar(&id, "id", "", "记忆 id")
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			return "/memory/trace", map[string]string{"memoryId": flagOrFirstArg(id, flags)}, false, nil
		case "read":
			var target string
			flags.StringVar(&target, "target", "", "读取目标：summary、topics、topics/<slug>.md、summaries/<文件名>.md、profile、index、head 或 daily/YYYY-MM-DD.md")
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			return "/memory/read", map[string]string{"target": flagOrFirstArg(target, flags)}, false, nil
		case "consolidate":
			flags.Usage = func() {
				fmt.Fprintln(stderr, "usage: Control memory consolidate [--scan-sessions] [--rebuild-summary] [--dry-run] [--scope <scope>]")
				fmt.Fprintln(stderr)
				fmt.Fprintln(stderr, "执行增量整理：静置会话归档到 summaries/，并更新全局常驻薄核 memory_summary.md、主题卡 core/topics/ 与避坑锚点。")
				fmt.Fprintln(stderr)
				flags.PrintDefaults()
			}
			var in ConsolidateInput
			var quiet int
			var quietSet bool
			flags.BoolVar(&in.ScanSessions, "scan-sessions", false, "先扫描四大家原生会话，再整理（首次自动跳过历史旧会话）")
			flags.BoolVar(&in.IncludeExisting, "include-existing", false, "配合 --scan-sessions：包含首次扫描前已存在的历史会话")
			flags.BoolVar(&in.RebuildSummary, "rebuild-summary", false, "忽略 Stage 2 水位线，基于已有总览与全部近期会话档案重编薄核与主题卡")
			flags.BoolVar(&in.DryRun, "dry-run", false, "只报告会读到哪些证据，不调模型也不写盘")
			flags.IntVar(&quiet, "quiet-minutes", int(sessionQuietPeriod/time.Minute),
				"会话静置多少分钟后才读，0 表示立即可读")
			flags.IntVar(&in.MaxStep, "max-step", 6, "模型最多几步（含只读工具调用）")
			var scopes string
			flags.StringVar(&scopes, "scope", "", "只整理指定 scope，逗号分隔")
			if helpRequested(rest) {
				flags.Usage()
				return "", nil, true, nil
			}
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			flags.Visit(func(f *flag.Flag) {
				if f.Name == "quiet-minutes" {
					quietSet = true
				}
			})
			if quietSet {
				in.QuietMinutes = &quiet
			}
			in.Scopes = splitList(scopes)
			return "/memory/consolidate", in, false, nil
		case "proposals":
			if len(rest) == 0 || helpRequested(rest) {
				proposalsUsage(stdout)
				if len(rest) == 0 {
					return "", nil, false, errors.New("proposals 需要 list、read、apply 或 reject")
				}
				return "", nil, true, nil
			}
			sub, subArgs := rest[0], rest[1:]
			in := ProposalsInput{Action: sub}
			flags.StringVar(&in.ID, "id", "", "提案 id")
			flags.StringVar(&in.Status, "status", "", "list 的状态过滤：pending、applied、rejected、all")
			if err := parseFlags(flags, subArgs); err != nil {
				return "", nil, false, err
			}
			in.ID = flagOrFirstArg(in.ID, flags)
			if sub != "list" && strings.TrimSpace(in.ID) == "" {
				return "", nil, false, errors.New("需要提案 id")
			}
			return "/memory/proposals", in, false, nil
		case "topic":
			if len(rest) == 0 || helpRequested(rest) {
				topicUsage(stdout)
				if len(rest) == 0 {
					return "", nil, false, errors.New("topic 需要 list、retire、merge 或 restore")
				}
				return "", nil, true, nil
			}
			sub, subArgs := rest[0], rest[1:]
			in := TopicManageInput{Action: sub}
			flags.StringVar(&in.Slug, "slug", "", "主题卡 slug（retire / restore）")
			flags.StringVar(&in.From, "from", "", "待合并来源主题卡 slug（merge）")
			flags.StringVar(&in.Into, "into", "", "合并目标主题卡 slug（merge）")
			flags.StringVar(&in.Reason, "reason", "", "归档或合并原因")
			flags.BoolVar(&in.Force, "force", false, "允许归档或合并标记 always: true 的卡")
			flags.BoolVar(&in.NoLLM, "no-llm", false, "合并时跳过模型语义融合，直接拼接正文")
			if err := parseFlags(flags, subArgs); err != nil {
				return "", nil, false, err
			}
			if sub == "retire" || sub == "archive" || sub == "restore" {
				in.Slug = flagOrFirstArg(in.Slug, flags)
			}
			return "/memory/topic", in, false, nil
		case "route-topics":
			var in TopicRouteInput
			flags.StringVar(&in.SessionID, "session", "", "可选会话 id（传入时会记录首轮已路由并防重复）")
			flags.StringVar(&in.EventID, "event-id", "", "可选事件 id（跨进程幂等重取同一份路由结果）")
			bindCwdScopeFlags(flags, &in.Cwd, &in.Scope)
			flags.StringVar(&in.Prompt, "prompt", "", "用户首条提问正文")
			flags.Float64Var(&in.Threshold, "threshold", topicRouteDefaultThreshold, "Jev noul 命中阈值")
			flags.IntVar(&in.TimeoutMs, "timeout-ms", topicRouteDefaultTimeoutMS, "Jev 路由超时毫秒")
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			in.Prompt = flagOrJoinArgs(in.Prompt, flags)
			in.Cwd = resolveClientCwd(in.Cwd)
			return "/memory/route-topics", in, false, nil
		case "invalidate":
			var id string
			flags.StringVar(&id, "id", "", "记忆 id（如 m_...）")
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			id = flagOrFirstArg(id, flags)
			if strings.TrimSpace(id) == "" {
				return "", nil, false, errors.New("需要记忆 id（如 m_...）")
			}
			return "/memory/invalidate", memoryIDRequest{MemoryID: id}, false, nil
		default:
			memoryUsage(stderr)
			return "", nil, false, fmt.Errorf("未知的 memory 子命令 %q", action)
		}
	})
}

func memoryUsage(w io.Writer) {
	fmt.Fprintln(w, "usage: dura memory <add|context|recall|hook-check|route-topics|topic|trace|read|consolidate|proposals|invalidate|migrate-control-db> [flags]")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "  add                追加一条记忆到 ~/.agents/memory/daily/，并立即生效")
	fmt.Fprintln(w, "  context            切面 A：全局常驻薄核 + 按工作区匹配的主题卡 + 当前目录补充记录")
	fmt.Fprintln(w, "  recall             切面 B：检索历史失败锚点，mode=all 时跨全库检索活跃修订、主题卡与会话档案")
	fmt.Fprintln(w, "  hook-check         滑窗状态机：未满滑窗且无报错时极低开销返回")
	fmt.Fprintln(w, "  route-topics       首轮 Jev 全文主题卡路由（调试或被 UserPromptSubmit/PreInvocation 调用）")
	fmt.Fprintln(w, "  topic              主题卡生命周期管理：list、retire（归档不删盘）、merge、restore")
	fmt.Fprintln(w, "  trace              查看某条记忆的完整修订链与锚点")
	fmt.Fprintln(w, "  read               读取 summary、topics、topics/<slug>.md、topics/archive/<slug>.md、summaries/<文件>.md、profile、index、head 或 daily/YYYY-MM-DD.md")
	fmt.Fprintln(w, "  consolidate        两阶段增量整理：归档会话 summaries/、更新全局薄核、主题卡与避坑锚点")
	fmt.Fprintln(w, "  proposals          列出、查看、确认或拒绝显式记忆整理产生的删除/规则/跨 scope 提案")
	fmt.Fprintln(w, "  invalidate         作废一条活跃记忆（从活跃修订移除，保留修订历史可溯源）")
	fmt.Fprintln(w, "  migrate-control-db 用 SQLite VACUUM INTO 安全迁移旧 Control 数据库并可选导入 preferences.json")
	fmt.Fprintln(w)
	fmt.Fprintln(w, `Run "dura memory <subcommand> -h" for its flags.`)
}

func runMigrateControlDBCommand(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("dura memory migrate-control-db", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var opts MigrateOptions
	flags.StringVar(&opts.FromDB, "from", "", "源 Control SQLite 数据库路径（必填）")
	flags.StringVar(&opts.ToDB, "to", "", "目标 Dura SQLite 数据库路径（必填）")
	flags.StringVar(&opts.ImportPrefsPath, "import-prefs", "", "可选：旧 Control preferences.json 路径，导入模型与调度配置")
	flags.StringVar(&opts.ConfigOutPath, "config-out", "", "可选：导出 Dura config.json 路径（默认与 --to 同目录下的 config.json）")
	flags.BoolVar(&opts.Force, "force", false, "目标数据库已存在时覆盖")
	if helpRequested(args) {
		fmt.Fprintln(stderr, "usage: dura memory migrate-control-db --from <db> --to <db> [--import-prefs <preferences.json>] [--config-out <config.json>] [--force]")
		flags.PrintDefaults()
		return nil
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	report, err := MigrateControlDB(ctx, opts)
	if err != nil {
		return err
	}
	pretty, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "%s\n", pretty)
	return err
}

func topicUsage(w io.Writer) {
	fmt.Fprintln(w, "usage: Control memory topic <list|retire|merge|restore> [flags]")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "  list     列出所有活跃主题卡与已归档主题卡")
	fmt.Fprintln(w, "  retire   将活跃主题卡移入 core/topics/archive/ 腾出槽位（不删自增真源）")
	fmt.Fprintln(w, "  merge    将 --from 融合进 --into 后归档 --from 到 core/topics/archive/")
	fmt.Fprintln(w, "  restore  将已归档主题卡恢复回活跃槽位")
}

func runWatchCommand(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	return runSubcommand(ctx, "watch", args, watchUsage, stdout, stderr, func(action string, rest []string, flags *flag.FlagSet) (string, any, bool, error) {
		switch action {
		case "add":
			var in WatcherInput
			flags.StringVar(&in.Kind, "kind", "notify", "哨兵类型：remember、notify、inbox")
			flags.StringVar(&in.Scope, "scope", "", "限定 scope")
			flags.StringVar(&in.Name, "name", "", "短名称")
			flags.StringVar(&in.Condition, "condition", "", "自然语言条件")
			flags.BoolVar(&in.Once, "once", false, "命中一次后失效")
			flags.IntVar(&in.Cooldown, "cooldown", 0, "冷却秒数")
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			in.Condition = flagOrJoinArgs(in.Condition, flags)
			return "/watch/add", in, false, nil
		case "list":
			var scope string
			flags.StringVar(&scope, "scope", "", "只看某个 scope")
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			return "/watch/list", map[string]string{"scope": scope}, false, nil
		case "remove":
			var id string
			flags.StringVar(&id, "id", "", "哨兵 id")
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			return "/watch/delete", map[string]string{"id": flagOrFirstArg(id, flags)}, false, nil
		case "check":
			var in WatcherCheckInput
			var scopes string
			flags.BoolVar(&in.DryRun, "dry-run", false, "只判别，不改库不发通知")
			flags.Float64Var(&in.Threshold, "threshold", watcherDefaultThreshold, "命中所需置信度")
			flags.StringVar(&scopes, "scope", "", "只检查指定 scope，逗号分隔；留空检查全部活跃 scope")
			if helpRequested(rest) {
				flags.Usage()
				return "", nil, true, nil
			}
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			in.Scopes = splitList(scopes)
			return "/watch/check", in, false, nil
		default:
			watchUsage(stderr)
			return "", nil, false, fmt.Errorf("未知的 watch 子命令 %q", action)
		}
	})
}

func watchUsage(w io.Writer) {
	fmt.Fprintln(w, "usage: Control watch <add|list|remove|check> [flags]")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "  add     登记一条延迟语义哨兵，如 --condition \"项目一阶段完成后提醒复盘\"")
	fmt.Fprintln(w, "  list    列出哨兵")
	fmt.Fprintln(w, "  remove  删除哨兵")
	fmt.Fprintln(w, "  check   用 Jev 批量判别活跃哨兵，命中的按类型写 inbox 或通知")
}

func runInboxCommand(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	return runSubcommand(ctx, "inbox", args, inboxUsage, stdout, stderr, func(action string, rest []string, flags *flag.FlagSet) (string, any, bool, error) {
		switch action {
		case "list":
			var status string
			var limit int
			flags.StringVar(&status, "status", "pending", "状态：pending、acked、dismissed、all")
			flags.IntVar(&limit, "limit", 50, "最多条数")
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			return "/inbox/list", map[string]any{"status": status, "limit": limit}, false, nil
		case "ack", "dismiss":
			var id string
			flags.StringVar(&id, "id", "", "条目 id")
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			return "/inbox/" + action, map[string]string{"id": flagOrFirstArg(id, flags)}, false, nil
		case "push":
			var in InboxInput
			flags.StringVar(&in.Title, "title", "", "标题（必填）")
			flags.StringVar(&in.Body, "body", "", "正文")
			flags.StringVar(&in.Source, "source", "", "来源标记")
			flags.StringVar(&in.Scope, "scope", "", "scope")
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			return "/inbox/push", in, false, nil
		default:
			inboxUsage(stderr)
			return "", nil, false, fmt.Errorf("未知的 inbox 子命令 %q", action)
		}
	})
}

func inboxUsage(w io.Writer) {
	fmt.Fprintln(w, "usage: Control inbox <list|ack|dismiss|push> [flags]")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "  list     拉取待办（默认 pending，新到旧）")
	fmt.Fprintln(w, "  ack      标记已完成")
	fmt.Fprintln(w, "  dismiss  丢弃")
	fmt.Fprintln(w, "  push     写入一条供更重的 agent 执行")
}

// helpRequested reports whether args ask for help, so a subcommand with a
// side effect can print usage instead of running.
func helpRequested(args []string) bool {
	for _, arg := range args {
		if arg == "-h" || arg == "--help" {
			return true
		}
	}
	return false
}

func proposalsUsage(w io.Writer) {
	fmt.Fprintln(w, "usage: Control memory proposals <list|read|apply|reject> [-id <id>]")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "  list    列出提案，--status pending|applied|rejected|all")
	fmt.Fprintln(w, "  read    查看一个提案的正文")
	fmt.Fprintln(w, "  apply   确认执行：删除提案把活跃修订标为归档，规则提案写成活跃修订")
	fmt.Fprintln(w, "  reject  拒绝，记忆不受影响")
}

// parseFlags parses flags, keeping positional arguments for the command to
// treat as its text.
func parseFlags(flags *flag.FlagSet, args []string) error {
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	return nil
}

func splitList(value string) []string {
	var out []string
	for _, part := range strings.Split(value, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

// callAndPrint writes the JSON reply and nothing else: a hook consumes it.
func callAndPrint(ctx context.Context, access *memoryAccess, path string, request any, stdout io.Writer) error {
	var raw json.RawMessage
	if err := access.call(ctx, path, request, &raw); err != nil {
		return err
	}
	var buffer strings.Builder
	if len(raw) > 0 && raw[0] == '[' {
		// A list reply is already compact; a single object is indented so a
		// human reading the terminal can follow it.
		buffer.Write(raw)
	} else {
		var value any
		if err := json.Unmarshal(raw, &value); err != nil {
			return err
		}
		pretty, err := json.MarshalIndent(value, "", "  ")
		if err != nil {
			return err
		}
		buffer.Write(pretty)
	}
	buffer.WriteString("\n")
	_, err := io.WriteString(stdout, buffer.String())
	return err
}

// runMCPCommand serves MCP over stdio. Opening the access is deferred to
// runMCP, so a broken database reports on stderr rather than by printing a
// non-JSON line on the protocol channel.
func runMCPCommand(ctx context.Context, args []string) error {
	if len(args) > 0 && args[0] != "-h" && args[0] != "--help" {
		return fmt.Errorf("未知参数 %q", args[0])
	}
	if len(args) > 0 {
		fmt.Fprintln(os.Stdout, "usage: Control mcp\n\n以换行分隔的 JSON-RPC 2.0 在 stdio 上提供 6 个记忆工具。")
		return nil
	}
	return runMCP(ctx, os.Stdin, os.Stdout)
}
