package memory

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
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

	flags := flag.NewFlagSet("dura "+group+" "+action, flag.ContinueOnError)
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

func runMemoryCommand(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	return runSubcommand(ctx, "memory", args, memoryUsage, stdout, stderr, func(action string, rest []string, flags *flag.FlagSet) (string, any, bool, error) {
		// A leading bare word is the entry text, so `dura memory add "..." --cwd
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
			flags.StringVar(&in.Origin, "origin", "", "调用方名称，如 codex 或 dura")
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
			flags.StringVar(&in.Query, "query", "", "检索关键词")
			flags.StringVar(&in.Target, "target", "", "读取结果中 readKey 指向的原文")
			bindCwdScopeFlags(flags, &in.Cwd, &in.Scope)
			flags.IntVar(&in.Limit, "limit", memoryRecallDefaultLimit, "最多返回条数")
			flags.BoolVar(&in.UseJev, "jev", false, "用 Jev 精判候选")
			flags.IntVar(&in.JevTimeoutMs, "jev-timeout-ms", memoryRecallDefaultJevMS, "Jev 超时毫秒，超时自动降级")
			flags.StringVar(&in.Layer, "layer", "", "限定检索层：topics、summaries 或 daily")
			flags.StringVar(&in.After, "after", "", "起始日期或时间（YYYY-MM-DD 或 RFC3339）")
			flags.StringVar(&in.Before, "before", "", "截止日期或时间（YYYY-MM-DD 或 RFC3339）")
			flags.StringVar(&in.Agent, "agent", "", "按来源 agent/origin 过滤")
			flags.BoolVar(&in.AllProjects, "all-projects", false, "跨项目检索全部主题卡")
			var files string
			flags.StringVar(&files, "files", "", "相关文件，逗号分隔")
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			in.Query = flagOrJoinArgs(in.Query, flags)
			in.Cwd = resolveClientCwd(in.Cwd)
			in.Files = splitList(files)
			return "/memory/recall", in, false, nil
		case "read":
			var target string
			flags.StringVar(&target, "target", "", "读取目标：summary、topics、topics/<slug>.md、summaries/<文件名>.md或 daily/YYYY-MM-DD.md")
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			return "/memory/read", map[string]string{"target": flagOrFirstArg(target, flags)}, false, nil
		case "consolidate":
			flags.Usage = func() {
				_, _ = fmt.Fprintln(stderr, "usage: dura memory consolidate [--scan-sessions] [--rebuild-summary] [--dry-run]")
				_, _ = fmt.Fprintln(stderr)
				_, _ = fmt.Fprintln(stderr, "执行增量整理：静置会话归档到 summaries/，并更新全局常驻薄核 memory_summary.md、主题卡 core/topics/ 。")
				_, _ = fmt.Fprintln(stderr)
				flags.PrintDefaults()
			}
			var in ConsolidateInput
			var quiet int
			var quietSet bool
			flags.BoolVar(&in.ScanSessions, "scan-sessions", false, "先扫描已支持的原生会话，再整理（首次自动跳过历史旧会话）")
			flags.BoolVar(&in.IncludeExisting, "include-existing", false, "配合 --scan-sessions：包含首次扫描前已存在的历史会话")
			flags.BoolVar(&in.RebuildSummary, "rebuild-summary", false, "忽略 Stage 2 水位线，基于已有总览与全部近期会话档案重编薄核与主题卡")
			flags.BoolVar(&in.DryRun, "dry-run", false, "只报告会读到哪些证据，不调模型也不写盘")
			flags.IntVar(&quiet, "quiet-minutes", int(sessionQuietPeriod/time.Minute),
				"会话静置多少分钟后才读，0 表示立即可读")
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
			return "/memory/consolidate", in, false, nil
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
			flags.StringVar(&in.SessionID, "session", "", "可选会话 id（传入时会记录已注入卡和最近提问）")
			flags.StringVar(&in.EventID, "event-id", "", "可选事件 id（区分相同文本的两条消息）")
			bindCwdScopeFlags(flags, &in.Cwd, &in.Scope)
			flags.StringVar(&in.Prompt, "prompt", "", "用户提问正文")
			flags.Float64Var(&in.Threshold, "threshold", topicRouteDefaultThreshold, "Jev noul 命中阈值")
			flags.IntVar(&in.TimeoutMs, "timeout-ms", 0, "路由超时毫秒（0 按模式取默认：Jev 2500 / Chat 5000）")
			if err := parseFlags(flags, rest); err != nil {
				return "", nil, false, err
			}
			in.Prompt = flagOrJoinArgs(in.Prompt, flags)
			in.Cwd = resolveClientCwd(in.Cwd)
			return "/memory/route-topics", in, false, nil
		default:
			memoryUsage(stderr)
			return "", nil, false, fmt.Errorf("未知的 memory 子命令 %q", action)
		}
	})
}

func memoryUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "usage: dura memory <add|context|recall|route-topics|topic|read|consolidate> [flags]")
	_, _ = fmt.Fprintln(w)
	_, _ = fmt.Fprintln(w, "  add                追加一条记忆到 ~/.agents/memory/daily/并登记事件")
	_, _ = fmt.Fprintln(w, "  context            读取全局总览与工作区主题卡")
	_, _ = fmt.Fprintln(w, "  recall             检索主题卡、会话摘要和日记，或按 target 读取全文")
	_, _ = fmt.Fprintln(w, "  route-topics       增量 Jev 全文主题卡路由（调试或被 UserPromptSubmit/PreInvocation 调用）")
	_, _ = fmt.Fprintln(w, "  topic              主题卡生命周期管理：list、retire（归档不删盘）、merge、restore")
	_, _ = fmt.Fprintln(w, "  read               读取 summary、topics、topics/<slug>.md、topics/archive/<slug>.md、summaries/<文件>.md或 daily/YYYY-MM-DD.md")
	_, _ = fmt.Fprintln(w, "  consolidate        两阶段增量整理：归档会话 summaries/、更新全局薄核、主题卡")
	_, _ = fmt.Fprintln(w)
	_, _ = fmt.Fprintln(w, `Run "dura memory <subcommand> -h" for its flags.`)
}

func topicUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "usage: dura memory topic <list|retire|merge|restore> [flags]")
	_, _ = fmt.Fprintln(w)
	_, _ = fmt.Fprintln(w, "  list     列出所有活跃主题卡与已归档主题卡")
	_, _ = fmt.Fprintln(w, "  retire   将活跃主题卡移入 core/topics/archive/ 腾出槽位（不删自增真源）")
	_, _ = fmt.Fprintln(w, "  merge    将 --from 融合进 --into 后归档 --from 到 core/topics/archive/")
	_, _ = fmt.Fprintln(w, "  restore  将已归档主题卡恢复回活跃槽位")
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
