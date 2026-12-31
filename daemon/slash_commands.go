package daemon

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/transcript"
)

const (
	maxBtwContextMessages = 20
	recallTimeout         = 45 * time.Second
	maxRecallSteps        = 5
	maxRecallSummaryBytes = 4000
	maxRecallToolOutBytes = 16 * 1024
	defaultGoalMaxRuns    = 10
	maxLoopVerifyPreview  = 600
)

const btwSystemPrompt = "You are answering a brief side question (/btw) from the user based on the recent conversation context. Answer directly and concisely without invoking tools or modifying session state."

const recallSystemPrompt = "You are Dura's read-only memory recall assistant. Use ONLY the provided read-only memory tools (memory_recall, memory_context) to find concise, high-signal facts, decisions, and pitfalls relevant to the user's query. Cite sources inline for each recalled item (e.g., read keys such as topic card paths, summary filenames, or daily notes returned by the tools). When finished, output ONLY the concise synthesized recall summary body (no <dura-memory> tags) in plain Markdown under 4000 bytes."

// compactKeepLast is the number of recent messages /compact retains; it matches
// the TUI's default so both frontends compact the same way.
const compactKeepLast = 4

// AvailableCommands returns the minimal 9 built-in ACP slash commands exposed
// by durad sessions.
func (h *connSessionHandle) AvailableCommands() []acp.AvailableCommand {
	return []acp.AvailableCommand{
		{
			Name:        "mode",
			Description: "Show or hot-switch execution policy (sandbox mode, network, agents, approval)",
			Input:       &acp.AvailableCommandInput{Hint: "[read-only|workspace-write|danger-full-access] [net=on|off] [agents=on|off] [approval=auto|external|ask]"},
		},
		{
			Name:        "goal",
			Description: "Create a durable goal loop (0-memory parked, same-session, optional verify command)",
			Input:       &acp.AvailableCommandInput{Hint: "[--max-runs N] [--verify \"<cmd>\"] <prompt>"},
		},
		{
			Name:        "loop",
			Description: "Manage recurring scheduled jobs and durable loops (5-field cron, same-session, verify, signal, pause/resume)",
			Input:       &acp.AvailableCommandInput{Hint: "[--same-session|--fresh-session] [--max-runs N] [--verify \"<cmd>\"] [--signal] <schedule> <prompt> | list | status <id> | pause <id> | resume <id> | signal <id> [payload] | delete <id>"},
		},
		{
			Name:        "daemon",
			Description: "Inspect durad status, scheduled jobs, or approve needs_attention runs",
			Input:       &acp.AvailableCommandInput{Hint: "[status|jobs|approve <session_id> [retry|resume]]"},
		},
		{
			Name:        "btw",
			Description: "Ask an ephemeral side question without mutating session history",
			Input:       &acp.AvailableCommandInput{Hint: "<question>"},
		},
		{
			Name:        "context",
			Description: "Show current session state, policy, projection tree, tools, and context estimate",
		},
		{
			Name:        "recall",
			Description: "Run a read-only memory recall subagent and inject relevant context",
			Input:       &acp.AvailableCommandInput{Hint: "<query>"},
		},
		{
			Name:        "rewind",
			Description: "Rewind the SQLite transcript projection branch to an earlier turn or entry",
			Input:       &acp.AvailableCommandInput{Hint: "[n|list|<entry_id>]"},
		},
		{
			Name:        "compact",
			Description: "Compact conversation history into a summary",
			Input:       &acp.AvailableCommandInput{Hint: "[instructions]"},
		},
	}
}

// ExecuteSlashCommand dispatches the 9 built-in ACP slash commands. Unrecognized
// leading-'/' inputs (such as file paths) return handled=false so they fall
// through to the normal model prompt loop.
func (h *connSessionHandle) ExecuteSlashCommand(ctx context.Context, cmdLine string) (acp.SlashCommandResult, bool, error) {
	trimmed := strings.TrimSpace(cmdLine)
	if !strings.HasPrefix(trimmed, "/") {
		return acp.SlashCommandResult{}, false, nil
	}
	rest := trimmed[1:]
	var name, args string
	if idx := strings.IndexFunc(rest, unicode.IsSpace); idx >= 0 {
		name = strings.ToLower(rest[:idx])
		args = strings.TrimSpace(rest[idx+1:])
	} else {
		name = strings.ToLower(rest)
	}

	switch name {
	case "mode":
		res, err := h.cmdMode(ctx, args)
		return res, true, err
	case "goal":
		text, err := h.cmdGoal(ctx, args)
		return acp.SlashCommandResult{Text: text}, true, err
	case "loop":
		text, err := h.cmdLoop(ctx, args)
		return acp.SlashCommandResult{Text: text}, true, err
	case "daemon":
		text, err := h.cmdDaemon(ctx, args)
		return acp.SlashCommandResult{Text: text}, true, err
	case "btw":
		text, err := h.cmdBtw(ctx, args)
		return acp.SlashCommandResult{Text: text}, true, err
	case "context":
		text, err := h.cmdContext(ctx, args)
		return acp.SlashCommandResult{Text: text}, true, err
	case "recall":
		text, err := h.cmdRecall(ctx, args)
		return acp.SlashCommandResult{Text: text}, true, err
	case "rewind":
		text, err := h.cmdRewind(ctx, args)
		return acp.SlashCommandResult{Text: text}, true, err
	case "compact":
		text, err := h.cmdCompact(ctx, args)
		return acp.SlashCommandResult{Text: text}, true, err
	case "name":
		return h.sessionNameCommand(ctx, args)
	default:
		return acp.SlashCommandResult{}, false, nil
	}
}

func (h *connSessionHandle) sessionPolicy() policy.EffectivePolicy {
	if ext, ok := h.entry.session.(slashCommandSession); ok {
		return ext.EffectivePolicy()
	}
	mode := policy.SandboxWorkspaceWrite
	if parsed, err := policy.ParseSandboxMode(h.entry.session.ExecMode()); err == nil {
		mode = parsed
	}
	return policy.EffectivePolicy{
		Version:     policy.PolicySnapshotVersion,
		SandboxMode: mode,
	}
}

func (h *connSessionHandle) sessionApprovalMode() string {
	return firstNonEmpty(extractApprovalMode(h.entry.session), approvalModeAuto)
}

func (h *connSessionHandle) cmdMode(ctx context.Context, args string) (acp.SlashCommandResult, error) {
	if err := h.requireAttached(); err != nil {
		return acp.SlashCommandResult{}, err
	}
	patch, err := policy.ParseModePatch(args)
	if err != nil {
		return acp.SlashCommandResult{}, err
	}
	if patch.IsEmpty() {
		eff := h.sessionPolicy()
		return acp.SlashCommandResult{
			Text: fmt.Sprintf("Policy: %s approval=%s", eff.FormatSummary(), h.sessionApprovalMode()),
		}, nil
	}
	var snap acp.SessionSnapshot
	if patch.HasExecutionChanges() {
		snap, err = h.UpdatePolicy(ctx, patch)
		if err != nil {
			return acp.SlashCommandResult{}, err
		}
	}
	if patch.ApprovalMode != nil {
		snap, err = h.SetApprovalMode(ctx, string(*patch.ApprovalMode))
		if err != nil {
			return acp.SlashCommandResult{}, err
		}
	}
	eff := h.sessionPolicy()
	return acp.SlashCommandResult{
		Text:     fmt.Sprintf("Updated policy: %s approval=%s", eff.FormatSummary(), h.sessionApprovalMode()),
		Snapshot: &snap,
	}, nil
}

func (h *connSessionHandle) cmdCompact(ctx context.Context, args string) (string, error) {
	err := h.Compact(ctx, compactKeepLast, strings.TrimSpace(args))
	if errors.Is(err, transcript.ErrNothingToCompact) {
		return "Nothing to compact.", nil
	}
	if err != nil {
		return "", err
	}
	return "Compacted conversation history.", nil
}

func (h *connSessionHandle) loopExecutionPolicy() (policy.EffectivePolicy, string, string, error) {
	eff := h.sessionPolicy()
	execMode := eff.StoredModeString()
	if _, parseErr := policy.ParseSandboxMode(execMode); parseErr != nil {
		execMode = string(policy.SandboxWorkspaceWrite)
		eff.SandboxMode = policy.SandboxWorkspaceWrite
	}
	policyJSON, err := eff.MarshalSnapshot()
	if err != nil {
		return policy.EffectivePolicy{}, "", "", fmt.Errorf("marshal job policy snapshot: %w", err)
	}
	return eff, execMode, policyJSON, nil
}

type slashLoopFlags struct {
	sameSession  bool
	freshSession bool
	signal       bool
	maxRuns      int
	maxRunsSet   bool
	verifyCmd    string
	verifySet    bool
}

func (f slashLoopFlags) isDurable() bool {
	return f.sameSession || f.freshSession || f.signal || f.maxRunsSet || f.verifySet
}

// nextShellToken consumes one shell-style token (handling single/double quotes
// and backslash escapes) from the front of s and returns the decoded token and
// the trimmed remainder.
func nextShellToken(s string) (token string, rest string, err error) {
	s = strings.TrimLeftFunc(s, unicode.IsSpace)
	if s == "" {
		return "", "", nil
	}
	var (
		buf     strings.Builder
		inQuote byte
	)
	i := 0
	for i < len(s) {
		ch := s[i]
		if inQuote != 0 {
			if ch == inQuote {
				inQuote = 0
				i++
				continue
			}
			if inQuote == '"' && ch == '\\' && i+1 < len(s) {
				next := s[i+1]
				if next == '"' || next == '\\' {
					buf.WriteByte(next)
					i += 2
					continue
				}
			}
			buf.WriteByte(ch)
			i++
			continue
		}
		if ch == '\'' || ch == '"' {
			inQuote = ch
			i++
			continue
		}
		if ch == '\\' {
			if i+1 >= len(s) {
				return "", "", errors.New("trailing backslash escape")
			}
			buf.WriteByte(s[i+1])
			i += 2
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if unicode.IsSpace(r) {
			break
		}
		buf.WriteString(s[i : i+size])
		i += size
	}
	if inQuote != 0 {
		return "", "", fmt.Errorf("unterminated %c quote", inQuote)
	}
	return buf.String(), strings.TrimLeftFunc(s[i:], unicode.IsSpace), nil
}

// parseLeadingSlashFlags parses leading CLI-style flags for /goal and /loop,
// returning the parsed flags and the untouched positional remainder.
func parseLeadingSlashFlags(raw string, allowLoopOnly bool) (slashLoopFlags, string, error) {
	var flags slashLoopFlags
	cur := strings.TrimSpace(raw)
	for cur != "" && cur[0] == '-' {
		tok, rest, err := nextShellToken(cur)
		if err != nil {
			return slashLoopFlags{}, "", err
		}
		if tok == "--" {
			cur = rest
			break
		}
		name, inlineVal, hasInline := strings.Cut(tok, "=")
		switch name {
		case "--max-runs":
			var val string
			if hasInline {
				val = inlineVal
			} else {
				if rest == "" {
					return slashLoopFlags{}, "", errors.New("--max-runs requires a positive integer")
				}
				val, rest, err = nextShellToken(rest)
				if err != nil {
					return slashLoopFlags{}, "", err
				}
			}
			n, convErr := strconv.Atoi(strings.TrimSpace(val))
			if convErr != nil || n <= 0 {
				return slashLoopFlags{}, "", fmt.Errorf("invalid --max-runs %q: must be a positive integer", val)
			}
			flags.maxRuns = n
			flags.maxRunsSet = true
			cur = rest

		case "--verify":
			var val string
			if hasInline {
				val = inlineVal
			} else {
				if rest == "" {
					return slashLoopFlags{}, "", errors.New("--verify requires a command")
				}
				val, rest, err = nextShellToken(rest)
				if err != nil {
					return slashLoopFlags{}, "", err
				}
			}
			val = strings.TrimSpace(val)
			if val == "" {
				return slashLoopFlags{}, "", errors.New("--verify requires a non-empty command")
			}
			flags.verifyCmd = val
			flags.verifySet = true
			cur = rest

		case "--same-session":
			if !allowLoopOnly {
				return slashLoopFlags{}, "", fmt.Errorf("unknown flag %q", name)
			}
			if hasInline {
				return slashLoopFlags{}, "", fmt.Errorf("flag %q does not take a value", name)
			}
			flags.sameSession = true
			cur = rest

		case "--fresh-session":
			if !allowLoopOnly {
				return slashLoopFlags{}, "", fmt.Errorf("unknown flag %q", name)
			}
			if hasInline {
				return slashLoopFlags{}, "", fmt.Errorf("flag %q does not take a value", name)
			}
			flags.freshSession = true
			cur = rest

		case "--signal":
			if !allowLoopOnly {
				return slashLoopFlags{}, "", fmt.Errorf("unknown flag %q", name)
			}
			if hasInline {
				return slashLoopFlags{}, "", fmt.Errorf("flag %q does not take a value", name)
			}
			flags.signal = true
			cur = rest

		default:
			return slashLoopFlags{}, "", fmt.Errorf("unknown flag %q", name)
		}
	}
	if flags.sameSession && flags.freshSession {
		return slashLoopFlags{}, "", errors.New("--same-session and --fresh-session are mutually exclusive")
	}
	return flags, strings.TrimSpace(cur), nil
}

func (h *connSessionHandle) cmdGoal(ctx context.Context, args string) (string, error) {
	if err := h.requireAttached(); err != nil {
		return "", err
	}
	flags, prompt, err := parseLeadingSlashFlags(args, false)
	if err != nil {
		return "", err
	}
	if prompt == "" {
		return "", errors.New("usage: /goal [--max-runs N] [--verify \"<cmd>\"] <prompt>")
	}
	maxRuns := defaultGoalMaxRuns
	if flags.maxRunsSet {
		maxRuns = flags.maxRuns
	}
	eff, execMode, policyJSON, err := h.loopExecutionPolicy()
	if err != nil {
		return "", err
	}
	created, err := h.registry.daemon.CreateLoop(ctx, DurableLoop{
		TriggerKind: LoopTriggerImmediate,
		Scope:       LoopScopeSameSession,
		CWD:         h.entry.cwd,
		Prompt:      prompt,
		ExecMode:    execMode,
		Model:       h.entry.session.Model(),
		PolicyJSON:  policyJSON,
		MaxRuns:     maxRuns,
		VerifyCmd:   flags.verifyCmd,
	})
	if err != nil {
		return "", err
	}
	var out strings.Builder
	fmt.Fprintf(&out, "Goal loop %s (trigger=%s, scope=%s, state=%s, maxRuns=%d)\n",
		created.ID, created.TriggerKind, created.Scope, created.State, created.MaxRuns)
	if created.VerifyCmd != "" {
		fmt.Fprintf(&out, "verify: %s\n", created.VerifyCmd)
	}
	fmt.Fprintf(&out, "cwd: %s\n", created.CWD)
	fmt.Fprintf(&out, "mode: %s  policy: %s  model: %s\n", created.ExecMode, eff.FormatSummary(), created.Model)
	fmt.Fprintf(&out, "prompt: %s", created.Prompt)
	return out.String(), nil
}

func (h *connSessionHandle) cmdLoop(ctx context.Context, args string) (string, error) {
	if err := h.requireAttached(); err != nil {
		return "", err
	}
	trimmed := strings.TrimSpace(args)
	if trimmed == "" {
		return "", errors.New("usage: /loop [--same-session|--fresh-session] [--max-runs N] [--verify \"<cmd>\"] [--signal] <schedule> <prompt> | list | status <id> | pause <id> | resume <id> | signal <id> [payload] | delete <id>")
	}
	d := h.registry.daemon
	firstWord, afterFirst := splitFirstWord(trimmed)
	sub := strings.ToLower(firstWord)
	switch sub {
	case "list":
		if afterFirst != "" {
			return "", errors.New("usage: /loop list")
		}
		jobs, err := d.store.ListScheduledJobs(ctx)
		if err != nil {
			return "", err
		}
		loops, err := d.store.ListLoops(ctx)
		if err != nil {
			return "", err
		}
		if len(jobs) == 0 && len(loops) == 0 {
			return "No scheduled jobs or durable loops.", nil
		}
		var sections []string
		if len(jobs) > 0 {
			sections = append(sections, formatScheduledJobs(jobs))
		}
		if len(loops) > 0 {
			sections = append(sections, formatDurableLoops(loops))
		}
		return strings.Join(sections, "\n\n"), nil

	case "status":
		id, extra := splitFirstWord(afterFirst)
		if id == "" || extra != "" {
			return "", errors.New("usage: /loop status <id>")
		}
		loop, found, err := d.store.GetLoop(ctx, id)
		if err != nil {
			return "", err
		}
		if found {
			return formatDurableLoopStatus(loop), nil
		}
		jobs, err := d.store.ListScheduledJobs(ctx)
		if err != nil {
			return "", err
		}
		for _, j := range jobs {
			if j.ID == id {
				return formatScheduledJobStatus(j), nil
			}
		}
		return "", fmt.Errorf("scheduled job or durable loop %q not found", id)

	case "pause":
		id, extra := splitFirstWord(afterFirst)
		if id == "" || extra != "" {
			return "", errors.New("usage: /loop pause <id>")
		}
		loop, err := d.store.PauseLoop(ctx, id)
		if err != nil {
			return "", err
		}
		d.store.RecordEvent(ctx, "acp", "loop_paused", loop.SessionID, "paused durable loop via /loop", "", map[string]any{"loopId": loop.ID})
		return fmt.Sprintf("Paused durable loop %s (state=%s).", loop.ID, loop.State), nil

	case "resume":
		id, extra := splitFirstWord(afterFirst)
		if id == "" || extra != "" {
			return "", errors.New("usage: /loop resume <id>")
		}
		loop, err := d.store.ResumeLoop(ctx, id)
		if err != nil {
			return "", err
		}
		d.store.RecordEvent(ctx, "acp", "loop_resumed", loop.SessionID, "resumed durable loop via /loop", "", map[string]any{
			"loopId":    loop.ID,
			"nextState": loop.State,
			"nextRunAt": loop.NextRunAt,
		})
		if loop.NextRunAt != "" {
			return fmt.Sprintf("Resumed durable loop %s (state=%s, nextRunAt=%s).", loop.ID, loop.State, loop.NextRunAt), nil
		}
		return fmt.Sprintf("Resumed durable loop %s (state=%s).", loop.ID, loop.State), nil

	case "signal":
		id, payload := splitFirstWord(afterFirst)
		if id == "" {
			return "", errors.New("usage: /loop signal <id> [payload]")
		}
		res, err := d.SignalLoop(ctx, id, "", payload)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("Signaled durable loop %s (state=%s, accepted=%v, duplicate=%v).",
			res.Loop.ID, res.Loop.State, res.Accepted, res.Duplicate), nil

	case "delete":
		id, extra := splitFirstWord(afterFirst)
		if id == "" || extra != "" {
			return "", errors.New("usage: /loop delete <id>")
		}
		deleted, err := d.store.DeleteScheduledJob(ctx, id)
		if err != nil {
			return "", err
		}
		if deleted {
			d.store.RecordEvent(ctx, "acp", "job_deleted", h.entry.sessionID, "deleted scheduled job via /loop", "", map[string]any{"jobId": id})
			return fmt.Sprintf("Deleted scheduled job %s.", id), nil
		}
		deletedLoop, err := d.DeleteLoop(ctx, id)
		if err != nil {
			return "", err
		}
		if deletedLoop {
			return fmt.Sprintf("Deleted durable loop %s.", id), nil
		}
		return "", fmt.Errorf("scheduled job or durable loop %q not found", id)
	}

	flags, rest, err := parseLeadingSlashFlags(trimmed, true)
	if err != nil {
		return "", err
	}
	eff, execMode, policyJSON, err := h.loopExecutionPolicy()
	if err != nil {
		return "", err
	}

	if flags.isDurable() {
		return h.createDurableLoopFromSlash(ctx, flags, rest, eff, execMode, policyJSON)
	}

	now := time.Now().UTC()
	schedule, prompt, nextAt, err := parseLoopAddArgs(rest, now)
	if err != nil {
		return "", err
	}
	job := ScheduledJob{
		ID:         "job-" + rand.Text()[:8],
		Schedule:   schedule,
		CWD:        h.entry.cwd,
		Prompt:     prompt,
		ExecMode:   execMode,
		Model:      h.entry.session.Model(),
		PolicyJSON: policyJSON,
		Enabled:    true,
		NextRunAt:  formatTS(nextAt),
	}
	created, err := d.store.AddScheduledJob(ctx, job)
	if err != nil {
		return "", err
	}
	d.store.RecordEvent(ctx, "acp", "job_added", h.entry.sessionID, "created scheduled job via /loop", "", map[string]any{
		"jobId":    created.ID,
		"schedule": created.Schedule,
		"cwd":      created.CWD,
	})
	return fmt.Sprintf("Scheduled job %s (%s)\nnextRunAt: %s\ncwd: %s\nmode: %s  policy: %s  model: %s\nprompt: %s",
		created.ID, created.Schedule, created.NextRunAt, created.CWD, created.ExecMode, eff.FormatSummary(), created.Model, created.Prompt), nil
}

func (h *connSessionHandle) createDurableLoopFromSlash(
	ctx context.Context,
	flags slashLoopFlags,
	rest string,
	eff policy.EffectivePolicy,
	execMode string,
	policyJSON string,
) (string, error) {
	loop := DurableLoop{
		CWD:        h.entry.cwd,
		ExecMode:   execMode,
		Model:      h.entry.session.Model(),
		PolicyJSON: policyJSON,
		MaxRuns:    flags.maxRuns,
		VerifyCmd:  flags.verifyCmd,
	}

	if flags.signal {
		if rest == "" {
			return "", errors.New("usage: /loop --signal [--same-session|--fresh-session] [--max-runs N] [--verify \"<cmd>\"] <prompt>")
		}
		loop.TriggerKind = LoopTriggerSignal
		loop.Prompt = rest
		loop.Scope = LoopScopeSameSession
		if flags.freshSession {
			loop.Scope = LoopScopeFreshSession
		}
		secret, err := generateRandomHex(32)
		if err != nil {
			return "", fmt.Errorf("generate webhook secret: %w", err)
		}
		loop.WebhookSecret = secret
	} else {
		now := time.Now().UTC()
		schedule, prompt, _, err := parseLoopAddArgs(rest, now)
		if err != nil {
			return "", err
		}
		loop.TriggerKind = LoopTriggerSchedule
		loop.Schedule = schedule
		loop.Prompt = prompt
		loop.Scope = LoopScopeFreshSession
		if flags.sameSession {
			loop.Scope = LoopScopeSameSession
		}
	}

	created, err := h.registry.daemon.CreateLoop(ctx, loop)
	if err != nil {
		return "", err
	}

	var out strings.Builder
	fmt.Fprintf(&out, "Durable loop %s (trigger=%s, scope=%s, state=%s",
		created.ID, created.TriggerKind, created.Scope, created.State)
	if created.Schedule != "" {
		fmt.Fprintf(&out, ", schedule=%s", created.Schedule)
	}
	if created.MaxRuns > 0 {
		fmt.Fprintf(&out, ", maxRuns=%d", created.MaxRuns)
	}
	out.WriteString(")\n")
	if created.NextRunAt != "" {
		fmt.Fprintf(&out, "nextRunAt: %s\n", created.NextRunAt)
	}
	if created.VerifyCmd != "" {
		fmt.Fprintf(&out, "verify: %s\n", created.VerifyCmd)
	}
	if created.WebhookSecret != "" {
		fmt.Fprintf(&out, "webhook: /daemon/webhooks/%s\n", created.ID)
		fmt.Fprintf(&out, "webhookSecret (shown once): %s\n", created.WebhookSecret)
	}
	fmt.Fprintf(&out, "cwd: %s\n", created.CWD)
	fmt.Fprintf(&out, "mode: %s  policy: %s  model: %s\n", created.ExecMode, eff.FormatSummary(), created.Model)
	fmt.Fprintf(&out, "prompt: %s", created.Prompt)
	return out.String(), nil
}

func parseLoopAddArgs(raw string, now time.Time) (schedule, prompt string, nextAt time.Time, err error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", "", time.Time{}, errors.New("usage: /loop <@every <dur>|@daily [HH:MM[Z]]|@hourly|@weekly|\"<5-field-cron>\"> <prompt>")
	}
	// Support quoted schedules, including 5-field Cron: `/loop "*/15 * * * *" check ci`.
	if s[0] == '"' || s[0] == '\'' {
		quote := s[0]
		end := strings.IndexByte(s[1:], quote)
		if end < 0 {
			return "", "", time.Time{}, errors.New("unterminated quoted schedule")
		}
		schedule = strings.TrimSpace(s[1 : end+1])
		if schedule == "" {
			return "", "", time.Time{}, errors.New("schedule expression must not be empty")
		}
		prompt = strings.TrimSpace(s[end+2:])
		if prompt == "" {
			return "", "", time.Time{}, errors.New("loop prompt is required")
		}
		schedule = normalizeScheduleMacroCase(schedule)
		nextAt, err = ParseSchedule(schedule, now)
		return schedule, prompt, nextAt, err
	}

	first, rest := splitFirstWord(s)
	switch strings.ToLower(first) {
	case "@every":
		durTok, promptRest := splitFirstWord(rest)
		if durTok == "" {
			return "", "", time.Time{}, errors.New("invalid @every schedule: duration is required (e.g. /loop @every 5m <prompt>)")
		}
		schedule = "@every " + durTok
		nextAt, err = ParseSchedule(schedule, now)
		if err != nil {
			return "", "", time.Time{}, err
		}
		prompt = strings.TrimSpace(promptRest)
		if prompt == "" {
			return "", "", time.Time{}, errors.New("loop prompt is required")
		}
		return schedule, prompt, nextAt, nil

	case "@daily":
		second, afterSecond := splitFirstWord(rest)
		if second == "" {
			return "", "", time.Time{}, errors.New("loop prompt is required (e.g. /loop @daily 09:00 <prompt>)")
		}
		if parsedNext, timeErr := ParseSchedule("@daily "+second, now); timeErr == nil {
			prompt = strings.TrimSpace(afterSecond)
			if prompt == "" {
				return "", "", time.Time{}, errors.New("loop prompt is required")
			}
			return "@daily " + second, prompt, parsedNext, nil
		} else if strings.Contains(second, ":") {
			// User attempted HH:MM syntax with invalid hour/minute; fail loudly instead of swallowing it into prompt.
			return "", "", time.Time{}, timeErr
		}
		// Bare `@daily <prompt>` uses ParseScheduleExpr's UTC daily schedule.
		schedule = "@daily"
		nextAt, err = ParseSchedule(schedule, now)
		if err != nil {
			return "", "", time.Time{}, err
		}
		return schedule, strings.TrimSpace(rest), nextAt, nil

	case "@hourly", "@weekly":
		prompt = strings.TrimSpace(rest)
		if prompt == "" {
			return "", "", time.Time{}, errors.New("loop prompt is required")
		}
		schedule = strings.ToLower(first)
		nextAt, err = ParseSchedule(schedule, now)
		if err != nil {
			return "", "", time.Time{}, err
		}
		return schedule, prompt, nextAt, nil

	default:
		if _, parseErr := ParseSchedule(first, now); parseErr != nil {
			return "", "", time.Time{}, fmt.Errorf("%w (quote 5-field cron expressions, e.g. /loop \"*/15 * * * *\" <prompt>)", parseErr)
		}
		return "", "", time.Time{}, fmt.Errorf("unsupported schedule %q", first)
	}
}

func normalizeScheduleMacroCase(schedule string) string {
	if !strings.HasPrefix(schedule, "@") {
		return schedule
	}
	first, rest := splitFirstWord(schedule)
	lower := strings.ToLower(first)
	if rest == "" {
		return lower
	}
	return lower + " " + rest
}

func splitFirstWord(s string) (word, rest string) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", ""
	}
	idx := strings.IndexFunc(s, unicode.IsSpace)
	if idx < 0 {
		return s, ""
	}
	return s[:idx], strings.TrimSpace(s[idx+1:])
}

func formatScheduledJobs(jobs []ScheduledJob) string {
	if len(jobs) == 0 {
		return "No scheduled jobs."
	}
	var out strings.Builder
	fmt.Fprintf(&out, "Scheduled jobs (%d):\n", len(jobs))
	for _, j := range jobs {
		status := "enabled"
		if !j.Enabled {
			status = "disabled"
		}
		preview := truncateRunes(strings.Join(strings.Fields(j.Prompt), " "), 72)
		fmt.Fprintf(&out, "- %s [%s] %s  next=%s  mode=%s  cwd=%s\n  prompt: %s\n",
			j.ID, status, j.Schedule, j.NextRunAt, j.ExecMode, j.CWD, preview)
	}
	return strings.TrimRight(out.String(), "\n")
}

func formatScheduledJobStatus(j ScheduledJob) string {
	status := "enabled"
	if !j.Enabled {
		status = "disabled"
	}
	var out strings.Builder
	fmt.Fprintf(&out, "Scheduled job %s [%s]\n", j.ID, status)
	fmt.Fprintf(&out, "schedule: %s\n", j.Schedule)
	if j.NextRunAt != "" {
		fmt.Fprintf(&out, "nextRunAt: %s\n", j.NextRunAt)
	}
	if j.LastRunAt != "" {
		fmt.Fprintf(&out, "lastRunAt: %s\n", j.LastRunAt)
	}
	fmt.Fprintf(&out, "cwd: %s\n", j.CWD)
	fmt.Fprintf(&out, "mode: %s", j.ExecMode)
	if j.Model != "" {
		fmt.Fprintf(&out, "  model: %s", j.Model)
	}
	out.WriteByte('\n')
	fmt.Fprintf(&out, "prompt: %s", j.Prompt)
	return out.String()
}

func formatLoopRuns(runCount, maxRuns int) string {
	if maxRuns > 0 {
		return fmt.Sprintf("%d/%d", runCount, maxRuns)
	}
	return strconv.Itoa(runCount)
}

func formatDurableLoops(loops []DurableLoop) string {
	var out strings.Builder
	fmt.Fprintf(&out, "Durable loops (%d):\n", len(loops))
	for _, l := range loops {
		fmt.Fprintf(&out, "- %s [%s] trigger=%s", l.ID, l.State, l.TriggerKind)
		if l.Schedule != "" {
			fmt.Fprintf(&out, " (%s)", l.Schedule)
		}
		fmt.Fprintf(&out, "  scope=%s  runs=%s", l.Scope, formatLoopRuns(l.RunCount, l.MaxRuns))
		if l.NextRunAt != "" {
			fmt.Fprintf(&out, "  next=%s", l.NextRunAt)
		}
		if l.VerifyCmd != "" {
			fmt.Fprintf(&out, "  verify=%q", truncateRunes(strings.Join(strings.Fields(l.VerifyCmd), " "), 40))
		}
		fmt.Fprintf(&out, "  cwd=%s\n", l.CWD)
		preview := truncateRunes(strings.Join(strings.Fields(l.Prompt), " "), 72)
		fmt.Fprintf(&out, "  prompt: %s\n", preview)
	}
	return strings.TrimRight(out.String(), "\n")
}

func formatDurableLoopStatus(l DurableLoop) string {
	var out strings.Builder
	fmt.Fprintf(&out, "Durable loop %s [%s]\n", l.ID, l.State)
	fmt.Fprintf(&out, "trigger: %s  scope: %s  runs: %s\n", l.TriggerKind, l.Scope, formatLoopRuns(l.RunCount, l.MaxRuns))
	if l.Schedule != "" {
		fmt.Fprintf(&out, "schedule: %s\n", l.Schedule)
	}
	if l.NextRunAt != "" {
		fmt.Fprintf(&out, "nextRunAt: %s\n", l.NextRunAt)
	}
	if l.LastRunAt != "" {
		fmt.Fprintf(&out, "lastRunAt: %s\n", l.LastRunAt)
	}
	if l.SessionID != "" {
		fmt.Fprintf(&out, "sessionId: %s\n", l.SessionID)
	}
	fmt.Fprintf(&out, "cwd: %s\n", l.CWD)
	fmt.Fprintf(&out, "mode: %s", l.ExecMode)
	if l.Model != "" {
		fmt.Fprintf(&out, "  model: %s", l.Model)
	}
	out.WriteByte('\n')
	if l.VerifyCmd != "" {
		fmt.Fprintf(&out, "verifyCmd: %s\n", l.VerifyCmd)
	}
	fmt.Fprintf(&out, "hasWebhookSecret: %v  signalPending: %v\n", l.HasWebhookSecret, l.SignalPending)
	if trimmedVerify := strings.TrimSpace(l.LastVerifyOutput); trimmedVerify != "" {
		fmt.Fprintf(&out, "lastVerifyOutput: %s\n", truncateUTF8Bytes(trimmedVerify, maxLoopVerifyPreview))
	}
	if trimmedErr := strings.TrimSpace(l.LastError); trimmedErr != "" {
		fmt.Fprintf(&out, "lastError: %s\n", trimmedErr)
	}
	fmt.Fprintf(&out, "prompt: %s", l.Prompt)
	return out.String()
}

func (h *connSessionHandle) cmdDaemon(ctx context.Context, args string) (string, error) {
	if err := h.requireAttached(); err != nil {
		return "", err
	}
	d := h.registry.daemon
	fields := strings.Fields(args)
	sub := "status"
	if len(fields) > 0 {
		sub = strings.ToLower(fields[0])
	}

	switch sub {
	case "status":
		if len(fields) > 1 {
			return "", errors.New("usage: /daemon [status|jobs|approve <session_id> [retry|resume]]")
		}
		st, err := d.Status(ctx)
		if err != nil {
			return "", err
		}
		var out strings.Builder
		fmt.Fprintf(&out, "durad pid=%d  openSessions=%d  activeConns=%d", st.PID, st.OpenACPSessions, st.ActiveACPConns)
		if st.GatewayAddr != "" {
			fmt.Fprintf(&out, "  gateway=%s", st.GatewayAddr)
		}
		out.WriteByte('\n')
		fmt.Fprintf(&out, "scheduledJobs=%d  loops=%d  memoryActiveRevisions=%d\n", st.ScheduledJobs, st.LoopsCount, st.MemoryActiveRevisions())
		fmt.Fprintf(&out, "runCounts: %s\n", formatCountMap(st.RunCounts))
		fmt.Fprintf(&out, "queueCounts: %s\n", formatCountMap(st.QueueCounts))

		var highlighted []SupervisedRun
		for _, r := range st.SupervisedRuns {
			if isSupervisedRunLive(r.State) || r.State == RunStateNeedsAttention {
				highlighted = append(highlighted, r)
			}
		}
		if len(highlighted) == 0 {
			out.WriteString("active/needs_attention runs: none")
		} else {
			out.WriteString("active/needs_attention runs:\n")
			for _, r := range highlighted {
				fmt.Fprintf(&out, "- %s  state=%s", r.SessionID, r.State)
				if r.Reason != "" {
					fmt.Fprintf(&out, "  reason=%s", r.Reason)
				}
				if r.IncidentSeq > 0 {
					fmt.Fprintf(&out, "  incidentSeq=%d", r.IncidentSeq)
				}
				if r.LastError != "" {
					fmt.Fprintf(&out, "  err=%s", truncateRunes(strings.Join(strings.Fields(r.LastError), " "), 120))
				}
				out.WriteByte('\n')
				if r.State == RunStateNeedsAttention && len(r.InterruptedTools) > 0 {
					for _, tool := range r.InterruptedTools {
						fmt.Fprintf(&out, "  interrupted: %s", tool.ToolName)
						if cmd := strings.TrimSpace(tool.Command); cmd != "" {
							fmt.Fprintf(&out, "  cmd=%q", truncateRunes(strings.Join(strings.Fields(cmd), " "), 80))
						} else if preview := strings.TrimSpace(tool.ArgumentsPreview); preview != "" {
							fmt.Fprintf(&out, "  args=%q", truncateRunes(strings.Join(strings.Fields(preview), " "), 80))
						}
						if partial := strings.TrimSpace(tool.PartialOutput); partial != "" {
							fmt.Fprintf(&out, "  output=%q", truncateRunes(strings.Join(strings.Fields(partial), " "), 120))
						}
						out.WriteByte('\n')
					}
				}
			}
		}
		return strings.TrimRight(out.String(), "\n"), nil

	case "jobs":
		if len(fields) > 1 {
			return "", errors.New("usage: /daemon jobs")
		}
		jobs, err := d.store.ListScheduledJobs(ctx)
		if err != nil {
			return "", err
		}
		return formatScheduledJobs(jobs), nil

	case "approve":
		if len(fields) < 2 || len(fields) > 3 {
			return "", errors.New("usage: /daemon approve <session_id> [retry|resume]")
		}
		targetSessionID := strings.TrimSpace(fields[1])
		run, ok, err := d.store.GetSupervisedRun(ctx, targetSessionID)
		if err != nil {
			return "", err
		}
		if !ok {
			return "", fmt.Errorf("supervised run %q not found", targetSessionID)
		}
		if run.State != RunStateNeedsAttention {
			return "", fmt.Errorf("supervised run %q is in state %q (approval requires %s)", run.SessionID, run.State, RunStateNeedsAttention)
		}
		rawAction := "retry"
		if len(fields) == 3 {
			rawAction = strings.ToLower(strings.TrimSpace(fields[2]))
		}
		approveAction := rawAction
		switch rawAction {
		case "retry", "unfreeze", "ack-interrupted":
		case "resume":
			if run.Reason == "journal_frozen" || run.Reason == "child_journal_frozen" {
				approveAction = "unfreeze"
			} else {
				approveAction = "ack-interrupted"
			}
		default:
			return "", fmt.Errorf("unknown approve action %q (use retry or resume)", rawAction)
		}
		updated, err := d.Approve(ctx, ApproveRequest{
			SessionDB:           run.SessionDB,
			Action:              approveAction,
			ExpectedIncidentSeq: run.IncidentSeq,
		})
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("Approved %s (action=%s, state=%s, incidentSeq=%d).",
			updated.SessionID, approveAction, updated.State, updated.IncidentSeq), nil

	default:
		return "", fmt.Errorf("unknown /daemon subcommand %q (use status, jobs, or approve <session_id> [retry|resume])", sub)
	}
}

func formatCountMap(m map[string]int) string {
	if len(m) == 0 {
		return "none"
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, m[k]))
	}
	return strings.Join(parts, " ")
}

func (h *connSessionHandle) cmdBtw(ctx context.Context, args string) (string, error) {
	question := strings.TrimSpace(args)
	if question == "" {
		if err := h.requireAttached(); err != nil {
			return "", err
		}
		return "", errors.New("usage: /btw <question>")
	}
	ext, ok := h.entry.session.(slashCommandSession)
	if !ok || ext.Provider() == nil {
		if err := h.requireAttached(); err != nil {
			return "", err
		}
		return "", errors.New("/btw is unavailable for this session")
	}

	var text string
	err := h.withSideTurn(ctx, func(sideCtx context.Context) error {
		reqMsgs := buildBtwMessages(h.entry.session.Messages(), question, maxBtwContextMessages)
		req := agent.Request{
			Model:    h.entry.session.Model(),
			System:   btwSystemPrompt,
			Messages: reqMsgs,
			Tools:    nil, // zero tools
		}
		reply, err := ext.Provider().Stream(sideCtx, req, func(agent.Block) error { return nil })
		if err != nil {
			return err
		}
		text = extractReplyText(reply.Content)
		return nil
	})
	if err != nil {
		return "", err
	}
	if text == "" {
		return "(no response)", nil
	}
	return text, nil
}

// buildBtwMessages constructs a read-only, tool-free conversation slice from
// up to limit recent messages plus the ephemeral side question.
func buildBtwMessages(messages []agent.Message, question string, limit int) []agent.Message {
	if limit > 0 && len(messages) > limit {
		messages = messages[len(messages)-limit:]
	}
	// Drop leading tool result messages if slicing split a tool batch.
	for len(messages) > 0 && messages[0].Role == "tool" {
		messages = messages[1:]
	}
	out := make([]agent.Message, 0, len(messages)+1)
	for _, m := range messages {
		// Flatten tool messages/blocks into plain text so zero-tool provider
		// requests remain valid across OpenAI/Anthropic/Gemini backends.
		role := m.Role
		text := flattenMessageForBtw(m)
		if text == "" {
			continue
		}
		if role != "user" && role != "assistant" {
			role = "user"
		}
		if len(out) > 0 && out[len(out)-1].Role == role {
			out[len(out)-1].Content[0].Text += "\n\n" + text
			continue
		}
		out = append(out, agent.Message{
			Role:    role,
			Content: []agent.Block{{Type: "text", Text: text}},
		})
	}
	if len(out) > 0 && out[len(out)-1].Role == "user" {
		out[len(out)-1].Content[0].Text += "\n\n[Side question]\n" + question
	} else {
		out = append(out, agent.Message{
			Role:    "user",
			Content: []agent.Block{{Type: "text", Text: question}},
		})
	}
	return out
}

func flattenMessageForBtw(m agent.Message) string {
	var parts []string
	for _, b := range m.Content {
		switch b.Type {
		case "text":
			if t := strings.TrimSpace(b.Text); t != "" {
				parts = append(parts, t)
			}
		case "tool_call":
			parts = append(parts, fmt.Sprintf("[tool_call %s]", b.Name))
		case "image":
			parts = append(parts, "[image]")
		}
	}
	text := strings.Join(parts, "\n")
	if m.Role == "tool" && text != "" {
		return "[tool_result] " + truncateRunes(text, 400)
	}
	return text
}

func (h *connSessionHandle) transcriptSnapshot() durablesession.TranscriptStateSnapshot {
	if ext, ok := h.entry.session.(slashCommandSession); ok {
		return ext.TranscriptStateSnapshot()
	}
	entries := h.entry.session.Entries()
	head := h.entry.session.Head()
	return durablesession.TranscriptStateSnapshot{
		Entries:        entries,
		Head:           head,
		ActiveBranchID: transcript.ActiveBranchID(entries, head),
		Messages:       h.entry.session.Messages(),
	}
}

func (h *connSessionHandle) cmdContext(_ context.Context, args string) (string, error) {
	if err := h.requireAttached(); err != nil {
		return "", err
	}
	if strings.TrimSpace(args) != "" {
		return "", errors.New("usage: /context")
	}
	eff := h.sessionPolicy()
	ts := h.transcriptSnapshot()
	head := ts.Head
	if head == "" {
		head = "(root)"
	}
	branchID := ts.ActiveBranchID
	if branchID == "" {
		branchID = "(root)"
	}
	snap := h.entry.session.Snapshot()

	var builtinCount, eagerMCPCount, deferredMCPCount int
	if ext, ok := h.entry.session.(slashCommandSession); ok {
		for _, tl := range ext.Tools() {
			if tl == nil {
				continue
			}
			if dp, isDef := tl.(mcpclient.DeferredCatalogProvider); isDef {
				deferredMCPCount += len(dp.DeferredCatalog())
				continue
			}
			name := tl.Spec().Name
			if name == mcpclient.DeferredToolSearchName || name == mcpclient.DeferredToolCallName {
				continue
			}
			if _, isRemote := tl.(mcpclient.RemoteToolInfo); isRemote {
				eagerMCPCount++
			} else {
				builtinCount++
			}
		}
	}

	totalChars := estimateMessagesChars(ts.Messages)
	estTokens := (totalChars + 3) / 4

	var out strings.Builder
	fmt.Fprintf(&out, "Session: %s\n", h.entry.sessionID)
	fmt.Fprintf(&out, "CWD: %s\n", h.entry.cwd)
	fmt.Fprintf(&out, "Model: %s\n", h.entry.session.Model())
	fmt.Fprintf(&out, "Policy: %s\n", eff.FormatSummary())
	fmt.Fprintf(&out, "Transcript: entries=%d  activeMessages=%d  branch=%s  head=%s\n", len(ts.Entries), len(ts.Messages), branchID, head)
	fmt.Fprintf(&out, "Tools: builtins=%d  eager_mcp=%d  deferred_mcp=%d\n", builtinCount, eagerMCPCount, deferredMCPCount)
	if snap.ContextWindow > 0 {
		pct := float64(estTokens) * 100.0 / float64(snap.ContextWindow)
		fmt.Fprintf(&out, "Context estimate: ~%d / %d tokens (%.1f%%) (%d chars)", estTokens, snap.ContextWindow, pct, totalChars)
	} else {
		fmt.Fprintf(&out, "Context estimate: ~%d tokens (%d chars, context window unknown)", estTokens, totalChars)
	}
	return out.String(), nil
}

func estimateMessagesChars(msgs []agent.Message) int {
	total := 0
	for _, m := range msgs {
		for _, b := range m.Content {
			total += len(b.Text) + len(b.Arguments)
		}
	}
	return total
}

func (h *connSessionHandle) cmdRecall(ctx context.Context, args string) (string, error) {
	query := strings.TrimSpace(args)
	if query == "" {
		return "", errors.New("usage: /recall <query>")
	}
	d := h.registry.daemon
	if d.memoryHost == nil {
		return "", errors.New("memory engine is not available")
	}
	ext, ok := h.entry.session.(slashCommandSession)
	if !ok || ext.Provider() == nil {
		return "", errors.New("/recall is unavailable for this session")
	}

	var wrapped string
	err := h.withDriverTurn(ctx, func(turnCtx context.Context) error {
		recallCtx, cancel := context.WithTimeout(turnCtx, recallTimeout)
		defer cancel()

		body, runErr := runRecallSubagent(recallCtx, ext.Provider(), h.entry.session.Model(), h.entry.cwd, d.memoryHost.ReadOnlyTools(h.entry.cwd), query)
		if runErr != nil {
			return runErr
		}
		body = strings.TrimSpace(stripDuraMemoryWrapper(body))
		if body == "" {
			body = "No relevant memories found for: " + query
		}
		body = truncateUTF8Bytes(body, maxRecallSummaryBytes)
		wrapped = "<dura-memory>\n" + body + "\n</dura-memory>"

		return ext.AppendRecalledContext(turnCtx, query, wrapped)
	})
	if err != nil {
		return "", err
	}
	return wrapped, nil
}

func runRecallSubagent(
	ctx context.Context,
	prov agent.Provider,
	model string,
	cwd string,
	tools []agent.Tool,
	query string,
) (string, error) {
	toolMap := make(map[string]agent.Tool, len(tools))
	specs := make([]agent.ToolSpec, 0, len(tools))
	for _, tl := range tools {
		spec := tl.Spec()
		toolMap[spec.Name] = tl
		specs = append(specs, spec)
	}

	messages := []agent.Message{
		{
			Role:    "user",
			Content: []agent.Block{{Type: "text", Text: fmt.Sprintf("Recall relevant long-term memory for query: %s\nCurrent working directory: %s", query, cwd)}},
		},
	}

	var lastText string
	for step := 0; step < maxRecallSteps; step++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		isFinalStep := step == maxRecallSteps-1
		var stepSpecs []agent.ToolSpec
		if !isFinalStep {
			stepSpecs = specs
		}
		req := agent.Request{
			Model:    model,
			System:   recallSystemPrompt,
			Messages: messages,
			Tools:    stepSpecs,
		}
		reply, err := prov.Stream(ctx, req, func(agent.Block) error { return nil })
		if err != nil {
			return "", err
		}
		if text := extractReplyText(reply.Content); text != "" {
			lastText = text
		}
		var calls []agent.Block
		for _, b := range reply.Content {
			if b.Type == "tool_call" {
				calls = append(calls, b)
			}
		}
		if len(calls) == 0 || isFinalStep {
			return lastText, nil
		}

		messages = append(messages, agent.Message{
			Role:    "assistant",
			Content: reply.Content,
		})
		for _, call := range calls {
			if err := ctx.Err(); err != nil {
				return "", err
			}
			tl, allowed := toolMap[call.Name]
			if !allowed {
				messages = append(messages, agent.Message{
					Role:       "tool",
					ToolCallID: call.ID,
					IsError:    true,
					Content:    []agent.Block{{Type: "text", Text: fmt.Sprintf("tool %q is not permitted in /recall (read-only memory tools only)", call.Name)}},
				})
				continue
			}
			blocks, execErr := tl.Execute(ctx, call.Arguments, nil)
			if execErr != nil {
				messages = append(messages, agent.Message{
					Role:       "tool",
					ToolCallID: call.ID,
					IsError:    true,
					Content:    []agent.Block{{Type: "text", Text: execErr.Error()}},
				})
				continue
			}
			for i := range blocks {
				if blocks[i].Type == "text" {
					blocks[i].Text = truncateUTF8Bytes(blocks[i].Text, maxRecallToolOutBytes)
				}
			}
			messages = append(messages, agent.Message{
				Role:       "tool",
				ToolCallID: call.ID,
				Content:    blocks,
			})
		}
	}
	return lastText, nil
}

func (h *connSessionHandle) cmdRewind(ctx context.Context, args string) (string, error) {
	fields := strings.Fields(args)
	if len(fields) == 1 && strings.EqualFold(fields[0], "list") {
		if err := h.requireAttached(); err != nil {
			return "", err
		}
		ts := h.transcriptSnapshot()
		plan, err := transcript.PlanRewind(ts.Entries, ts.Head, args)
		if err != nil {
			return "", err
		}
		return transcript.FormatRewindList(plan.Turns, plan.PrevHead), nil
	}

	var resultText string
	err := h.withDriverTurn(ctx, func(turnCtx context.Context) error {
		ts := h.transcriptSnapshot()
		plan, err := transcript.PlanRewind(ts.Entries, ts.Head, args)
		if err != nil {
			return err
		}
		if plan.ListOnly {
			resultText = transcript.FormatRewindList(plan.Turns, plan.PrevHead)
			return nil
		}
		if ext, ok := h.entry.session.(slashCommandSession); ok {
			if err := ext.ForkFrom(turnCtx, plan.PrevHead, plan.TargetEntryID); err != nil {
				return err
			}
		} else if err := h.entry.session.Fork(turnCtx, plan.TargetEntryID); err != nil {
			return err
		}
		resultText = transcript.FormatRewindResult(plan, h.entry.session.Head())
		return nil
	})
	if err != nil {
		return "", err
	}
	return resultText, nil
}

func extractReplyText(blocks []agent.Block) string {
	var parts []string
	for _, b := range blocks {
		if b.Type == "text" && b.Text != "" {
			parts = append(parts, b.Text)
		}
	}
	return strings.TrimSpace(strings.Join(parts, "\n"))
}

func stripDuraMemoryWrapper(s string) string {
	trimmed := strings.TrimSpace(s)
	if strings.HasPrefix(trimmed, "<dura-memory>") {
		trimmed = strings.TrimPrefix(trimmed, "<dura-memory>")
		trimmed = strings.TrimSuffix(strings.TrimSpace(trimmed), "</dura-memory>")
	}
	return strings.TrimSpace(trimmed)
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	// Back up to a valid UTF-8 rune start so we never cut a multi-byte character.
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func truncateRunes(s string, maxRunes int) string {
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	if maxRunes <= 3 {
		return string(runes[:maxRunes])
	}
	return string(runes[:maxRunes-3]) + "..."
}
