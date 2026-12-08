package daemon

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/memory"
	"github.com/tsukisic/dura/transcript"
)

const (
	maxBtwContextMessages = 20
	recallTimeout         = 45 * time.Second
	maxRecallSteps        = 5
	maxRecallSummaryBytes = 4000
	maxRecallToolOutBytes = 16 * 1024
)

const btwSystemPrompt = "You are answering a brief side question (/btw) from the user based on the recent conversation context. Answer directly and concisely without invoking tools or modifying session state."

const recallSystemPrompt = "You are Dura's read-only memory recall assistant. Use ONLY the provided read-only memory tools (memory_recall, memory_trace, memory_context) to find concise, high-signal facts, decisions, and pitfalls relevant to the user's query. Cite sources inline for each recalled item (e.g., memory IDs like m_..., topic card paths, or summary filenames returned by the tools). When finished, output ONLY the concise synthesized recall summary body (no <dura-memory> tags) in plain Markdown under 4000 bytes."

// AvailableCommands returns the minimal 7 built-in ACP slash commands exposed
// by durad sessions.
func (h *connSessionHandle) AvailableCommands() []acp.AvailableCommand {
	return []acp.AvailableCommand{
		{
			Name:        "mode",
			Description: "Show or hot-switch execution policy (sandbox mode, backend, network, agents)",
			Input:       &acp.AvailableCommandInput{Hint: "[read-only|workspace-write|danger-full-access] [backend=os|docker] [net=on|off] [agents=on|off]"},
		},
		{
			Name:        "loop",
			Description: "Manage recurring scheduled jobs (add, list, delete)",
			Input:       &acp.AvailableCommandInput{Hint: "<@every 5m|@daily HH:MM> <prompt> | list | delete <id>"},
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
	}
}

// ExecuteSlashCommand dispatches the 7 built-in ACP slash commands. Unrecognized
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
		Version:        policy.PolicySnapshotVersion,
		SandboxMode:    mode,
		SandboxBackend: policy.BackendOS,
	}
}

func (h *connSessionHandle) cmdMode(ctx context.Context, args string) (acp.SlashCommandResult, error) {
	if err := h.requireAttached(); err != nil {
		return acp.SlashCommandResult{}, err
	}
	if strings.TrimSpace(args) == "" {
		eff := h.sessionPolicy()
		return acp.SlashCommandResult{
			Text: "Policy: " + eff.FormatSummary(),
		}, nil
	}
	patch, err := policy.ParseModePatch(args)
	if err != nil {
		return acp.SlashCommandResult{}, err
	}
	if patch.IsEmpty() {
		eff := h.sessionPolicy()
		return acp.SlashCommandResult{
			Text: "Policy: " + eff.FormatSummary(),
		}, nil
	}
	snap, err := h.UpdatePolicy(ctx, patch)
	if err != nil {
		return acp.SlashCommandResult{}, err
	}
	eff := h.sessionPolicy()
	return acp.SlashCommandResult{
		Text:     "Updated policy: " + eff.FormatSummary(),
		Snapshot: &snap,
	}, nil
}

func (h *connSessionHandle) cmdLoop(ctx context.Context, args string) (string, error) {
	if err := h.requireAttached(); err != nil {
		return "", err
	}
	trimmed := strings.TrimSpace(args)
	if trimmed == "" {
		return "", errors.New("usage: /loop <@every <dur>|@daily [HH:MM]> <prompt> | /loop list | /loop delete <id>")
	}
	fields := strings.Fields(trimmed)
	sub := strings.ToLower(fields[0])
	switch sub {
	case "list":
		if len(fields) > 1 {
			return "", errors.New("usage: /loop list")
		}
		jobs, err := h.registry.daemon.store.ListScheduledJobs(ctx)
		if err != nil {
			return "", err
		}
		return formatScheduledJobs(jobs), nil

	case "delete":
		if len(fields) != 2 {
			return "", errors.New("usage: /loop delete <id>")
		}
		jobID := strings.TrimSpace(fields[1])
		deleted, err := h.registry.daemon.store.DeleteScheduledJob(ctx, jobID)
		if err != nil {
			return "", err
		}
		if !deleted {
			return "", fmt.Errorf("scheduled job %q not found", jobID)
		}
		h.registry.daemon.store.RecordEvent(ctx, "acp", "job_deleted", h.entry.sessionID, "deleted scheduled job via /loop", "", map[string]any{"jobId": jobID})
		return fmt.Sprintf("Deleted scheduled job %s.", jobID), nil
	}

	now := time.Now().UTC()
	schedule, prompt, nextAt, err := parseLoopAddArgs(trimmed, now)
	if err != nil {
		return "", err
	}
	eff := h.sessionPolicy()
	execMode := eff.StoredModeString()
	if _, parseErr := policy.ParseSandboxMode(execMode); parseErr != nil {
		execMode = string(policy.SandboxWorkspaceWrite)
		eff.SandboxMode = policy.SandboxWorkspaceWrite
	}
	policyJSON, err := eff.MarshalSnapshot()
	if err != nil {
		return "", fmt.Errorf("marshal job policy snapshot: %w", err)
	}
	job := ScheduledJob{
		ID:           "job-" + rand.Text()[:8],
		Schedule:     schedule,
		CWD:          h.entry.cwd,
		Prompt:       prompt,
		ExecMode:     execMode,
		SandboxImage: h.entry.session.SandboxImageRef(),
		Model:        h.entry.session.Model(),
		PolicyJSON:   policyJSON,
		Enabled:      true,
		NextRunAt:    formatTS(nextAt),
	}
	created, err := h.registry.daemon.store.AddScheduledJob(ctx, job)
	if err != nil {
		return "", err
	}
	h.registry.daemon.store.RecordEvent(ctx, "acp", "job_added", h.entry.sessionID, "created scheduled job via /loop", "", map[string]any{
		"jobId":    created.ID,
		"schedule": created.Schedule,
		"cwd":      created.CWD,
	})
	return fmt.Sprintf("Scheduled job %s (%s)\nnextRunAt: %s\ncwd: %s\nmode: %s  policy: %s  model: %s\nprompt: %s",
		created.ID, created.Schedule, created.NextRunAt, created.CWD, created.ExecMode, eff.FormatSummary(), created.Model, created.Prompt), nil
}

func parseLoopAddArgs(raw string, now time.Time) (schedule, prompt string, nextAt time.Time, err error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", "", time.Time{}, errors.New("usage: /loop <@every <dur>|@daily [HH:MM]> <prompt>")
	}
	// Support optional quoted schedule: `/loop "@every 5m" check tests`.
	if s[0] == '"' || s[0] == '\'' {
		quote := s[0]
		end := strings.IndexByte(s[1:], quote)
		if end <= 0 {
			return "", "", time.Time{}, errors.New("unterminated quoted schedule")
		}
		schedule = strings.TrimSpace(s[1 : end+1])
		prompt = strings.TrimSpace(s[end+2:])
		if prompt == "" {
			return "", "", time.Time{}, errors.New("loop prompt is required")
		}
		if strings.EqualFold(schedule, "@daily") {
			schedule = "@daily 00:00"
		}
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
		// Bare `@daily <prompt>` defaults to 00:00 local time.
		schedule = "@daily 00:00"
		nextAt, err = ParseSchedule(schedule, now)
		if err != nil {
			return "", "", time.Time{}, err
		}
		return schedule, strings.TrimSpace(rest), nextAt, nil

	default:
		if _, err := ParseSchedule(first, now); err != nil {
			return "", "", time.Time{}, err
		}
		return "", "", time.Time{}, fmt.Errorf("unsupported schedule %q", first)
	}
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
		fmt.Fprintf(&out, "durad pid=%d  openSessions=%d  activeConns=%d\n", st.PID, st.OpenACPSessions, st.ActiveACPConns)
		fmt.Fprintf(&out, "scheduledJobs=%d  memoryActiveRevisions=%d\n", st.ScheduledJobs, st.Memory.ActiveRevisions)
		fmt.Fprintf(&out, "runCounts: %s\n", formatCountMap(st.RunCounts))
		fmt.Fprintf(&out, "queueCounts: %s\n", formatCountMap(st.QueueCounts))

		var highlighted []SupervisedRun
		for _, r := range st.SupervisedRuns {
			if r.State == RunStateActive || r.State == RunStateNeedsAttention || r.State == RunStateBackoff {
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
	if d.memoryEngine == nil {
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

		body, runErr := runRecallSubagent(recallCtx, ext.Provider(), h.entry.session.Model(), h.entry.cwd, d.memoryEngine, query)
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
	eng *memory.Engine,
	query string,
) (string, error) {
	tools := buildReadOnlyMemoryTools(eng, cwd)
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

type readOnlyMemoryTool struct {
	spec agent.ToolSpec
	run  func(ctx context.Context, args json.RawMessage) (any, error)
}

func (t *readOnlyMemoryTool) Spec() agent.ToolSpec { return t.spec }

func (t *readOnlyMemoryTool) Execute(ctx context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if trimmed := bytes.TrimSpace(args); len(trimmed) == 0 || string(trimmed) == "null" {
		args = json.RawMessage(`{}`)
	}
	res, err := t.run(ctx, args)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return nil, err
	}
	return []agent.Block{{Type: "text", Text: string(data)}}, nil
}

// buildReadOnlyMemoryTools constructs STRICTLY the 3 read-only in-process memory
// tools (memory_recall, memory_trace, memory_context) for /recall.
func buildReadOnlyMemoryTools(eng *memory.Engine, defaultCWD string) []agent.Tool {
	return []agent.Tool{
		&readOnlyMemoryTool{
			spec: agent.ToolSpec{
				Name:        "memory_recall",
				Description: "Read-only search across active memories, topic cards, session summaries, and failure anchors.",
				Parameters: json.RawMessage(`{
					"type":"object",
					"properties":{
						"query":{"type":"string","description":"Topic, symptom, error, or keywords to recall"},
						"files":{"type":"array","items":{"type":"string"},"description":"Optional related file paths"},
						"scope":{"type":"string","description":"Optional explicit scope"},
						"cwd":{"type":"string","description":"Optional working directory"},
						"mode":{"type":"string","enum":["all","anchor"],"description":"all (default) or anchor"},
						"limit":{"type":"integer","description":"Maximum hits (default 5)"}
					},
					"required":["query"]
				}`),
			},
			run: func(ctx context.Context, raw json.RawMessage) (any, error) {
				var in memory.MemoryRecallInput
				if err := json.Unmarshal(raw, &in); err != nil {
					return nil, fmt.Errorf("invalid memory_recall arguments: %w", err)
				}
				if strings.TrimSpace(in.Mode) == "" {
					in.Mode = "all"
				}
				if strings.TrimSpace(in.Cwd) == "" {
					in.Cwd = defaultCWD
				}
				return eng.Recall(ctx, in)
			},
		},
		&readOnlyMemoryTool{
			spec: agent.ToolSpec{
				Name:        "memory_trace",
				Description: "Read-only revision trace for a memory_id or whitelisted memory document read via target (summary, topics, topics/<slug>.md, summaries/<file>.md, profile, index, head, daily/YYYY-MM-DD.md).",
				Parameters: json.RawMessage(`{
					"type":"object",
					"properties":{
						"memory_id":{"type":"string","description":"Memory ID to trace"},
						"target":{"type":"string","description":"Whitelisted memory target to read"}
					}
				}`),
			},
			run: func(ctx context.Context, raw json.RawMessage) (any, error) {
				var in struct {
					MemoryID string `json:"memory_id"`
					Target   string `json:"target"`
				}
				if err := json.Unmarshal(raw, &in); err != nil {
					return nil, fmt.Errorf("invalid memory_trace arguments: %w", err)
				}
				memID := strings.TrimSpace(in.MemoryID)
				target := strings.TrimSpace(in.Target)
				if memID == "" && strings.HasPrefix(target, "m_") {
					memID, target = target, ""
				}
				switch {
				case memID != "" && target != "":
					return nil, errors.New("memory_trace accepts either memory_id or target, not both")
				case memID != "":
					return eng.Trace(ctx, memID)
				case target != "":
					return eng.ReadWithContext(ctx, target)
				default:
					return nil, errors.New("memory_trace requires memory_id or target")
				}
			},
		},
		&readOnlyMemoryTool{
			spec: agent.ToolSpec{
				Name:        "memory_context",
				Description: "Read-only view of the global memory summary, matched topic cards, and current workspace memory head.",
				Parameters: json.RawMessage(`{
					"type":"object",
					"properties":{
						"cwd":{"type":"string","description":"Optional working directory"},
						"scope":{"type":"string","description":"Optional explicit scope"}
					}
				}`),
			},
			run: func(ctx context.Context, raw json.RawMessage) (any, error) {
				var in struct {
					Cwd   string `json:"cwd"`
					Scope string `json:"scope"`
				}
				if err := json.Unmarshal(raw, &in); err != nil {
					return nil, fmt.Errorf("invalid memory_context arguments: %w", err)
				}
				if strings.TrimSpace(in.Cwd) == "" {
					in.Cwd = defaultCWD
				}
				return eng.ContextWithContext(ctx, in.Cwd, in.Scope)
			},
		},
	}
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
