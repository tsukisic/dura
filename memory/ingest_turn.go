package memory

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// IngestTurnInput is the unified turn write contract shared by hooks, Pi Roam,
// and transcript tail reads. It is intentionally transport-shaped: hosts pass
// what they observed for one completed turn, and the memory layer owns
// normalization, sanitization, scope resolution, and idempotent persistence.
type IngestTurnInput struct {
	Agent          string   `json:"agent"`
	SessionID      string   `json:"sessionId,omitempty"`
	TurnKey        string   `json:"turnKey,omitempty"`
	TurnSeq        int      `json:"turnSeq,omitempty"`
	Cwd            string   `json:"cwd,omitempty"`
	Scope          string   `json:"scope,omitempty"`
	UserText       string   `json:"userText,omitempty"`
	AssistantText  string   `json:"assistantText,omitempty"`
	ToolNames      []string `json:"toolNames,omitempty"`
	ToolLines      []string `json:"toolLines,omitempty"`
	ErrorSnippet   string   `json:"errorSnippet,omitempty"`
	TS             string   `json:"ts,omitempty"`
	SessionEnded   bool     `json:"sessionEnded,omitempty"`
	IsSubagent     bool     `json:"isSubagent,omitempty"`
	AgentType      string   `json:"agentType,omitempty"`
	TranscriptPath string   `json:"transcriptPath,omitempty"`
}

// IngestTurnResult reports whether a turn produced a new event, was an exact
// duplicate of one already written, or was intentionally skipped.
type IngestTurnResult struct {
	Written   int    `json:"written"`
	Duplicate bool   `json:"duplicate,omitempty"`
	Skipped   bool   `json:"skipped,omitempty"`
	Reason    string `json:"reason,omitempty"`
	EventID   string `json:"eventId,omitempty"`
	Scope     string `json:"scope,omitempty"`
}

const (
	ingestHeaderLimit        = 256
	ingestUserLimit          = 1536
	ingestAssistantLimit     = 1536
	ingestToolLineLimit      = 256
	ingestToolSummaryLimit   = 768
	ingestErrorLimit         = 1024
	ingestTranscriptSuffix   = ".jsonl"
	ingestReasonSubagent     = "subagent"
	ingestReasonTransient    = "transient"
	ingestReasonDelegated    = "delegated"
	ingestReasonStickySkip   = "sticky_skipped"
	ingestReasonSystem       = "system_origin"
	ingestReasonEmpty        = "empty"
	ingestReasonCwdTransient = "transient_cwd"
)

func normalizeIngestAgent(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "codex":
		return "codex", nil
	case "antigravity", "agy", "gemini":
		return "antigravity", nil
	case "pi":
		return "pi", nil
	case "pi-roam", "pi_roam", "piroam":
		return "pi-roam", nil
	case "dura":
		return "dura", nil
	default:
		return "", fmt.Errorf("未知的记忆宿主 %q", raw)
	}
}

func ingestAgentForHookHost(host string) string {
	switch host {
	case hookHostAntigravity:
		return "antigravity"
	default:
		return host
	}
}

func isSubagentAgentType(raw string) bool {
	agentType := strings.ToLower(strings.TrimSpace(raw))
	return agentType != "" && agentType != "main" && agentType != "user" && agentType != "default"
}

func hasNonEmptyString(items []string) bool {
	for _, item := range items {
		if strings.TrimSpace(item) != "" {
			return true
		}
	}
	return false
}

// IngestTurn accepts one completed turn and writes it to the existing events
// table. Body-bearing callers (Pi Roam, Pi CLI, direct calls) take the direct
// turn path; transcript-only Codex/Antigravity Stop hooks tail one .jsonl file.
func (e *MemoryEngine) IngestTurn(ctx context.Context, in IngestTurnInput) (IngestTurnResult, error) {
	if e == nil || e.store == nil {
		return IngestTurnResult{}, errors.New("记忆存储未打开")
	}
	ctx = contextOrBackground(ctx)
	agent, err := normalizeIngestAgent(in.Agent)
	if err != nil {
		return IngestTurnResult{}, err
	}
	sessionID := strings.TrimSpace(in.SessionID)
	cwd := strings.TrimSpace(in.Cwd)

	if in.IsSubagent || isSubagentAgentType(in.AgentType) {
		return IngestTurnResult{Skipped: true, Reason: ingestReasonSubagent}, nil
	}
	if hookCwdBlocked(cwd) {
		return IngestTurnResult{Skipped: true, Reason: ingestReasonCwdTransient}, nil
	}
	if sessionID != "" {
		skipped, err := e.routeStateSkipped(ctx, sessionID)
		if err != nil {
			return IngestTurnResult{}, err
		}
		if skipped {
			return IngestTurnResult{Skipped: true, Reason: ingestReasonStickySkip}, nil
		}
	}

	hasBody := strings.TrimSpace(in.UserText) != "" ||
		strings.TrimSpace(in.AssistantText) != "" ||
		strings.TrimSpace(in.ErrorSnippet) != "" ||
		hasNonEmptyString(in.ToolLines)
	transcriptPath := strings.TrimSpace(in.TranscriptPath)
	if transcriptPath != "" {
		if agent == "codex" || agent == "antigravity" {
			return e.ingestTranscriptTail(ctx, agent, cwd, transcriptPath)
		}
		if !hasBody {
			return e.ingestTranscriptTail(ctx, agent, cwd, transcriptPath)
		}
	}
	return e.ingestDirectTurn(ctx, agent, sessionID, cwd, in)
}

func (e *MemoryEngine) routeStateSkipped(ctx context.Context, sessionID string) (bool, error) {
	var skipped int
	err := e.store.db.QueryRowContext(ctx,
		`SELECT skipped FROM route_state WHERE session_id = ?`, sessionID).Scan(&skipped)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("读取会话路由状态: %w", err)
	}
	return skipped != 0, nil
}

func (e *MemoryEngine) ingestDirectTurn(ctx context.Context, agent, sessionID, cwd string, in IngestTurnInput) (IngestTurnResult, error) {
	if sessionID == "" {
		return IngestTurnResult{}, errors.New("ingest-turn 缺少 sessionId")
	}
	cleanUser := normalizeHostPrompt(agent, in.UserText)
	if isDelegatedSubagentMessage(in.UserText) || isDelegatedSubagentMessage(cleanUser) {
		scope := strings.TrimSpace(in.Scope)
		if scope == "" {
			if resolved, _, sErr := e.resolveIngestScope(ctx, in, sessionID, cwd); sErr == nil && resolved != "" {
				scope = resolved
			} else {
				scope = memoryGlobalScope
			}
		}
		if err := e.withRouteState(ctx, sessionID, scope, func(state *routeState) bool {
			if state.skipped {
				return false
			}
			state.skipped = true
			return true
		}); err != nil {
			return IngestTurnResult{}, err
		}
		return IngestTurnResult{Skipped: true, Reason: ingestReasonDelegated}, nil
	}
	if isSystemOriginPrompt(in.UserText, cleanUser) {
		return IngestTurnResult{Skipped: true, Reason: ingestReasonSystem}, nil
	}
	cleanUser = sanitizeMemoryPayload(strings.TrimSpace(cleanUser))
	cleanAssistant := sanitizeMemoryPayload(strings.TrimSpace(in.AssistantText))
	cleanErr := sanitizeMemoryPayload(strings.TrimSpace(in.ErrorSnippet))
	toolNames := cleanIngestToolNames(in.ToolNames)
	toolSummary := renderIngestToolSummary(toolNames, in.ToolLines)

	if cleanUser == "" && cleanAssistant == "" && cleanErr == "" && len(toolNames) == 0 {
		return IngestTurnResult{Skipped: true, Reason: ingestReasonEmpty}, nil
	}

	ts, parsedTS := normalizeIngestTimestamp(in.TS, e.now())
	scope, scopeInfo, err := e.resolveIngestScope(ctx, in, sessionID, cwd)
	if err != nil {
		return IngestTurnResult{}, err
	}

	turnKey := strings.TrimSpace(in.TurnKey)
	if turnKey == "" {
		// Derive fallback idempotency key strictly from deterministic caller
		// inputs (never server wall-clock now()) so cross-second retries collapse
		// while distinct turns (different TurnSeq or tool activity) stay distinct.
		sum := sha256.Sum256([]byte(
			strconv.Itoa(in.TurnSeq) + "\x00" +
				cleanUser + "\x00" +
				cleanAssistant + "\x00" +
				toolSummary + "\x00" +
				cleanErr + "\x00" +
				strings.TrimSpace(in.TS),
		))
		turnKey = hex.EncodeToString(sum[:])[:16]
	}
	idSum := sha256.Sum256([]byte(agent + "\x00" + sessionID + "\x00" + turnKey))
	eventID := "turn_" + hex.EncodeToString(idSum[:12])

	body := renderIngestTurnBody(agent, sessionID, cwd, in.TurnSeq, parsedTS,
		cleanUser, cleanAssistant, toolSummary, cleanErr)
	kind := "turn"
	if in.SessionEnded {
		kind = "turn_final"
	}
	repo := strings.TrimPrefix(scope, "project:")
	repo = strings.TrimPrefix(repo, "dir:")
	eventCwd := cwd
	if eventCwd == "" {
		eventCwd = scopeInfo.Cwd
	}
	payloadRef := fmt.Sprintf("turn:%s/%s#%s", agent, sessionID, turnKey)
	result, err := e.store.db.ExecContext(ctx, `INSERT OR IGNORE INTO events
		(id, source, kind, scope, repo, cwd, branch, commit_sha, session_id, turn_seq, ts, payload_ref, body, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		eventID, "session:"+agent, kind, scope, repo, eventCwd,
		scopeInfo.Branch, scopeInfo.Commit, sessionID, in.TurnSeq, ts, payloadRef, body, ts)
	if err != nil {
		return IngestTurnResult{}, fmt.Errorf("写入回合事件: %w", err)
	}
	written, err := result.RowsAffected()
	if err != nil {
		return IngestTurnResult{}, fmt.Errorf("读取回合写入结果: %w", err)
	}
	if written == 0 {
		return IngestTurnResult{Written: 0, Duplicate: true, EventID: eventID, Scope: scope}, nil
	}
	return IngestTurnResult{Written: int(written), EventID: eventID, Scope: scope}, nil
}

func (e *MemoryEngine) resolveIngestScope(ctx context.Context, in IngestTurnInput, sessionID, cwd string) (string, MemoryScope, error) {
	if explicit := strings.TrimSpace(in.Scope); explicit != "" {
		if cwd != "" {
			info, err := e.resolveMemoryScope(cwd, explicit)
			if err != nil {
				return "", MemoryScope{}, err
			}
			return explicit, info, nil
		}
		return explicit, MemoryScope{Scope: explicit, Origin: "explicit"}, nil
	}
	var info MemoryScope
	if cwd != "" {
		resolved, err := e.resolveMemoryScope(cwd, "")
		if err != nil {
			return "", MemoryScope{}, err
		}
		info = resolved
		if scope := strings.TrimSpace(resolved.Scope); scope != "" {
			return scope, info, nil
		}
	}
	if sessionID != "" {
		var routeScope string
		err := e.store.db.QueryRowContext(ctx,
			`SELECT scope FROM route_state WHERE session_id = ?`, sessionID).Scan(&routeScope)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return "", MemoryScope{}, fmt.Errorf("读取会话路由 scope: %w", err)
		}
		if err == nil && strings.TrimSpace(routeScope) != "" {
			info.Scope = strings.TrimSpace(routeScope)
			return info.Scope, info, nil
		}
	}
	info.Scope = memoryGlobalScope
	return memoryGlobalScope, info, nil
}

func normalizeIngestTimestamp(raw string, now time.Time) (string, time.Time) {
	if trimmed := strings.TrimSpace(raw); trimmed != "" {
		if at := parseSessionTime(trimmed); !at.IsZero() {
			return at.UTC().Format(time.RFC3339), at
		}
	}
	nowUTC := now.UTC()
	return nowUTC.Format(time.RFC3339), nowUTC
}

func cleanIngestToolNames(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	out := make([]string, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, name := range raw {
		cleaned := oneLineText(strings.TrimSpace(name))
		if cleaned == "" {
			continue
		}
		if _, ok := seen[cleaned]; ok {
			continue
		}
		seen[cleaned] = struct{}{}
		out = append(out, cleaned)
	}
	return out
}

func renderIngestToolSummary(names, lines []string) string {
	var parts []string
	if len(names) > 0 {
		parts = append(parts, strings.Join(names, ", "))
	}
	for _, line := range lines {
		cleaned := sanitizeMemoryPayload(strings.TrimSpace(line))
		if cleaned == "" {
			continue
		}
		cleaned = truncateHeadTailBytes(cleaned, ingestToolLineLimit)
		cleaned = oneLineText(cleaned)
		if cleaned != "" {
			parts = append(parts, cleaned)
		}
	}
	if len(parts) == 0 {
		return ""
	}
	summary := oneLineText(strings.Join(parts, " | "))
	// Keep the controlled tool summary from breaking the "[tools: ...]:" marker
	// parsed by Stage 1 line tiering.
	summary = strings.ReplaceAll(summary, "]:", "] :")
	return truncateHeadTailBytes(summary, ingestToolSummaryLimit)
}

func renderIngestTurnBody(
	agent, sessionID, cwd string,
	turnSeq int,
	at time.Time,
	userText, assistantText, toolSummary, errText string,
) string {
	var b strings.Builder
	header := fmt.Sprintf("[session %s/%s] cwd=%s", agent, sessionID, cwd)
	header = truncateHeadTailBytes(oneLineText(header), ingestHeaderLimit)
	b.WriteString(header)
	b.WriteByte('\n')

	userSeq := max(turnSeq, 1)
	assistantSeq := userSeq + 1
	stamp := ""
	if !at.IsZero() {
		stamp = at.UTC().Format("2006-01-02T15:04Z") + " "
	}

	if userText != "" {
		segment := truncateHeadTailBytes(userText, ingestUserLimit)
		fmt.Fprintf(&b, "%sturn %d user: %s\n", stamp, userSeq, oneLineText(segment))
	}
	if assistantText != "" || toolSummary != "" || errText != "" {
		fmt.Fprintf(&b, "%sturn %d assistant", stamp, assistantSeq)
		if toolSummary != "" {
			b.WriteString(" [tools: " + toolSummary + "]")
		}
		b.WriteString(": ")
		if assistantText != "" {
			segment := truncateHeadTailBytes(assistantText, ingestAssistantLimit)
			b.WriteString(oneLineText(segment))
		}
		if errText != "" {
			if assistantText != "" {
				b.WriteByte(' ')
			}
			segment := truncateHeadTailBytes(errText, ingestErrorLimit)
			b.WriteString("ERROR " + oneLineText(segment))
		}
		b.WriteByte('\n')
	}
	return truncateBytes(b.String(), sessionSnippetBytes)
}

func (e *MemoryEngine) ingestTranscriptTail(ctx context.Context, agent, cwd, rawPath string) (IngestTurnResult, error) {
	if agent != "codex" && agent != "antigravity" {
		return IngestTurnResult{}, fmt.Errorf("宿主 %s 不支持 transcriptPath 尾读（仅支持 codex、antigravity）", agent)
	}
	file, info, cleanPath, realPath, err := openSafeTranscriptFile(rawPath)
	if err != nil {
		return IngestTurnResult{}, err
	}
	defer func() {
		if file != nil {
			_ = file.Close()
		}
	}()
	if isAlwaysTransientPathString(cleanSlashPath(cleanPath)) ||
		isAlwaysTransientPathString(cleanSlashPath(realPath)) ||
		hookCwdBlocked(cwd) {
		return IngestTurnResult{Skipped: true, Reason: ingestReasonTransient}, nil
	}
	metaPath := ""
	if agent == "antigravity" {
		if strings.EqualFold(filepath.Base(cleanPath), "transcript.jsonl") {
			full := filepath.Join(filepath.Dir(cleanPath), "transcript_full.jsonl")
			if fullFile, fullInfo, fullClean, fullReal, fullErr := openSafeTranscriptFile(full); fullErr == nil {
				if !isAlwaysTransientPathString(cleanSlashPath(fullReal)) {
					_ = file.Close()
					file, info, cleanPath, realPath = fullFile, fullInfo, fullClean, fullReal
				} else {
					_ = fullFile.Close()
				}
			}
		}
		metaPath = antigravityMetaPathForTranscript(cleanPath)
	}
	if sid := sessionIDForPath(agent, cleanPath); sid != "" {
		skipped, err := e.routeStateSkipped(ctx, sid)
		if err != nil {
			return IngestTurnResult{}, err
		}
		if skipped {
			return IngestTurnResult{Skipped: true, Reason: ingestReasonStickySkip}, nil
		}
	}

	filterTransient := os.Getenv("DURA_HOOK_ALLOW_TEMP_CWD") != "1" ||
		isAlwaysTransientPathString(cleanSlashPath(cleanPath)) ||
		isAlwaysTransientPathString(cleanSlashPath(realPath))
	scanner := sessionScanner{
		engine:               e,
		now:                  e.now(),
		quiet:                0,
		filterTransient:      filterTransient,
		filterCacheTransient: true,
	}
	item := scanner.scanOpenFile(ctx, sessionSource{Agent: agent, Path: cleanPath, Meta: metaPath}, file, info)
	switch item.Status {
	case sessionStatusDelegated:
		return IngestTurnResult{Skipped: true, Reason: ingestReasonDelegated}, nil
	case sessionStatusTransient:
		return IngestTurnResult{Skipped: true, Reason: ingestReasonTransient}, nil
	case sessionStatusRetry, sessionStatusGaveUp:
		if item.Error != "" {
			return IngestTurnResult{}, fmt.Errorf("尾读会话 %s 失败: %s", item.SessionID, item.Error)
		}
		return IngestTurnResult{}, fmt.Errorf("尾读会话 %s 失败（%s）", item.SessionID, item.Status)
	default:
		return IngestTurnResult{Written: item.Events, Scope: item.Scope}, nil
	}
}

func isAllowedSystemDirSymlink(path string) bool {
	switch filepath.Clean(path) {
	case "/var", "/tmp", "/etc":
		return true
	default:
		return false
	}
}

func rejectParentSymlinks(dir string) error {
	clean := filepath.Clean(dir)
	if clean == "" || clean == "." || clean == string(filepath.Separator) {
		return nil
	}
	// Walk from the top down so we inspect every intermediate directory component.
	var parts []string
	cur := clean
	for cur != string(filepath.Separator) && cur != "." && cur != "" {
		parts = append(parts, cur)
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	for i := len(parts) - 1; i >= 0; i-- {
		p := parts[i]
		if isAllowedSystemDirSymlink(p) {
			continue
		}
		info, err := os.Lstat(p)
		if err != nil {
			return fmt.Errorf("transcriptPath 父目录不可用: %w", err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return errors.New("拒绝读取包含符号链接父目录的 transcriptPath")
		}
	}
	return nil
}

// openSafeTranscriptFile rejects symlink parents, opens the leaf with
// O_NOFOLLOW (eliminating leaf symlink TOCTOU), verifies the opened descriptor
// is a regular .jsonl file, and returns the live descriptor + FileInfo so
// fingerprinting and tail reading reuse the exact same file.
func openSafeTranscriptFile(rawPath string) (*os.File, os.FileInfo, string, string, error) {
	cleanPath := filepath.Clean(rawPath)
	if err := rejectParentSymlinks(filepath.Dir(cleanPath)); err != nil {
		return nil, nil, "", "", err
	}
	file, err := os.OpenFile(cleanPath, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, nil, "", "", errors.New("拒绝读取符号链接 transcriptPath")
		}
		return nil, nil, "", "", fmt.Errorf("transcriptPath 不可用: %w", err)
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, nil, "", "", fmt.Errorf("transcriptPath 不可用: %w", err)
	}
	if !info.Mode().IsRegular() {
		_ = file.Close()
		return nil, nil, "", "", errors.New("transcriptPath 不是常规文件")
	}
	if !strings.HasSuffix(strings.ToLower(cleanPath), ingestTranscriptSuffix) {
		_ = file.Close()
		return nil, nil, "", "", errors.New("transcriptPath 必须是 .jsonl 文件")
	}
	realPath, err := filepath.EvalSymlinks(cleanPath)
	if err != nil {
		_ = file.Close()
		return nil, nil, "", "", fmt.Errorf("transcriptPath 不可用: %w", err)
	}
	if !strings.HasSuffix(strings.ToLower(realPath), ingestTranscriptSuffix) {
		_ = file.Close()
		return nil, nil, "", "", errors.New("transcriptPath 必须是 .jsonl 文件")
	}
	realInfo, err := os.Stat(realPath)
	if err != nil || !os.SameFile(info, realInfo) {
		_ = file.Close()
		return nil, nil, "", "", errors.New("transcriptPath 在校验期间发生变化")
	}
	return file, info, cleanPath, realPath, nil
}

func antigravityMetaPathForTranscript(resolved string) string {
	// <root>/brain/<id>/.system_generated/logs/transcript_full.jsonl
	brainDir := filepath.Dir(filepath.Dir(filepath.Dir(filepath.Dir(resolved))))
	if filepath.Base(brainDir) == "brain" {
		return filepath.Join(filepath.Dir(brainDir), "cache", "conversation_metadata.json")
	}
	return ""
}
