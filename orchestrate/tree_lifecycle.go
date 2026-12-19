package orchestrate

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/procmanager"
	"github.com/tsukisic/dura/trace"
)

// onChildSettleTx releases write leases and records cancellation inside the
// exact transaction that settles a child conversation's submission. For unwaited
// background subagents (NotifyTaskID == 0), it also enqueues a FollowUpKeep
// notification into the parent conversation.
func (m *TreeManager) onChildSettleTx(tx *durable.Tx, sub durable.TurnSubmission, summary string) error {
	state, err := readTreeStateTx(tx)
	if err != nil {
		return err
	}
	rec, ok := state.Agents[sub.ConversationID]
	if !ok {
		return fmt.Errorf("orchestrate: subagent %q not found at settlement", sub.ConversationID)
	}
	target, err := turnTarget(sub)
	if err != nil {
		return err
	}
	turn := target.Turn
	cfg := m.config()
	truncated := truncateSummary(summary, cfg.MaxOutputBytes)
	status := string(sub.Status)

	if err := tx.DeleteWriteLeasesByConversation(rec.ID); err != nil {
		return err
	}
	rec.Cancelled = rec.Cancelled || sub.Status == durable.SubmissionCanceled
	rec.UpdatedAt = time.Now().UTC()
	if root := m.session(); root != nil {
		rec.UpdatedAt = root.Now()
	}
	state.Agents[rec.ID] = rec
	if err := writeTreeStateTx(tx, state); err != nil {
		return err
	}

	// Background subagent (no live waiting parent tool task): inject result into parent's next turn.
	isBackground := sub.NotifyTaskID == 0
	if !isBackground {
		waiter, err := tx.GetTask(sub.NotifyTaskID)
		if errors.Is(err, durable.ErrNotFound) {
			isBackground = true
		} else if err != nil {
			return err
		} else if waiter.Status.Terminal() {
			isBackground = true
		}
	}
	if isBackground && sub.Status != durable.SubmissionCanceled {
		parentConv := rec.ParentID
		if parentConv == "" {
			parentConv = durable.RootConversationID
		}
		var body string
		if sub.Status == durable.SubmissionCompleted {
			body = fmt.Sprintf("[subagent_result id=%s turn=%d status=completed]\n%s", rec.ID, turn, truncated)
		} else {
			body = fmt.Sprintf("[subagent_result id=%s turn=%d status=%s error=%s]\n%s", rec.ID, turn, status, sub.Error, truncated)
		}
		if err := durablesession.EnqueueFollowUpKeepTx(tx, parentConv, body); err != nil {
			return err
		}
	}

	metaKey := sub.ConversationID + "\x00" + sub.TurnKey
	meta := settledChildMeta{
		parentID: rec.ParentID,
		workDir:  rec.WorkDir,
		turn:     turn,
	}
	tx.AfterCommit(func() {
		m.notifiedMu.Lock()
		if m.settledMeta == nil {
			m.settledMeta = make(map[string]settledChildMeta)
		}
		m.settledMeta[metaKey] = meta
		m.notifiedMu.Unlock()
	})
	return nil
}

// onChildSettled emits post-commit trace and SubagentStop hook notifications.
func (m *TreeManager) onChildSettled(sub durable.TurnSubmission, summary string) {
	root := m.session()
	metaKey := sub.ConversationID + "\x00" + sub.TurnKey
	m.notifiedMu.Lock()
	meta, hasMeta := m.settledMeta[metaKey]
	delete(m.settledMeta, metaKey)
	m.notifiedMu.Unlock()

	parentID := meta.parentID
	workDir := meta.workDir
	turn := meta.turn
	if !hasMeta || turn <= 0 {
		turn = parseSubagentTurnNumber(sub.TurnKey)
	}
	cfg := m.config()
	truncated := truncateSummary(summary, cfg.MaxOutputBytes)
	parentLabel := parentLabelFor(parentID)
	traceID := m.traceIDForSession(root, "")
	status := string(sub.Status)

	m.recordTrace(root, trace.Event{
		Kind:          "subagent_complete",
		TaskID:        int64(sub.GenerationID),
		StepID:        sub.TurnKey,
		TraceID:       traceID,
		AgentID:       sub.ConversationID,
		ParentAgentID: parentLabel,
		Phase:         fmt.Sprintf("turn:%d", turn),
		Status:        status,
		Engine:        string(EngineDurable),
	})
	if root != nil {
		if err := root.CloseChild(sub.ConversationID); err != nil {
			slog.Warn("orchestrate: close settled child", "conversation_id", sub.ConversationID, "error", err)
		}
		// Post-commit only: the settlement above is already durable, so the
		// subscriber cannot observe an unsettled turn.
		m.emitSubagentEnd(root, sub, workDir)
	}
	m.notifySubagentStopForSession(root, sub.ConversationID, parentLabel, turn, status, truncated, sub.Error, workDir, traceID)
}

// stageSubagentLifecycle records metadata for a subagent generation before its
// admitting transaction commits, so a fast background settlement can never emit
// EventSubagentEnd ahead of EventSubagentStart or lose the full prompt title.
func (m *TreeManager) stageSubagentLifecycle(genID durable.TaskID, agentID, title, cwd string) {
	if genID == 0 {
		return
	}
	m.lifecycleMu.Lock()
	if m.subagentEvents == nil {
		m.subagentEvents = make(map[durable.TaskID]subagentGenLifecycle)
	}
	m.subagentEvents[genID] = subagentGenLifecycle{
		agentID: agentID,
		title:   title,
		cwd:     cwd,
	}
	m.lifecycleMu.Unlock()
}

// discardSubagentLifecycle removes staged metadata if the admitting transaction
// rolled back.
func (m *TreeManager) discardSubagentLifecycle(genID durable.TaskID) {
	if genID == 0 {
		return
	}
	m.lifecycleMu.Lock()
	delete(m.subagentEvents, genID)
	m.lifecycleMu.Unlock()
}

// emitSubagentStart publishes EventSubagentStart once after commit. If a fast
// child already settled and emitted both Start and End, this cleans up the
// tombstone without double-emitting.
func (m *TreeManager) emitSubagentStart(root *durablesession.Session, genID durable.TaskID, agentID, title, cwd string) {
	if root == nil || genID == 0 {
		return
	}
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	entry, ok := m.subagentEvents[genID]
	if ok && entry.settled {
		delete(m.subagentEvents, genID)
		return
	}
	if ok && entry.started {
		return
	}
	if !ok {
		entry = subagentGenLifecycle{agentID: agentID, title: title, cwd: cwd}
	}
	entry.started = true
	if m.subagentEvents == nil {
		m.subagentEvents = make(map[durable.TaskID]subagentGenLifecycle)
	}
	m.subagentEvents[genID] = entry
	root.EmitEvent(agent.Event{
		Type:       agent.EventSubagentStart,
		SubagentID: entry.agentID,
		Title:      entry.title,
		CWD:        entry.cwd,
	})
}

// emitSubagentEnd publishes EventSubagentEnd after commit, emitting the paired
// EventSubagentStart first if the child settled faster than its spawner returned.
func (m *TreeManager) emitSubagentEnd(root *durablesession.Session, sub durable.TurnSubmission, workDir string) {
	if root == nil {
		return
	}
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	title := ""
	cwd := workDir
	if entry, ok := m.subagentEvents[sub.GenerationID]; ok {
		title = entry.title
		if cwd == "" {
			cwd = entry.cwd
		}
		if !entry.started {
			root.EmitEvent(agent.Event{
				Type:       agent.EventSubagentStart,
				SubagentID: entry.agentID,
				Title:      entry.title,
				CWD:        entry.cwd,
			})
			entry.started = true
			entry.settled = true
			m.subagentEvents[sub.GenerationID] = entry
		} else {
			delete(m.subagentEvents, sub.GenerationID)
		}
	}
	root.EmitEvent(agent.Event{
		Type:       agent.EventSubagentEnd,
		SubagentID: sub.ConversationID,
		Title:      title,
		CWD:        cwd,
		StopReason: mapSubagentStopReason(sub.Status),
		Error:      sub.Error,
	})
}

// subagentTitle renders a short readable title for a subagent lifecycle event:
// the role and id followed by the truncated first line of its prompt.
func subagentTitle(agentID, role, prompt string) string {
	label := strings.TrimSpace(agentID)
	if role = strings.TrimSpace(role); role != "" {
		label = role + " " + label
	}
	line := strings.TrimSpace(prompt)
	if idx := strings.IndexByte(line, '\n'); idx >= 0 {
		line = strings.TrimSpace(line[:idx])
	}
	if line == "" {
		return label
	}
	const maxTitlePromptRunes = 80
	if runes := []rune(line); len(runes) > maxTitlePromptRunes {
		line = string(runes[:maxTitlePromptRunes]) + "..."
	}
	return label + ": " + line
}

// mapSubagentStopReason maps a settled child submission onto an ACP stop reason.
func mapSubagentStopReason(status durable.SubmissionStatus) string {
	switch status {
	case durable.SubmissionCompleted:
		return "end_turn"
	case durable.SubmissionCanceled:
		return "cancelled"
	default:
		return "error"
	}
}

func lastAssistantText(messages []agent.Message, limit int) (string, bool) {
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Role != "assistant" {
			continue
		}
		var b strings.Builder
		for _, block := range messages[i].Content {
			if block.Type == "text" && block.Text != "" {
				if b.Len() > 0 {
					b.WriteByte('\n')
				}
				b.WriteString(block.Text)
			}
		}
		text := b.String()
		if limit > 0 && len(text) > limit {
			return text[:limit] + "\n[truncated]", true
		}
		return text, false
	}
	return "", false
}

// CancelSubtree durably cancels targetID and all of its descendants from the root scope.
func (m *TreeManager) CancelSubtree(ctx context.Context, targetID, reason string) ([]string, error) {
	return m.CancelSubtreeForCaller(ctx, "", targetID, reason)
}

// CancelSubtreeForCaller durably cancels targetID and all of its descendants on
// behalf of callerAgentID ("" for the root session).
func (m *TreeManager) CancelSubtreeForCaller(ctx context.Context, callerAgentID, targetID, reason string) ([]string, error) {
	return m.cancelSubtreeOnSession(ctx, m.session(), callerAgentID, targetID, reason)
}

func (m *TreeManager) cancelSubtreeOnSession(ctx context.Context, root *durablesession.Session, callerAgentID, targetID, reason string) ([]string, error) {
	if root == nil {
		return nil, errors.New("orchestrate: tree manager not attached")
	}
	return m.cancelTree(ctx, root, callerAgentID, targetID, reason, false)
}

// CancelAllActive cancels every currently active subagent (both foreground and
// background) across the entire subagent tree.
func (m *TreeManager) CancelAllActive(ctx context.Context, reason string) error {
	return m.cancelAllActiveForSession(ctx, m.session(), reason)
}

func (m *TreeManager) cancelAllActiveForSession(ctx context.Context, root *durablesession.Session, reason string) error {
	if root == nil {
		return nil
	}
	_, err := m.cancelTree(ctx, root, "", durable.RootConversationID, reason, true)
	return err
}

func (m *TreeManager) cancelTree(ctx context.Context, root *durablesession.Session, callerID, targetID, reason string, activeOnly bool) ([]string, error) {
	if callerID != "" && callerID == targetID {
		return nil, fmt.Errorf("orchestrate: subagent %q cannot cancel itself", callerID)
	}
	if reason == "" {
		reason = "canceled"
	}
	type canceledAgent struct {
		rec  SubagentRecord
		turn int
	}
	var canceled []canceledAgent
	if err := root.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		var ids []string
		if activeOnly {
			for id := range state.Agents {
				ids = append(ids, id)
			}
		} else {
			if _, ok := state.Agents[targetID]; !ok {
				return fmt.Errorf("orchestrate: subagent %q not found", targetID)
			}
			if callerID != "" && !isStrictDescendant(state.Agents, callerID, targetID) {
				return fmt.Errorf("orchestrate: subagent %q is not authorized to cancel %q (not a descendant)", callerID, targetID)
			}
			ids = collectSubtreeIDs(state.Agents, targetID)
		}
		if _, err := tx.CancelConversationSubtree(targetID, reason, !activeOnly); err != nil {
			return err
		}
		now := root.Now()
		for _, id := range ids {
			rec := state.Agents[id]
			view, err := readTurnViewTx(tx, rec)
			if err != nil {
				return err
			}
			running := view.running() && !rec.Cancelled
			if activeOnly && !running {
				continue
			}
			item := canceledAgent{rec: rec}
			if running {
				item.turn = view.Turn
			}
			canceled = append(canceled, item)
			rec.Cancelled, rec.UpdatedAt = true, now
			state.Agents[id] = rec
		}
		if len(canceled) == 0 {
			return nil
		}
		return writeTreeStateTx(tx, state)
	}); err != nil {
		return nil, err
	}
	if len(canceled) == 0 {
		return nil, nil
	}
	root.EnsureBackgroundScheduler()
	var ids []string
	var cleanupErr error
	cfg := m.config()
	processRoot := cfg.ProcessRootAlias
	if processRoot == "" {
		processRoot = root.SessionID()
	}
	traceID := m.traceIDForSession(root, "")
	for _, item := range canceled {
		rec := item.rec
		ids = append(ids, rec.ID)
		if err := root.CloseChild(rec.ID); err != nil {
			slog.Warn("orchestrate: close canceled child", "conversation_id", rec.ID, "error", err)
		}
		if cfg.Processes != nil && processRoot != "" {
			cleanupErr = errors.Join(cleanupErr, cfg.Processes.Stop(context.WithoutCancel(ctx), processRoot, func(info procmanager.Info) bool {
				return info.Owner == rec.ID
			}))
		}
		parentLabel := parentLabelFor(rec.ParentID)
		if !activeOnly {
			m.recordTrace(root, trace.Event{
				Kind: "subagent_cancel", TraceID: traceID, AgentID: rec.ID, ParentAgentID: parentLabel,
				Phase: "cancel", Status: "canceled", Engine: string(EngineDurable),
			})
		}
		if item.turn != 0 {
			m.notifySubagentStopForSession(root, rec.ID, parentLabel, item.turn, "canceled", "", reason, rec.WorkDir, traceID)
		}
	}
	return ids, cleanupErr
}

func (m *TreeManager) notifySubagentStopForSession(root *durablesession.Session, subagentID, parentID string, turn int, status, summary, errMsg, workDir, traceID string) {
	eventID := fmt.Sprintf("%s:turn:%d:%s", subagentID, turn, status)
	dedupKey := fmt.Sprintf("%p:%s", root, eventID)
	m.notifiedMu.Lock()
	if m.notifiedStops == nil {
		m.notifiedStops = make(map[string]bool)
	}
	if m.notifiedStops[dedupKey] {
		m.notifiedMu.Unlock()
		return
	}
	m.notifiedStops[dedupKey] = true
	m.notifiedMu.Unlock()

	sessionID := ""
	if root != nil {
		sessionID = root.SessionID()
	}
	ev := durablesession.SubagentStopEvent{
		SessionID:     sessionID,
		EventID:       eventID,
		SubagentID:    subagentID,
		ParentAgentID: parentID,
		Turn:          turn,
		Status:        status,
		Summary:       summary,
		Error:         errMsg,
		CWD:           workDir,
		TraceID:       traceID,
	}
	cfg := m.config()
	if root != nil {
		if cfg.Hooks != nil {
			root.NotifySubagentStopWithHooks(context.Background(), cfg.Hooks, ev)
			return
		}
		root.NotifySubagentStop(context.Background(), ev)
		return
	}
	if cfg.Hooks != nil {
		hooks := cfg.Hooks
		go func() {
			notifyCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			started := time.Now()
			err := hooks.SubagentStop(notifyCtx, ev)
			dur := time.Since(started).Milliseconds()
			if err != nil {
				m.recordTrace(root, trace.Event{
					Kind:          "hook_degraded",
					Phase:         "SubagentStop",
					TraceID:       traceID,
					AgentID:       subagentID,
					ParentAgentID: parentID,
					Disposition:   string(durablesession.FailOpen),
					Status:        status,
					DurationMS:    dur,
					ErrorKind:     "hook_error",
				})
				return
			}
			m.recordTrace(root, trace.Event{
				Kind:          "hook_run",
				Phase:         "SubagentStop",
				TraceID:       traceID,
				AgentID:       subagentID,
				ParentAgentID: parentID,
				Disposition:   "notified",
				Status:        status,
				DurationMS:    dur,
			})
		}()
	}
}
