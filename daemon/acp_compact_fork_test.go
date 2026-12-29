package daemon_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/transcript"
)

// echoProvider answers every request (prompt turn or summary) with a text that
// names the last user text, so both flows are observable.
func echoProvider() *cwScriptedProvider {
	return &cwScriptedProvider{
		cw: 128000,
		fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
			last := ""
			if len(req.Messages) > 0 {
				for _, block := range req.Messages[len(req.Messages)-1].Content {
					if block.Type == "text" {
						last = block.Text
					}
				}
			}
			return agent.Reply{
				Content:    []agent.Block{{Type: "text", Text: "reply:" + last}},
				StopReason: "stop",
			}, nil
		},
	}
}

func compactionUpdates(notifs []map[string]any) []map[string]any {
	var out []map[string]any
	for _, notif := range notifs {
		params, _ := notif["params"].(map[string]any)
		update, _ := params["update"].(map[string]any)
		if update["sessionUpdate"] == "compaction_update" {
			out = append(out, update)
		}
	}
	return out
}

func TestACPSlashCompactAdvertiseAndNotify(t *testing.T) {
	t.Parallel()
	d, workDir := startSlashTestDaemon(t, echoProvider(), "workspace-write", false)
	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()

	if resp, _ := c.call("initialize", map[string]any{"protocolVersion": 1}); resp["error"] != nil {
		t.Fatalf("initialize: %v", resp["error"])
	}

	newResp, _ := c.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	if newResp["error"] != nil {
		t.Fatalf("session/new: %v", newResp["error"])
	}
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)

	advertised := c.readNextNotification()
	update := advertised["params"].(map[string]any)["update"].(map[string]any)
	var names []string
	for _, raw := range update["availableCommands"].([]any) {
		names = append(names, raw.(map[string]any)["name"].(string))
	}
	if !slices.Contains(names, "compact") {
		t.Fatalf("/compact is not advertised: %v", names)
	}

	// 1. An empty session has nothing to compact; the command stays friendly.
	resp, text, notifs := c.promptText(sessionID, "/compact")
	if resp["error"] != nil {
		t.Fatalf("/compact on an empty session must not fail: %v", resp["error"])
	}
	if text != "Nothing to compact." {
		t.Fatalf("/compact on an empty session = %q", text)
	}
	for _, update := range compactionUpdates(notifs) {
		if update["status"] == "failed" {
			t.Fatalf("a no-op compaction must not be reported as failed: %v", update)
		}
	}

	// 2. Build history, then compact it.
	for _, prompt := range []string{"one", "two", "three"} {
		if resp, _, _ := c.promptText(sessionID, prompt); resp["error"] != nil {
			t.Fatalf("prompt %q: %v", prompt, resp["error"])
		}
	}
	dbPath := sessionDBPath(t, d, sessionID)
	before := readEntries(t, dbPath)
	if len(before) != 6 {
		t.Fatalf("expected 6 entries before compaction, got %d", len(before))
	}

	resp, text, notifs = c.promptText(sessionID, "/compact focus on the goal")
	if resp["error"] != nil {
		t.Fatalf("/compact failed: %v", resp["error"])
	}
	if text != "Compacted conversation history." {
		t.Fatalf("/compact = %q", text)
	}
	updates := compactionUpdates(notifs)
	if len(updates) != 2 {
		t.Fatalf("expected in_progress and completed compaction updates, got %v", updates)
	}
	if updates[0]["status"] != "in_progress" || updates[1]["status"] != "completed" {
		t.Fatalf("unexpected compaction statuses: %v", updates)
	}
	if updates[0]["compactionId"] == "" || updates[0]["compactionId"] != updates[1]["compactionId"] {
		t.Fatalf("compactionId must be stable: %v", updates)
	}
	summary, _ := updates[1]["summary"].([]any)
	if len(summary) == 0 {
		t.Fatalf("completed compaction must carry a summary: %v", updates[1])
	}
	if body, _ := summary[0].(map[string]any)["text"].(string); !strings.Contains(body, "reply:") {
		t.Fatalf("unexpected summary text %q", body)
	}

	// 3. The compaction is durable: the transcript gained a compaction entry.
	after := readEntries(t, dbPath)
	var compactionEntries int
	for _, entry := range after {
		if entry.Type == transcript.EntryCompaction {
			compactionEntries++
		}
	}
	if compactionEntries != 1 || len(after) != len(before)+1 {
		t.Fatalf("expected one appended compaction entry, got %d entries and %d compactions", len(after), compactionEntries)
	}
}

func TestACPSessionForkFromOpenAndClosedSessions(t *testing.T) {
	t.Parallel()
	d, workDir := startSlashTestDaemon(t, echoProvider(), "workspace-write", false)
	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()

	if resp, _ := c.call("initialize", map[string]any{"protocolVersion": 1}); resp["error"] != nil {
		t.Fatalf("initialize: %v", resp["error"])
	}

	newResp, _ := c.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	if newResp["error"] != nil {
		t.Fatalf("session/new: %v", newResp["error"])
	}
	sourceID := newResp["result"].(map[string]any)["sessionId"].(string)
	_ = c.readNextNotification() // available_commands_update

	resp, text, _ := c.promptText(sourceID, "hello")
	if resp["error"] != nil || text != "reply:hello" {
		t.Fatalf("source prompt = %q, err %v", text, resp["error"])
	}

	forkFrom := func(source string, wantNew bool) string {
		t.Helper()
		forkResp, _ := c.call("session/fork", map[string]any{"sessionId": source, "cwd": workDir})
		if forkResp["error"] != nil {
			t.Fatalf("session/fork(%s): %v", source, forkResp["error"])
		}
		forkedID := forkResp["result"].(map[string]any)["sessionId"].(string)
		if wantNew && (forkedID == "" || forkedID == source) {
			t.Fatalf("expected a new session id, got %q from %q", forkedID, source)
		}
		// available_commands_update is pushed after the RPC response.
		notif := c.readNextNotification()
		params, _ := notif["params"].(map[string]any)
		if params["sessionId"] != forkedID {
			t.Fatalf("available_commands_update sessionId = %v, want %q", params["sessionId"], forkedID)
		}
		if update, _ := params["update"].(map[string]any); update["sessionUpdate"] != "available_commands_update" {
			t.Fatalf("expected available_commands_update for the fork, got %v", update)
		}
		return forkedID
	}

	// 1. Fork while the source session is still open.
	openForkID := forkFrom(sourceID, true)
	openForkEntries := readEntries(t, sessionDBPath(t, d, openForkID))
	if len(openForkEntries) != 2 {
		t.Fatalf("open-session fork must inherit 2 entries, got %d", len(openForkEntries))
	}

	// 2. Fork the closed, on-disk session.
	if closeResp, _ := c.call("session/close", map[string]any{"sessionId": sourceID}); closeResp["error"] != nil {
		t.Fatalf("session/close: %v", closeResp["error"])
	}
	closedForkID := forkFrom(sourceID, true)
	if entries := readEntries(t, sessionDBPath(t, d, closedForkID)); len(entries) != 2 {
		t.Fatalf("closed-session fork must inherit 2 entries, got %d", len(entries))
	}

	// Reopening the fork replays the inherited history from disk.
	loadResp, loadNotifs := c.call("session/load", map[string]any{"sessionId": closedForkID, "cwd": workDir, "mcpServers": []any{}})
	if loadResp["error"] != nil {
		t.Fatalf("session/load(%s): %v", closedForkID, loadResp["error"])
	}
	var replayed []string
	for _, notif := range loadNotifs {
		params, _ := notif["params"].(map[string]any)
		update, _ := params["update"].(map[string]any)
		if update["sessionUpdate"] != "agent_message_chunk" && update["sessionUpdate"] != "user_message_chunk" {
			continue
		}
		bunch, _ := update["content"].(map[string]any)
		if body, ok := bunch["text"].(string); ok {
			replayed = append(replayed, body)
		}
	}
	if !slices.Contains(replayed, "hello") || !slices.Contains(replayed, "reply:hello") {
		t.Fatalf("forked session replay = %v, want the inherited history", replayed)
	}

	// 3. Writes to a fork never reach the source transcript.
	sourceBefore := readEntries(t, sessionDBPath(t, d, sourceID))
	if resp, text, _ := c.promptText(openForkID, "fork only"); resp["error"] != nil || text != "reply:fork only" {
		t.Fatalf("fork prompt = %q, err %v", text, resp["error"])
	}
	sourceAfter := readEntries(t, sessionDBPath(t, d, sourceID))
	if len(sourceAfter) != len(sourceBefore) {
		t.Fatalf("source transcript changed after a fork write: %d -> %d entries", len(sourceBefore), len(sourceAfter))
	}
	forkAfter := readEntries(t, sessionDBPath(t, d, openForkID))
	if len(forkAfter) != 4 {
		t.Fatalf("fork transcript = %d entries, want 4", len(forkAfter))
	}
	if len(sourceAfter) != 2 {
		t.Fatalf("source transcript = %d entries, want 2", len(sourceAfter))
	}

	// 4. Resuming the source still works and keeps only its own history.
	resumeResp, _ := c.call("session/resume", map[string]any{"sessionId": sourceID, "cwd": workDir, "mcpServers": []any{}})
	if resumeResp["error"] != nil {
		t.Fatalf("session/resume(%s): %v", sourceID, resumeResp["error"])
	}
	_ = c.readNextNotification() // available_commands_update
	if resp, text, _ := c.promptText(sourceID, "source again"); resp["error"] != nil || text != "reply:source again" {
		t.Fatalf("source prompt after fork = %q, err %v", text, resp["error"])
	}
	if entries := readEntries(t, sessionDBPath(t, d, sourceID)); len(entries) != 4 {
		t.Fatalf("source transcript = %d entries, want 4", len(entries))
	}
}

func sessionDBPath(t *testing.T, d *daemon.Daemon, sessionID string) string {
	t.Helper()
	run, ok, err := d.Store().GetSupervisedRun(context.Background(), sessionID)
	if err != nil || !ok || run.SessionDB == "" {
		t.Fatalf("GetSupervisedRun(%s): ok=%v err=%v db=%q", sessionID, ok, err, run.SessionDB)
	}
	return run.SessionDB
}

func readEntries(t *testing.T, path string) []transcript.Entry {
	t.Helper()
	snapshot, err := durablesession.ReadTranscriptSnapshot(context.Background(), path)
	if err != nil {
		t.Fatalf("ReadTranscriptSnapshot(%s): %v", path, err)
	}
	return snapshot.Entries
}
