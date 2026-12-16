//go:build darwin || linux

package daemon_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/internal/procmanager"
)

func TestACPBackgroundProcesses(t *testing.T) {
	d, work, calls := backgroundTestDaemon(t)
	var client *slashACPClient
	dial := func() *slashACPClient {
		c := dialSlashACPClient(t, d.ACPSocketPath())
		t.Cleanup(c.close)
		if err := c.conn.SetDeadline(time.Now().Add(60 * time.Second)); err != nil {
			t.Fatal(err)
		}
		mustCall(t, c, "initialize", map[string]any{"protocolVersion": 2})
		return c
	}
	client = dial()
	args := map[string]any{"cwd": work, "mcpServers": []any{}}
	sid := mustCall(t, client, "session/new", args)["result"].(map[string]any)["sessionId"].(string)
	args["sessionId"] = sid

	start := backgroundToolResult(t, backgroundPrompt(t, client, sid, "start"))
	if start.Status != "running" || start.Output != "started" {
		t.Fatalf("start: %+v", start)
	}
	status, err := daemon.FetchStatus(t.Context(), d.DataDir())
	if err != nil || status.ActiveProcesses != 1 || len(status.BackgroundProcesses) != 1 || status.BackgroundProcesses[0].ID != start.ID {
		t.Fatalf("status: %+v, %v", status, err)
	}
	client.close()
	waitForCondition(t, 3*time.Second, "last connection detached", func() bool {
		_, conns := d.Registry().OpenSessionCount()
		return conns == 0
	})
	client = dial()
	mustCall(t, client, "session/resume", args)
	if got := backgroundFromFrame(client.readNextNotification()); len(got) != 1 || got[0]["procId"] != start.ID {
		t.Fatalf("reattached process: %v", got)
	}

	edited := backgroundPrompt(t, client, sid, "reload")
	if raw, err := os.ReadFile(filepath.Join(work, "reload")); err != nil || string(raw) != "reload" {
		t.Fatalf("root edit alongside writer: %q, %v, frames=%v", raw, err, edited)
	}
	blocked := backgroundPrompt(t, client, sid, "spawn writer")
	if !strings.Contains(backgroundText(blocked), "write directory lease conflict") &&
		!strings.Contains(backgroundText(blocked), "background write lease conflict") {
		t.Fatalf("overlapping writable child was not rejected: %s", backgroundText(blocked))
	}
	polled := backgroundToolResult(t, backgroundPrompt(t, client, sid, "poll "+start.ID))
	if polled.Output != "reloaded" || polled.Status != "running" {
		t.Fatalf("incremental output: %+v", polled)
	}
	child := backgroundPrompt(t, client, sid, "spawn reader")
	var together bool
	for _, frame := range child {
		items := backgroundFromFrame(frame)
		if len(items) == 2 && items[0]["type"] == "subagent" && items[1]["type"] == "process" {
			together = true
		}
	}
	for !together {
		items := backgroundFromFrame(client.readNextNotification())
		together = len(items) == 2 && items[0]["type"] == "subagent" && items[1]["type"] == "process"
	}
	killed := backgroundToolResult(t, backgroundPrompt(t, client, sid, "kill "+start.ID))
	if killed.Status != "exited" {
		t.Fatalf("killed: %+v", killed)
	}
	backgroundPrompt(t, client, sid, "cancel reader")
	if text := backgroundText(backgroundPrompt(t, client, sid, "spawn writer")); strings.Contains(text, "write lease conflict") {
		t.Fatalf("writable child lease stayed blocked: %s", text)
	}
	backgroundPrompt(t, client, sid, "spawn child process")
	status, err = d.Status(t.Context())
	if err != nil || status.ActiveProcesses != 1 || status.BackgroundProcesses[0].Owner != "child-process" {
		t.Fatalf("read-only child process: %+v, %v", status, err)
	}
	backgroundPrompt(t, client, sid, "cancel child process")
	assertNoLiveBackground(t, d)

	pending := backgroundToolResult(t, backgroundPrompt(t, client, sid, "idle exit"))
	count := calls.Load()
	if err := os.WriteFile(filepath.Join(work, "finish"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for {
		frame := client.readNextNotification()
		items := backgroundFromFrame(frame)
		found := false
		for _, item := range items {
			if item["procId"] == pending.ID && item["status"] == "exited" {
				found = true
			}
		}
		if found {
			states := sessionUpdateFrames([]map[string]any{frame}, "state_update")
			if states[0]["state"] != "idle" || calls.Load() != count {
				t.Fatalf("idle exit drove another generation: %v, calls=%d expected %d", frame, calls.Load(), count)
			}
			break
		}
	}
	if text := backgroundText(backgroundPrompt(t, client, sid, "notification "+pending.ID)); !strings.Contains(text, "notice received") {
		t.Fatalf("explicit next prompt missed pending exit: %s", text)
	}

	backgroundPrompt(t, client, sid, "long")
	mustCall(t, client, "session/set_config_option", map[string]any{
		"sessionId": sid, "configId": "mode", "type": "select", "value": "read-only",
	})
	assertNoLiveBackground(t, d)
	backgroundPrompt(t, client, sid, "long")
	mustCall(t, client, "session/close", map[string]any{"sessionId": sid})
	assertNoLiveBackground(t, d)
}

func backgroundTestDaemon(t *testing.T) (*daemon.Daemon, string, *atomic.Int64) {
	t.Helper()
	root := shortTempDir(t)
	data, work := filepath.Join(root, "data"), filepath.Join(root, "work")
	if err := os.Mkdir(work, 0o700); err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("DURA_DATA_DIR", data)
	t.Setenv("DURA_MEMORY_DIR", t.TempDir())
	norm, err := codingtools.NormalizeSandboxPolicy(codingtools.WorkspaceWriteSandboxPolicy(work, false, nil))
	if err != nil {
		t.Fatal(err)
	}
	runner, err := codingtools.NewOSSandboxRunner(norm)
	if err != nil {
		t.Skipf("OS sandbox unavailable: %v", err)
	}
	probe, err := runner.Run(t.Context(), work, "true", time.Second, nil)
	if closeErr := runner.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err != nil || probe.ExitCode != 0 || probe.Interrupted != nil {
		t.Skipf("OS sandbox unavailable in test environment: %+v, %v", probe, err)
	}
	var calls atomic.Int64
	prov := &cwScriptedProvider{
		cw: 100000,
		fn: func(ctx context.Context, req agent.Request) (agent.Reply, error) {
			id := fmt.Sprintf("call-%d", calls.Add(1))
			text := lastPromptText(req)
			if lastRole(req) == "tool" {
				return textReply(text), nil
			}
			switch {
			case text == "start":
				cmd := `printf started; until [ -f reload ]; do sleep 0.03; done; printf reloaded; exec sleep 30`
				return toolCallReply(id, "bash", map[string]any{"command": cmd, "background": true}), nil
			case text == "idle exit":
				cmd := `until [ -f finish ]; do sleep 0.03; done; printf finished`
				return toolCallReply(id, "bash", map[string]any{"command": cmd, "background": true}), nil
			case text == "long" || text == "child start process":
				return toolCallReply(id, "bash", map[string]any{"command": "exec sleep 30", "background": true}), nil
			case text == "reload":
				return toolCallReply(id, "edit", map[string]any{"path": "reload", "content": "reload"}), nil
			case text == "spawn writer":
				return toolCallReply(id, "spawn_subagent", map[string]any{"id": "writer", "prompt": "stop", "sandbox": "workspace-write", "wait": true}), nil
			case text == "spawn reader":
				return toolCallReply(id, "spawn_subagent", map[string]any{"id": "reader", "prompt": "reader active"}), nil
			case text == "reader active":
				<-ctx.Done()
				return agent.Reply{}, ctx.Err()
			case text == "spawn child process":
				return toolCallReply(id, "spawn_subagent", map[string]any{"id": "child-process", "prompt": "child start process", "wait": true}), nil
			case text == "cancel child process":
				return toolCallReply(id, "cancel_subagent", map[string]any{"id": "child-process"}), nil
			case text == "cancel reader":
				return toolCallReply(id, "cancel_subagent", map[string]any{"id": "reader"}), nil
			case strings.HasPrefix(text, "notification "):
				if strings.Contains(req.System, strings.TrimPrefix(text, "notification ")) {
					return textReply("notice received"), nil
				}
				return textReply("no notice"), nil
			case strings.HasPrefix(text, "poll ") || strings.HasPrefix(text, "kill "):
				action, procID, _ := strings.Cut(text, " ")
				return toolCallReply(id, "bash_io", map[string]any{"action": action, "proc_id": procID}), nil
			default:
				return textReply("done"), nil
			}
		},
	}
	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		HomeDir: home, Provider: prov, Model: "test-model", DefaultSandboxMode: "workspace-write",
		EnableSubagents: true, EnableSubagentsSet: true,
	})
	d, err := daemon.Start(t.Context(), daemon.Config{
		DataDir: data, HomeDir: home, DefaultCWD: work,
		SessionFactory: factory, DisableMemoryLoops: true, TickInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	return d, work, &calls
}

func backgroundPrompt(t *testing.T, c *slashACPClient, sid, text string) []map[string]any {
	t.Helper()
	mustCall(t, c, "session/prompt", map[string]any{
		"sessionId": sid, "prompt": []any{map[string]any{"type": "text", "text": text}},
	})
	var frames []map[string]any
	running := false
	for {
		frame := c.readNextNotification()
		frames = append(frames, frame)
		for _, state := range sessionUpdateFrames([]map[string]any{frame}, "state_update") {
			running = running || state["state"] == "running"
			if running && state["state"] == "idle" {
				if state["error"] != nil {
					t.Fatalf("prompt %q: %v", text, state)
				}
				return frames
			}
		}
	}
}

func backgroundFromFrame(frame map[string]any) []map[string]any {
	var result []map[string]any
	for _, update := range sessionUpdateFrames([]map[string]any{frame}, "state_update") {
		items, _ := update["background"].([]any)
		for _, item := range items {
			result = append(result, item.(map[string]any))
		}
	}
	return result
}

func backgroundText(frames []map[string]any) string {
	var text strings.Builder
	for _, update := range sessionUpdateFrames(frames, "agent_message_chunk") {
		if content, ok := update["content"].(map[string]any); ok {
			if chunk, ok := content["text"].(string); ok {
				text.WriteString(chunk)
			}
		}
	}
	return text.String()
}

func backgroundToolResult(t *testing.T, frames []map[string]any) procmanager.Result {
	t.Helper()
	text := backgroundText(frames)
	var res procmanager.Result
	if err := json.Unmarshal([]byte(text), &res); err != nil {
		t.Fatalf("tool response = %q: %v", text, err)
	}
	return res
}

func assertNoLiveBackground(t *testing.T, d *daemon.Daemon) {
	t.Helper()
	status, err := d.Status(t.Context())
	if err != nil || status.ActiveProcesses != 0 {
		t.Fatalf("expected all process groups settled: %+v, %v", status, err)
	}
}
