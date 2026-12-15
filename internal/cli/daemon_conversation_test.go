package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
	"github.com/tsukisic/dura/tui"
)

func daemonTestConfig(t *testing.T) daemon.Config {
	t.Helper()
	home, work := t.TempDir(), t.TempDir()
	data := shortCLITempDir(t)
	t.Setenv("HOME", home)
	t.Setenv("DURA_HOME", home)
	t.Setenv("DURA_DATA_DIR", data)
	t.Setenv("DURA_MEMORY_DIR", t.TempDir())
	t.Setenv("DURA_BASE_URL", "")
	return daemon.Config{DataDir: data, HomeDir: home, DefaultCWD: work, DisableMemoryLoops: true, TickInterval: 25 * time.Millisecond,
		TestHooks: daemon.TestHooks{Build: &daemon.BuildIdentity{Version: "test", BuildHash: "test-build"}}}
}

func startTestConversation(t *testing.T, ctx context.Context, prov agent.Provider) (*daemon.Daemon, daemon.Config) {
	t.Helper()
	cfg := daemonTestConfig(t)
	cfg.SessionFactory = daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{HomeDir: cfg.HomeDir, Model: "fixture",
		Provider: prov, DefaultSandboxMode: "danger-full-access"})
	d, err := daemon.Start(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	return d, cfg
}

func dialTestConversation(t *testing.T, ctx context.Context, d *daemon.Daemon, cwd string, ui *tui.UI) *daemonConversation {
	t.Helper()
	var dial net.Dialer
	conn, err := dial.DialContext(ctx, "unix", d.ACPSocketPath())
	if err != nil {
		t.Fatal(err)
	}
	client, err := newDaemonConversation(ctx, conn, cwd, "", ui, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func testDaemonUser(text string) agent.Message {
	return agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: text}}}
}

func daemonTestTool(id, name string, args any) (agent.Reply, error) {
	raw, err := json.Marshal(args)
	return agent.Reply{StopReason: "tool_use", Content: []agent.Block{{Type: "tool_call", ID: id, Name: name, Arguments: raw}}}, err
}

func daemonTestText(text string, emit func(agent.Block) error) (agent.Reply, error) {
	block := agent.Block{Type: "text", Text: text}
	if err := emit(block); err != nil {
		return agent.Reply{}, err
	}
	return agent.Reply{StopReason: "stop", Content: []agent.Block{block}}, nil
}

func daemonMessageText(msg agent.Message) string {
	var text strings.Builder
	for _, block := range msg.Content {
		if block.Type == "text" {
			text.WriteString(block.Text)
		}
	}
	return text.String()
}

func waitDaemonTest(t *testing.T, ctx context.Context, desc string, ready func() bool) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !ready() {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("%s: %v", desc, ctx.Err())
		}
	}
}

func TestDaemonConversationSurvivesDetach(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	prov := cliTestProvider(func(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
		last := req.Messages[len(req.Messages)-1]
		text := daemonMessageText(last)
		switch {
		case last.Role == "tool":
			if last.ToolCallID == "start" {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return agent.Reply{}, ctx.Err()
				}
			}
			return daemonTestText(text, emit)
		case text == "follow after detach":
			return daemonTestText("settled queued input", emit)
		case text == "start":
			return daemonTestTool("start", "bash", map[string]any{"background": true, "command": `printf started; until [ -f reload ]; do sleep 0.04; done; printf reloaded; exec sleep 30`})
		case strings.HasPrefix(text, "poll "), strings.HasPrefix(text, "kill "):
			action, id, _ := strings.Cut(text, " ")
			return daemonTestTool(action, "bash_io", map[string]any{"action": action, "proc_id": id})
		default:
			return agent.Reply{}, fmt.Errorf("unexpected input %q", text)
		}
	})
	d, cfg := startTestConversation(t, ctx, prov)
	first := dialTestConversation(t, ctx, d, cfg.DefaultCWD, nil)
	id, err := first.newSession(ctx, acp.NewSessionParams{CWD: cfg.DefaultCWD, Local: &acp.LocalSessionOptions{Approval: "auto"}})
	if err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() { finished <- first.PromptMessage(ctx, testDaemonUser("start")) }()
	select {
	case <-entered:
	case err := <-finished:
		t.Fatalf("turn ended before detach: %v; messages=%+v", err, first.Messages())
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	status, err := d.Status(ctx)
	if err != nil || status.ActiveCount != 2 || len(status.BackgroundProcesses) != 1 {
		t.Fatalf("running turn + process: %+v, %v", status, err)
	}
	proc := status.BackgroundProcesses[0].ID
	if err := first.FollowUp("follow after detach"); err != nil {
		t.Fatal(err)
	}
	first.Close()
	if err := <-finished; !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("detached waiter: %v", err)
	}
	waitDaemonTest(t, ctx, "detach first terminal", func() bool { _, n := d.Registry().OpenSessionCount(); return n == 0 })
	second := dialTestConversation(t, ctx, d, cfg.DefaultCWD, nil)
	if err := second.OpenSession(ctx, id); err != nil {
		t.Fatal(err)
	}
	if !second.Busy() || !strings.Contains(second.StatusBadge(), "Background 1") {
		t.Fatalf("reattached foreground=%v badge=%q background=%+v", second.Busy(), second.StatusBadge(), second.Background())
	}
	if err := os.WriteFile(filepath.Join(cfg.DefaultCWD, "reload"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	close(release)
	waitDaemonTest(t, ctx, "detached turn finishes", func() bool { return !second.Busy() })
	for _, action := range []string{"poll", "kill"} {
		if err := second.PromptMessage(ctx, testDaemonUser(action+" "+proc)); err != nil {
			t.Fatal(err)
		}
	}
	messages := second.Messages()
	if !slices.ContainsFunc(messages, func(m agent.Message) bool {
		return m.Role == "assistant" && daemonMessageText(m) == "settled queued input"
	}) {
		t.Fatal("detached follow-up did not settle")
	}
	if !slices.ContainsFunc(messages, func(m agent.Message) bool {
		if m.Role != "tool" || m.ToolCallID != "poll" {
			return false
		}
		var response struct {
			Output string `json:"output"`
		}
		return json.Unmarshal([]byte(daemonMessageText(m)), &response) == nil && response.Output == "reloaded"
	}) {
		t.Fatalf("reattached poll did not receive incremental output: %+v", messages)
	}
	if status, err := d.Status(ctx); err != nil || status.ActiveCount != 0 {
		t.Fatalf("cleanup: %+v, %v", status, err)
	}
}

func TestDaemonConversationControls(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	start, release := make(chan struct{}), make(chan struct{})
	var steeredImage, summaryInstructions atomic.Bool
	var requestCount atomic.Int32
	prov := cliTestProvider(func(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
		if strings.Contains(req.System, "KEEP_FOCUS") || slices.ContainsFunc(req.Messages, func(m agent.Message) bool { return strings.Contains(daemonMessageText(m), "KEEP_FOCUS") }) {
			summaryInstructions.Store(true)
			return daemonTestText("compacted content", emit)
		}
		var user agent.Message
		for _, m := range req.Messages {
			if m.Role == "user" {
				user = m
			}
		}
		count := requestCount.Add(1)
		text := daemonMessageText(user)
		if count == 1 {
			close(start)
			select {
			case <-release:
			case <-ctx.Done():
				return agent.Reply{}, ctx.Err()
			}
			return daemonTestTool("working", "bash", map[string]any{"command": "printf held"})
		}
		if text == "change" && req.Messages[len(req.Messages)-1].Role == "user" {
			return daemonTestTool("edit-diff", "edit", map[string]any{"path": "wave.txt", "content": "new preview"})
		}
		if text == "steer" {
			steeredImage.Store(slices.ContainsFunc(user.Content, func(b agent.Block) bool { return b.Type == "image" && b.Data == "aGVsbG8=" }))
		}
		return daemonTestText("answer "+text, emit)
	})
	d, cfg := startTestConversation(t, ctx, prov)
	c := dialTestConversation(t, ctx, d, cfg.DefaultCWD, nil)
	id, err := c.newSession(ctx, acp.NewSessionParams{CWD: cfg.DefaultCWD, Local: &acp.LocalSessionOptions{Approval: "auto"}})
	if err != nil {
		t.Fatal(err)
	}
	events := make(chan agent.Event, 128)
	off := c.Subscribe(func(ev agent.Event) { events <- ev })
	defer off()
	result := make(chan error, 1)
	go func() { result <- c.PromptMessage(ctx, testDaemonUser("first")) }()
	select {
	case <-start:
	case err := <-result:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	m := testDaemonUser("steer")
	m.Content = append(m.Content, agent.Block{Type: "image", MIMEType: "image/png", Data: "aGVsbG8="})
	if err := c.SteerMessage(m); err != nil {
		t.Fatal(err)
	}
	if err := c.FollowUp("after"); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	messages := c.Messages()
	var text []string
	for _, m := range messages {
		if m.Role == "assistant" && daemonMessageText(m) != "" {
			text = append(text, daemonMessageText(m))
		}
	}
	if !slices.Equal(text, []string{"answer steer", "answer after"}) || !steeredImage.Load() {
		t.Fatalf("delivery failed: answers %v, delivered image %v", text, steeredImage.Load())
	}
	var seenDelta bool
	for !seenDelta {
		select {
		case ev := <-events:
			seenDelta = ev.Type == agent.EventMessageDelta
		case <-ctx.Done():
			t.Fatal("no streaming delta")
		}
	}
	entries := c.Entries()
	target := slices.IndexFunc(entries, func(e transcript.Entry) bool { return e.Message != nil && daemonMessageText(*e.Message) == "after" })
	if target < 0 {
		t.Fatal("missing user entry ID")
	}
	fork, err := c.ForkAt(ctx, entries[target].ID)
	if err != nil || fork == id {
		t.Fatalf("fork: %q, %v", fork, err)
	}
	if got := c.Messages(); slices.ContainsFunc(got, func(m agent.Message) bool { return daemonMessageText(m) == "after" }) {
		t.Fatalf("fork included selected message: %+v", got)
	}
	list, err := c.SavedSessions(ctx, false)
	if err != nil || len(list) != 2 {
		t.Fatalf("saved sessions: %+v, %v", list, err)
	}
	oldStatus, err := c.SessionStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.OpenSession(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := c.ResumeSelection(ctx, oldStatus.SelectionID); !errors.Is(err, sdk.ErrSelectionChanged) {
		t.Fatalf("stale selection: %v", err)
	}
	if err := c.CompactWithInstructions(ctx, 1, "KEEP_FOCUS"); err != nil || !summaryInstructions.Load() {
		t.Fatalf("custom compaction: %v, focus=%v", err, summaryInstructions.Load())
	}
	if text, err := c.Run(ctx, "rewind", "list"); err != nil || text == "" {
		t.Fatalf("rewind: %q, %v", text, err)
	}
	if err := c.PromptMessage(ctx, testDaemonUser("change")); err != nil {
		t.Fatal(err)
	}
	if diff, err := c.Run(ctx, "diff", "wave.txt"); err != nil || !strings.Contains(diff, "+ 1 new preview") {
		t.Fatalf("edit preview: %q, %v", diff, err)
	}

	if err := c.setConfig(ctx, "approval", "ask"); err != nil {
		t.Fatal(err)
	}
	if c.configOption("approval").CurrentValue != "ask" {
		t.Fatal("approval config not projected")
	}
}

func TestDaemonConversationPermissionAndElicitation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	prov := cliTestProvider(func(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
		last := req.Messages[len(req.Messages)-1]
		switch last.ToolCallID {
		case "permission":
			if last.IsError || daemonMessageText(last) != "approved" {
				return agent.Reply{}, fmt.Errorf("permission result: %+v", last)
			}
			return daemonTestTool("question", "ask_user", map[string]any{
				"message": "Choose the branch label", "requestedSchema": map[string]any{
					"type": "object", "required": []string{"label"},
					"properties": map[string]any{"label": map[string]any{"type": "string", "enum": []string{"one", "two"}}},
				},
			})
		case "question":
			return daemonTestText(daemonMessageText(last), emit)
		default:
			return daemonTestTool("permission", "bash", map[string]any{"command": "printf approved"})
		}
	})
	d, cfg := startTestConversation(t, ctx, prov)
	ui := tui.NewUI()
	defer ui.Close()
	dialogs := ui.Requests()
	c := dialTestConversation(t, ctx, d, cfg.DefaultCWD, ui)
	if _, err := c.newSession(ctx, acp.NewSessionParams{CWD: cfg.DefaultCWD, Local: &acp.LocalSessionOptions{Approval: "ask"}}); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { result <- c.PromptMessage(ctx, testDaemonUser("approve and ask")) }()
	for _, choice := range []string{"Allow once", "two"} {
		select {
		case dlg := <-dialogs:
			if !slices.Contains(dlg.Request.Options, choice) || !dlg.Respond(tui.UIResponse{Value: &choice}) {
				t.Fatalf("dialog did not accept %q: %+v", choice, dlg.Request)
			}
		case err := <-result:
			t.Fatalf("turn ended without %q dialog: %v; messages=%+v", choice, err, c.Messages())
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	messages := c.Messages()
	if last := daemonMessageText(messages[len(messages)-1]); !strings.Contains(last, `"label":"two"`) || !strings.Contains(last, `"action":"accept"`) {
		t.Fatalf("elicited answer not returned: %s", last)
	}
}

func TestEnsureDaemonBuildHandshake(t *testing.T) {
	for _, tc := range []struct {
		name, existing                  string
		active, wantLaunch, wantWarning bool
	}{
		{name: "cold start", wantLaunch: true},
		{name: "matching", existing: "current"},
		{name: "idle mismatch", existing: "old", wantLaunch: true},
		{name: "active mismatch", existing: "old", active: true, wantWarning: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			cfg := daemonTestConfig(t)
			current := daemon.BuildIdentity{Version: "test", BuildHash: "current"}
			start := func(cfg daemon.Config) (*daemon.Daemon, <-chan error, error) {
				d, err := daemon.Start(ctx, cfg)
				if err != nil {
					return nil, nil, err
				}
				exited := make(chan error, 1)
				go func() { exited <- d.Run(ctx) }()
				t.Cleanup(func() {
					if err := d.Close(); err != nil {
						t.Error(err)
					}
				})
				return d, exited, nil
			}
			held := make(chan struct{})
			var initial *daemon.Daemon
			if tc.existing != "" {
				old := daemon.BuildIdentity{Version: "test", BuildHash: tc.existing}
				cfg.TestHooks.Build = &old
				cfg.SessionFactory = daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{HomeDir: cfg.HomeDir, Provider: cliTestProvider(
					func(ctx context.Context, _ agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
						close(held)
						<-ctx.Done()
						return agent.Reply{}, ctx.Err()
					}), DefaultSandboxMode: "danger-full-access"})
				var err error
				initial, _, err = start(cfg)
				if err != nil {
					t.Fatal(err)
				}
			}
			if tc.active {
				c := dialTestConversation(t, ctx, initial, cfg.DefaultCWD, nil)
				if _, err := c.newSession(ctx, acp.NewSessionParams{CWD: cfg.DefaultCWD}); err != nil {
					t.Fatal(err)
				}
				go func() {
					if err := c.PromptMessage(ctx, testDaemonUser("hold")); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, io.ErrClosedPipe) {
						t.Error(err)
					}
				}()
				select {
				case <-held:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			cfg.TestHooks.Build = &current
			var launches int
			conn, warning, err := ensureDaemon(ctx, cfg.DataDir, current, func(_ context.Context, dir string) (<-chan error, error) {
				if dir != cfg.DataDir {
					t.Fatalf("unexpected launch directory %q", dir)
				}
				launches++
				_, exited, err := start(cfg)
				return exited, err
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := conn.Close(); err != nil {
				t.Fatal(err)
			}
			if (launches > 0) != tc.wantLaunch || (warning != "") != tc.wantWarning {
				t.Fatalf("launches=%d; warning=%q", launches, warning)
			}
			status, err := daemon.FetchStatus(ctx, cfg.DataDir)
			wantBuild := current.BuildHash
			if tc.active {
				wantBuild = tc.existing
			}
			if err != nil || status.BuildHash != wantBuild || (status.ActiveCount > 0) != tc.active {
				t.Fatalf("handshake returned %+v, %v", status, err)
			}
		})
	}
}

func TestUseDaemonRouting(t *testing.T) {
	home := t.TempDir()
	cwd := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("DURA_HOME", home)
	t.Setenv("DURA_BASE_URL", "")
	t.Setenv("DURA_API_KEY", "")

	opts, err := parseOptions(nil, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if !opts.useDaemon(home, cwd) {
		t.Fatal("default TUI options should route to durad")
	}

	standalone, err := parseOptions([]string{"--standalone"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if standalone.useDaemon(home, cwd) {
		t.Fatal("--standalone must bypass durad")
	}

	localSession, err := parseOptions([]string{"--session", filepath.Join(cwd, "custom.sqlite")}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if localSession.useDaemon(home, cwd) {
		t.Fatal("explicit external --session file must stay standalone")
	}

	savedSession, err := parseOptions([]string{"--session", filepath.Join(home, "sessions", "abc.sqlite")}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if !savedSession.useDaemon(home, cwd) {
		t.Fatal("saved session under home/sessions should route to durad")
	}

	t.Setenv("DURA_BASE_URL", "http://127.0.0.1:9999/v1")
	envOverride, err := parseOptions(nil, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if envOverride.useDaemon(home, cwd) {
		t.Fatal("DURA_BASE_URL override must fall back to standalone")
	}
}

func TestInteractiveEntrySelectsDaemon(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg := daemonTestConfig(t)
	t.Chdir(cfg.DefaultCWD)
	build, err := daemon.CurrentBuild(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cfg.TestHooks.Build = &build
	cfg.DefaultSandboxMode = "danger-full-access"
	// An empty installation can reach the terminal and choose a model later.
	for _, name := range []string{"DURA_OFFLINE", "DURA_MODEL", "DURA_MCP_URL", "DURA_MCP_CONFIG", "DURA_HOOKS_CONFIG", "DURA_TRACE_FILE", "OPENAI_API_KEY", "DEEPSEEK_API_KEY"} {
		t.Setenv(name, "")
	}
	d, err := daemon.Start(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	in, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := in.Close(); err != nil {
			t.Error(err)
		}
	})
	invoked := false
	err = run(ctx, []string{"--mode", "tui"}, in, in, io.Discard, func(ctx context.Context, session sdk.Conversation, _ io.Reader, _ io.Writer, _ []agent.Message, _ tui.Options, commands ...sdk.Commands) error {
		invoked = true
		c, ok := session.(*daemonConversation)
		if !ok || commands[0] != c {
			return fmt.Errorf("unexpected conversation %T", session)
		}
		status, err := c.SessionStatus(ctx)
		if err != nil || status.Engine != "durable" || c.Path() == "" {
			return fmt.Errorf("default TUI session: %+v, %w", status, err)
		}
		return nil
	})
	if err != nil || !invoked {
		t.Fatalf("default TUI: invoked=%v, %v", invoked, err)
	}
}

func TestDaemonConversationModelAndModeControls(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cfg := daemonTestConfig(t)
	cfg.DefaultSandboxMode = "danger-full-access"
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	t.Cleanup(gateway.Close)
	raw := fmt.Sprintf(`{"providers":{"fixture":{"api":"openai-completions","apiKey":"fixture","baseUrl":%q,"models":[{"id":"one"},{"id":"two","thinkingLevels":["off","low","high"]}]}}}`, gateway.URL+"/v1")
	if err := os.WriteFile(filepath.Join(cfg.HomeDir, "models.json"), []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	d, err := daemon.Start(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	c := dialTestConversation(t, ctx, d, cfg.DefaultCWD, nil)
	if _, err := c.newSession(ctx, acp.NewSessionParams{CWD: cfg.DefaultCWD}); err != nil {
		t.Fatal(err)
	}
	if len(c.AvailableModels()) != 2 {
		t.Fatalf("models: %+v", c.AvailableModels())
	}
	if model, err := c.SetRPCModel("fixture", "two"); err != nil || model.ID != "two" {
		t.Fatalf("model: %+v, %v", model, err)
	}
	if err := c.SetEffort("high"); err != nil || c.CurrentModel().Thinking != "high" {
		t.Fatalf("thinking: %v / %+v", err, c.CurrentModel())
	}
	if _, err := c.Run(ctx, "mode", "approval=ask"); err != nil || c.configOption("approval").CurrentValue != "ask" {
		t.Fatalf("mode command: %v, %s", err, c.configOption("approval").CurrentValue)
	}
	if err := c.setConfig(ctx, "mode", "read-only"); err != nil || c.configOption("mode").CurrentValue != "read-only" {
		t.Fatalf("sandbox switch: %v, %s", err, c.configOption("mode").CurrentValue)
	}
}
