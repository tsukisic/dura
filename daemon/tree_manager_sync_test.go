package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

type daemonTreeSyncMessage struct {
	Role    string `json:"role"`
	Content any    `json:"content"`
}

func daemonTreeSyncDecode(t *testing.T, w http.ResponseWriter, r *http.Request) (string, string, []daemonTreeSyncMessage) {
	t.Helper()
	var req struct {
		Model           string                  `json:"model"`
		ReasoningEffort string                  `json:"reasoning_effort"`
		Messages        []daemonTreeSyncMessage `json:"messages"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		t.Errorf("decode chat request: %v", err)
		w.WriteHeader(http.StatusBadRequest)
		return "", "", nil
	}
	return req.Model, req.ReasoningEffort, req.Messages
}

func daemonTreeSyncLast(messages []daemonTreeSyncMessage) (string, string) {
	if len(messages) == 0 {
		return "", ""
	}
	last := messages[len(messages)-1]
	text, _ := last.Content.(string)
	return last.Role, text
}

func daemonTreeSyncWriteText(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":%q},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n", text)
}

func daemonTreeSyncWriteToolCall(w http.ResponseWriter, id, name, arguments string) {
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = fmt.Fprintf(w,
		"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"tool_calls\":[{\"index\":0,\"id\":%q,\"type\":\"function\",\"function\":{\"name\":%q,\"arguments\":%q}}]},\"finish_reason\":\"tool_calls\"}]}\n\n"+
			"data: [DONE]\n\n",
		id, name, arguments)
}

func TestOpenSessionRestoredModelSyncsTreeManager(t *testing.T) {
	for _, key := range []string{"DURA_MODEL", "DURA_API", "DURA_BASE_URL", "DURA_API_KEY"} {
		t.Setenv(key, "")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	home, work := t.TempDir(), t.TempDir()
	type childRequest struct {
		Model  string
		Effort string
		Prompt string
	}
	childRequests := make(chan childRequest, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models":
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"data":[]}`)
		case "/v1/chat/completions":
			model, effort, messages := daemonTreeSyncDecode(t, w, r)
			role, text := daemonTreeSyncLast(messages)
			switch {
			case role == "tool":
				daemonTreeSyncWriteText(w, "root done")
			case text == "child probe" || text == "child probe again":
				childRequests <- childRequest{Model: model, Effort: effort, Prompt: text}
				daemonTreeSyncWriteText(w, "child ok")
			case text == "spawn child":
				daemonTreeSyncWriteToolCall(w, "spawn-1", "spawn_subagent", `{"id":"worker","prompt":"child probe","wait":true}`)
			case text == "spawn child again":
				daemonTreeSyncWriteToolCall(w, "spawn-2", "spawn_subagent", `{"id":"worker-2","prompt":"child probe again","wait":true}`)
			default:
				t.Errorf("unexpected model request role=%q text=%q", role, text)
				http.Error(w, "unexpected request", http.StatusBadRequest)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	modelsJSON := fmt.Sprintf(`{
  "defaultEndpoint": "local",
  "endpoints": {
    "local": {
      "api": "openai-completions",
      "baseUrl": %q
    }
  }
}`, server.URL+"/v1")
	if err := os.WriteFile(provider.ModelConfigPath(home), []byte(modelsJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	dbPath := filepath.Join(t.TempDir(), "restored.sqlite")
	entry := transcript.Entry{
		ID: "history", Type: transcript.EntryMessage, Time: time.Now().UTC(), Model: "local/saved",
		Message: &agent.Message{Role: "assistant", Content: []agent.Block{{Type: "text", Text: "earlier answer"}}},
	}
	if err := durablesession.SeedTranscript(ctx, dbPath, sdk.Config{Provider: stubProvider{}, Model: "local/saved"}, []transcript.Entry{entry}); err != nil {
		t.Fatalf("seed restored session: %v", err)
	}

	factory := NewStandardSessionFactory(StandardFactoryConfig{
		HomeDir:              home,
		DataDir:              t.TempDir(),
		DefaultSandboxMode:   "workspace-write",
		SandboxRunnerFactory: func(codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) { return noopRunner{}, nil },
	})
	eff := policy.EffectivePolicy{
		Version:       policy.PolicySnapshotVersion,
		SandboxMode:   policy.SandboxWorkspaceWrite,
		AgentsEnabled: true,
	}
	session, err := factory.OpenSession(ctx, SessionOpenParams{
		SessionID:          "restored-model",
		SessionDB:          dbPath,
		CWD:                work,
		Source:             "acp",
		ExecMode:           "workspace-write",
		Model:              "",
		Policy:             &eff,
		approvalMode:       "auto",
		ClientCapabilities: acp.ClientCapabilities{DuraLocal: true},
	})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	t.Cleanup(func() {
		if err := session.Close(); err != nil {
			t.Errorf("close session: %v", err)
		}
	})
	if got := session.Model(); got != "local/saved" {
		t.Fatalf("restored session model = %q, want local/saved", got)
	}
	if err := session.PromptMessageWithKey(ctx, "turn-1", agent.Message{
		Role: "user", Content: []agent.Block{{Type: "text", Text: "spawn child"}},
	}); err != nil {
		t.Fatalf("prompt restored session: %v", err)
	}
	expectChild := func(wantModel, wantEffort, wantPrompt string) {
		t.Helper()
		select {
		case got := <-childRequests:
			if got.Model != wantModel || got.Effort != wantEffort || got.Prompt != wantPrompt {
				t.Fatalf("child request = %+v, want model=%q effort=%q prompt=%q", got, wantModel, wantEffort, wantPrompt)
			}
		case <-ctx.Done():
			t.Fatalf("child subagent did not run for %q", wantPrompt)
		}
	}
	expectChild("saved", "", "child probe")

	if _, err := session.SetThinking(ctx, "high"); err != nil {
		t.Fatalf("SetThinking after restore: %v", err)
	}
	if err := session.PromptMessageWithKey(ctx, "turn-2", agent.Message{
		Role: "user", Content: []agent.Block{{Type: "text", Text: "spawn child again"}},
	}); err != nil {
		t.Fatalf("prompt restored session after thinking switch: %v", err)
	}
	expectChild("saved", "high", "child probe again")
}

// TestOpenSessionRestoresModelBeforeBackgroundSchedulerStartsWithLiveSubagent
// verifies that a persisted live background subagent reopened with Model ""
// sees the restored model at background-scheduler startup instead of resolving
// an empty child model and faulting.
func TestOpenSessionRestoresModelBeforeBackgroundSchedulerStartsWithLiveSubagent(t *testing.T) {
	for _, key := range []string{"DURA_MODEL", "DURA_API", "DURA_BASE_URL", "DURA_API_KEY"} {
		t.Setenv(key, "")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	home, work := t.TempDir(), t.TempDir()
	firstChildStarted := make(chan struct{})
	resumedChildModels := make(chan string, 1)
	var childRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models":
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"data":[]}`)
		case "/v1/chat/completions":
			model, _, messages := daemonTreeSyncDecode(t, w, r)
			role, text := daemonTreeSyncLast(messages)
			if role == "user" && text == "child probe" {
				if childRequests.Add(1) == 1 {
					close(firstChildStarted)
					<-r.Context().Done()
					return
				}
				resumedChildModels <- model
				daemonTreeSyncWriteText(w, "child ok")
				return
			}
			switch {
			case role == "tool":
				daemonTreeSyncWriteText(w, "root done")
			case role == "user" && text == "spawn bg child":
				daemonTreeSyncWriteToolCall(w, "spawn-bg", "spawn_subagent", `{"id":"bg","prompt":"child probe","wait":false}`)
			default:
				t.Errorf("unexpected model request role=%q text=%q", role, text)
				http.Error(w, "unexpected request", http.StatusBadRequest)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	modelsJSON := fmt.Sprintf(`{
  "defaultEndpoint": "local",
  "endpoints": {
    "local": {
      "api": "openai-completions",
      "baseUrl": %q
    }
  }
}`, server.URL+"/v1")
	if err := os.WriteFile(provider.ModelConfigPath(home), []byte(modelsJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	dbPath := filepath.Join(t.TempDir(), "restored-bg.sqlite")
	entry := transcript.Entry{
		ID: "history", Type: transcript.EntryMessage, Time: time.Now().UTC(), Model: "local/saved",
		Message: &agent.Message{Role: "assistant", Content: []agent.Block{{Type: "text", Text: "earlier answer"}}},
	}
	if err := durablesession.SeedTranscript(ctx, dbPath, sdk.Config{Provider: stubProvider{}, Model: "local/saved"}, []transcript.Entry{entry}); err != nil {
		t.Fatalf("seed restored session: %v", err)
	}

	factory := NewStandardSessionFactory(StandardFactoryConfig{
		HomeDir:              home,
		DataDir:              t.TempDir(),
		DefaultSandboxMode:   "workspace-write",
		EnableSubagents:      true,
		EnableSubagentsSet:   true,
		SandboxRunnerFactory: func(codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) { return noopRunner{}, nil },
	})
	eff := policy.EffectivePolicy{
		Version:       policy.PolicySnapshotVersion,
		SandboxMode:   policy.SandboxWorkspaceWrite,
		AgentsEnabled: true,
	}
	params := SessionOpenParams{
		SessionID:          "restored-bg",
		SessionDB:          dbPath,
		CWD:                work,
		Source:             "acp",
		ExecMode:           "workspace-write",
		Model:              "",
		Policy:             &eff,
		approvalMode:       "auto",
		ClientCapabilities: acp.ClientCapabilities{DuraLocal: true},
	}
	first, err := factory.OpenSession(ctx, params)
	if err != nil {
		t.Fatalf("first OpenSession: %v", err)
	}
	if err := first.PromptMessageWithKey(ctx, "spawn-bg", agent.Message{
		Role: "user", Content: []agent.Block{{Type: "text", Text: "spawn bg child"}},
	}); err != nil {
		t.Fatalf("spawn background child: %v", err)
	}
	select {
	case <-firstChildStarted:
	case <-ctx.Done():
		t.Fatal("background child never started in first session")
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close first session: %v", err)
	}
	hasLive, err := durable.HasLiveTasks(ctx, dbPath)
	if err != nil || !hasLive {
		t.Fatalf("expected persisted live background task, hasLive=%v err=%v", hasLive, err)
	}

	reopened, err := factory.OpenSession(ctx, params)
	if err != nil {
		t.Fatalf("reopened OpenSession: %v", err)
	}
	select {
	case got := <-resumedChildModels:
		if got != "saved" {
			t.Fatalf("resumed child model = %q, want saved", got)
		}
	case <-ctx.Done():
		t.Fatal("background scheduler did not resolve restored model for live subagent")
	}
	if err := reopened.WaitForBackgroundIdle(ctx); err != nil {
		t.Fatalf("WaitForBackgroundIdle: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("close reopened session: %v", err)
	}
}

func TestForkAndForkFromRestoreModelSyncsTreeManager(t *testing.T) {
	for _, mode := range []string{"fork", "fork-from"} {
		t.Run(mode, func(t *testing.T) {
			for _, key := range []string{"DURA_MODEL", "DURA_API", "DURA_BASE_URL", "DURA_API_KEY"} {
				t.Setenv(key, "")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			home, work := t.TempDir(), t.TempDir()
			type childRequest struct {
				Model  string
				Prompt string
			}
			childRequests := make(chan childRequest, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/models":
					w.Header().Set("Content-Type", "application/json")
					_, _ = fmt.Fprint(w, `{"data":[]}`)
				case "/v1/chat/completions":
					model, _, messages := daemonTreeSyncDecode(t, w, r)
					role, text := daemonTreeSyncLast(messages)
					switch {
					case role == "tool":
						daemonTreeSyncWriteText(w, "root done")
					case text == "child probe":
						childRequests <- childRequest{Model: model, Prompt: text}
						daemonTreeSyncWriteText(w, "child ok")
					case text == "spawn child":
						daemonTreeSyncWriteToolCall(w, "spawn-1", "spawn_subagent", `{"id":"worker","prompt":"child probe","wait":true}`)
					default:
						daemonTreeSyncWriteText(w, "root ok")
					}
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			modelsJSON := fmt.Sprintf(`{
  "defaultEndpoint": "local",
  "endpoints": {
    "local": {
      "api": "openai-completions",
      "baseUrl": %q
    }
  }
}`, server.URL+"/v1")
			if err := os.WriteFile(provider.ModelConfigPath(home), []byte(modelsJSON), 0o600); err != nil {
				t.Fatal(err)
			}
			factory := NewStandardSessionFactory(StandardFactoryConfig{
				HomeDir:              home,
				DataDir:              t.TempDir(),
				DefaultSandboxMode:   "workspace-write",
				SandboxRunnerFactory: func(codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) { return noopRunner{}, nil },
			})
			eff := policy.EffectivePolicy{
				Version:       policy.PolicySnapshotVersion,
				SandboxMode:   policy.SandboxWorkspaceWrite,
				AgentsEnabled: true,
			}
			session, err := factory.OpenSession(ctx, SessionOpenParams{
				SessionID:          "fork-model-" + mode,
				SessionDB:          filepath.Join(t.TempDir(), "fork-model.sqlite"),
				CWD:                work,
				Source:             "acp",
				ExecMode:           "workspace-write",
				Model:              "local/alpha",
				Policy:             &eff,
				approvalMode:       "auto",
				ClientCapabilities: acp.ClientCapabilities{DuraLocal: true},
			})
			if err != nil {
				t.Fatalf("OpenSession: %v", err)
			}
			t.Cleanup(func() {
				if err := session.Close(); err != nil {
					t.Errorf("close session: %v", err)
				}
			})
			if err := session.PromptMessageWithKey(ctx, "turn-1", agent.Message{
				Role: "user", Content: []agent.Block{{Type: "text", Text: "first"}},
			}); err != nil {
				t.Fatalf("prompt first: %v", err)
			}
			var target string
			for _, entry := range session.Entries() {
				if entry.Message != nil && entry.Message.Role == "user" {
					target = entry.ID
					break
				}
			}
			if target == "" {
				t.Fatalf("no user entry in transcript: %+v", session.Entries())
			}
			if _, err := session.SetModel(ctx, "local/beta"); err != nil {
				t.Fatalf("SetModel(beta): %v", err)
			}
			if got := session.Model(); got != "local/beta" {
				t.Fatalf("model before fork = %q, want local/beta", got)
			}
			managed := session.(*standardManagedSession)
			switch mode {
			case "fork":
				if err := managed.Fork(ctx, target); err != nil {
					t.Fatalf("Fork: %v", err)
				}
			case "fork-from":
				if err := managed.ForkFrom(ctx, session.Head(), target); err != nil {
					t.Fatalf("ForkFrom: %v", err)
				}
			}
			if got := session.Model(); got != "local/alpha" {
				t.Fatalf("restored session model = %q, want local/alpha", got)
			}
			if err := session.PromptMessageWithKey(ctx, "turn-2", agent.Message{
				Role: "user", Content: []agent.Block{{Type: "text", Text: "spawn child"}},
			}); err != nil {
				t.Fatalf("prompt spawn child: %v", err)
			}
			select {
			case got := <-childRequests:
				if got.Model != "alpha" || got.Prompt != "child probe" {
					t.Fatalf("child request = %+v, want model alpha prompt child probe", got)
				}
			case <-ctx.Done():
				t.Fatal("child subagent did not run with restored TreeManager model")
			}
		})
	}
}
