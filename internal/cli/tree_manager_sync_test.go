package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

type treeSyncMessage struct {
	Role    string `json:"role"`
	Content any    `json:"content"`
}

type treeSyncChildRequest struct {
	Model  string
	Effort string
	Prompt string
}

func treeSyncDecodeChat(t *testing.T, w http.ResponseWriter, r *http.Request) (string, string, []treeSyncMessage) {
	t.Helper()
	var req struct {
		Model           string            `json:"model"`
		ReasoningEffort string            `json:"reasoning_effort"`
		Messages        []treeSyncMessage `json:"messages"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		t.Errorf("decode chat request: %v", err)
		w.WriteHeader(http.StatusBadRequest)
		return "", "", nil
	}
	return req.Model, req.ReasoningEffort, req.Messages
}

func treeSyncLastUser(messages []treeSyncMessage) string {
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Role == "user" {
			if text, ok := messages[i].Content.(string); ok {
				return text
			}
			return fmt.Sprint(messages[i].Content)
		}
	}
	return ""
}

func treeSyncLastRole(messages []treeSyncMessage) string {
	if len(messages) == 0 {
		return ""
	}
	return messages[len(messages)-1].Role
}

func treeSyncWriteText(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":%q},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n", text)
}

func treeSyncWriteToolCall(w http.ResponseWriter, id, name, arguments string) {
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = fmt.Fprintf(w,
		"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"tool_calls\":[{\"index\":0,\"id\":%q,\"type\":\"function\",\"function\":{\"name\":%q,\"arguments\":%q}}]},\"finish_reason\":\"tool_calls\"}]}\n\n"+
			"data: [DONE]\n\n",
		id, name, arguments)
}

func treeSyncWriteJSON(w http.ResponseWriter, body string) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = fmt.Fprint(w, body)
}

func TestStandaloneDeferredModelSyncsSubagentModel(t *testing.T) {
	home := connectTestHome(t)
	childModels := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/down/models":
			http.Error(w, "down", http.StatusBadGateway)
		case "/alive/models":
			treeSyncWriteJSON(w, `{"data":[{"id":"demo"}]}`)
		case "/alive/chat/completions":
			model, _, messages := treeSyncDecodeChat(t, w, r)
			if treeSyncLastRole(messages) == "tool" {
				treeSyncWriteText(w, "root done")
				return
			}
			if treeSyncLastUser(messages) == "child probe" {
				childModels <- model
				treeSyncWriteText(w, "child ok")
				return
			}
			treeSyncWriteToolCall(w, "spawn-1", "spawn_subagent", `{"prompt":"child probe","wait":true}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{
		"defaultEndpoint": "down",
		"endpoints": map[string]provider.EndpointProfile{
			"down":  {BaseURL: server.URL + "/down", API: provider.OpenAIChatCompletions},
			"alive": {BaseURL: server.URL + "/alive", API: provider.OpenAIChatCompletions},
		},
	})

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	front, _ := startTestFrontend(t, ctx, "--subagents", "--sandbox", "danger-full-access", "--approval", "auto")
	if got := front.commands.session.Model(); got != "" {
		t.Fatalf("initial model = %q, want deferred empty model", got)
	}
	front.selectModel(t, "alive", "demo")
	if err := front.prompt(ctx, "spawn child"); err != nil {
		t.Fatalf("prompt after deferred model selection: %v", err)
	}
	select {
	case got := <-childModels:
		if got != "demo" {
			t.Fatalf("child model = %q, want demo", got)
		}
	case <-ctx.Done():
		t.Fatal("child subagent did not run after deferred model selection")
	}
}

func TestStandaloneModelThinkingAndSessionSwitchSyncSubagentConfig(t *testing.T) {
	home := connectTestHome(t)
	childRequests := make(chan treeSyncChildRequest, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		model, effort, messages := treeSyncDecodeChat(t, w, r)
		if treeSyncLastRole(messages) == "tool" {
			treeSyncWriteText(w, "root done")
			return
		}
		prompt := treeSyncLastUser(messages)
		if childPrompt, isChild := strings.CutPrefix(prompt, "child:"); isChild {
			childRequests <- treeSyncChildRequest{Model: model, Effort: effort, Prompt: childPrompt}
			treeSyncWriteText(w, "child ok")
			return
		}
		args, err := json.Marshal(map[string]any{
			"prompt": "child:" + prompt,
			"wait":   true,
		})
		if err != nil {
			t.Errorf("encode spawn args: %v", err)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		treeSyncWriteToolCall(w, "spawn-"+prompt, "spawn_subagent", string(args))
	}))
	defer server.Close()
	writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{
		"providers": map[string]any{
			"fixture": map[string]any{
				"api":     provider.OpenAIChatCompletions,
				"baseUrl": server.URL + "/v1",
				"apiKey":  "test-key",
				"models": []map[string]any{
					{"id": "alpha", "reasoning": true},
					{"id": "beta", "reasoning": true},
					{"id": "gamma", "reasoning": true},
				},
			},
		},
	})

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	front, _ := startTestFrontend(t, ctx, "--offline", "--subagents", "--sandbox", "danger-full-access",
		"--approval", "auto", "--model", "fixture/alpha")
	spawn := func(prompt, wantModel, wantEffort string) {
		t.Helper()
		if err := front.prompt(ctx, prompt); err != nil {
			t.Fatalf("prompt %q: %v", prompt, err)
		}
		select {
		case got := <-childRequests:
			if got.Model != wantModel || got.Effort != wantEffort || got.Prompt != prompt {
				t.Fatalf("child request = %+v, want model=%s effort=%q prompt=%q", got, wantModel, wantEffort, prompt)
			}
		case <-ctx.Done():
			t.Fatalf("child subagent did not run for prompt %q", prompt)
		}
	}

	front.selectModel(t, "fixture", "beta")
	spawn("model-switch", "beta", "")
	if err := front.commands.SetThinkingLevel("high"); err != nil {
		t.Fatalf("SetThinkingLevel: %v", err)
	}
	spawn("thinking-switch", "beta", "high")

	pathA := front.commands.session.Path()
	if pathA == "" {
		t.Fatal("expected a saved session path for same-directory switching")
	}
	pathB := filepath.Join(t.TempDir(), "second.sqlite")
	front.command(t, "new", pathB)
	front.selectModel(t, "fixture", "gamma")
	if got := front.commands.session.Model(); got != "fixture/gamma" {
		t.Fatalf("second session model = %q, want fixture/gamma", got)
	}
	if err := front.commands.OpenSession(ctx, pathA); err != nil {
		t.Fatalf("switch back to first session: %v", err)
	}
	if got := front.commands.session.Model(); got != "fixture/beta:high" {
		t.Fatalf("restored first session model = %q, want fixture/beta:high", got)
	}
	spawn("session-switch", "beta", "high")
}

func TestStandaloneModelControlConcurrentWithSessionSwitch(t *testing.T) {
	home := connectTestHome(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		treeSyncDecodeChat(t, w, r)
		treeSyncWriteText(w, "ok")
	}))
	defer server.Close()
	writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{
		"providers": map[string]any{
			"fixture": map[string]any{
				"api":     provider.OpenAIChatCompletions,
				"baseUrl": server.URL + "/v1",
				"apiKey":  "test-key",
				"models": []map[string]any{
					{"id": "alpha", "reasoning": true},
					{"id": "beta", "reasoning": true},
					{"id": "gamma", "reasoning": true},
				},
			},
		},
	})

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	front, _ := startTestFrontend(t, ctx, "--offline", "--subagents", "--sandbox", "danger-full-access",
		"--approval", "auto", "--model", "fixture/alpha")
	pathA := front.commands.session.Path()
	pathB := filepath.Join(t.TempDir(), "second.sqlite")
	front.command(t, "new", pathB)
	front.selectModel(t, "fixture", "gamma")
	if err := front.commands.OpenSession(ctx, pathA); err != nil {
		t.Fatalf("initial switch to session A: %v", err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 3)
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			model := "alpha"
			if i%2 == 1 {
				model = "beta"
			}
			if _, err := front.commands.SetRPCModel("fixture", model); err != nil {
				errs <- fmt.Errorf("SetRPCModel: %w", err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			if err := front.commands.SetThinkingLevel("high"); err != nil {
				errs <- fmt.Errorf("SetThinkingLevel: %w", err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			path := pathA
			if i%2 == 1 {
				path = pathB
			}
			if err := front.commands.OpenSession(ctx, path); err != nil {
				errs <- fmt.Errorf("OpenSession: %w", err)
				return
			}
		}
	}()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("concurrent model controls and session switches deadlocked")
	}
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
}

// TestModeAndRewindConcurrentNoDeadlockSyncsTreeModel reproduces the AB-BA lock
// inversion between /mode (turnAdmissionMu -> host.mu -> modelControlMu) and
// /rewind (host.mu -> modelControlMu -> Fork -> turnAdmissionMu). While rewind
// waits on turnAdmissionMu it must not hold host.mu/modelControlMu, and after
// both commands complete the TreeManager must reflect the final session model.
func TestModeAndRewindConcurrentNoDeadlockSyncsTreeModel(t *testing.T) {
	home := connectTestHome(t)
	childRequests := make(chan treeSyncChildRequest, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		model, effort, messages := treeSyncDecodeChat(t, w, r)
		if treeSyncLastRole(messages) == "tool" {
			treeSyncWriteText(w, "root done")
			return
		}
		prompt := treeSyncLastUser(messages)
		if prompt == "child probe" {
			childRequests <- treeSyncChildRequest{Model: model, Effort: effort, Prompt: prompt}
			treeSyncWriteText(w, "child ok")
			return
		}
		if prompt == "spawn child" {
			treeSyncWriteToolCall(w, "spawn-1", "spawn_subagent", `{"prompt":"child probe","wait":true}`)
			return
		}
		treeSyncWriteText(w, "ok")
	}))
	defer server.Close()
	writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{
		"providers": map[string]any{
			"fixture": map[string]any{
				"api":     provider.OpenAIChatCompletions,
				"baseUrl": server.URL + "/v1",
				"apiKey":  "test-key",
				"models": []map[string]any{
					{"id": "alpha", "reasoning": true},
					{"id": "beta", "reasoning": true},
					{"id": "gamma", "reasoning": true},
				},
			},
		},
	})

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	front, _ := startTestFrontend(t, ctx, "--offline", "--subagents", "--sandbox", "danger-full-access",
		"--approval", "auto", "--model", "fixture/alpha")
	if err := front.prompt(ctx, "first"); err != nil {
		t.Fatalf("prompt first: %v", err)
	}
	// Change the session model directly on the branch so TreeManager only
	// catches up if the rewind path performs its post-success sync.
	if err := front.commands.session.DurableSession().SetModel("fixture/gamma"); err != nil {
		t.Fatalf("set session model: %v", err)
	}
	if err := front.prompt(ctx, "second"); err != nil {
		t.Fatalf("prompt second: %v", err)
	}

	// Simulate /mode holding turnAdmissionMu while rewind enters Fork. In the
	// old lock order rewind held host.mu while blocked on turnAdmissionMu.
	admitted := make(chan struct{})
	releaseAdmission := make(chan struct{})
	holderDone := make(chan error, 1)
	go func() {
		holderDone <- front.commands.session.WithTurnAdmissionLock(func(bool) error {
			close(admitted)
			<-releaseAdmission
			return nil
		})
	}()
	<-admitted

	rewindDone := make(chan error, 1)
	go func() {
		_, err := front.commands.Run(ctx, "rewind", "")
		rewindDone <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for !front.commands.session.Busy() {
		if time.Now().After(deadline) {
			t.Fatal("rewind did not enter Fork while turnAdmissionMu was held")
		}
		time.Sleep(time.Millisecond)
	}

	hostLockDone := make(chan struct{})
	go func() {
		front.commands.host.mu.Lock()
		close(hostLockDone)
		front.commands.host.mu.Unlock()
	}()
	select {
	case <-hostLockDone:
	case <-time.After(2 * time.Second):
		t.Fatal("rewind held host.mu while waiting for turnAdmissionMu")
	}

	modeDone := make(chan error, 1)
	go func() {
		_, err := front.commands.Run(ctx, "mode", "workspace-write")
		modeDone <- err
	}()
	close(releaseAdmission)
	if err := <-holderDone; err != nil {
		t.Fatalf("release turnAdmissionMu: %v", err)
	}
	select {
	case err := <-rewindDone:
		if err != nil {
			t.Fatalf("/rewind: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("/rewind deadlocked with concurrent /mode")
	}
	select {
	case err := <-modeDone:
		if err != nil && !errors.Is(err, sdk.ErrBusy) {
			t.Fatalf("/mode: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("/mode deadlocked with concurrent /rewind")
	}
	// A still-busy /mode result is fine for the overlap, but locks must be free
	// for a follow-up /mode call to succeed.
	if _, err := front.commands.Run(ctx, "mode", "workspace-write"); err != nil {
		t.Fatalf("/mode after rewind: %v", err)
	}
	if got := front.commands.session.Model(); got != "fixture/gamma" {
		t.Fatalf("final session model = %q, want fixture/gamma", got)
	}
	if err := front.prompt(ctx, "spawn child"); err != nil {
		t.Fatalf("spawn child prompt: %v", err)
	}
	select {
	case got := <-childRequests:
		if got.Model != "gamma" || got.Prompt != "child probe" {
			t.Fatalf("child request = %+v, want gamma child probe", got)
		}
	case <-ctx.Done():
		t.Fatal("child subagent did not run with synced TreeManager model")
	}
}

func TestCommandSetNavigateTreeSyncsRestoredModel(t *testing.T) {
	home := connectTestHome(t)
	childRequests := make(chan treeSyncChildRequest, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		model, effort, messages := treeSyncDecodeChat(t, w, r)
		if treeSyncLastRole(messages) == "tool" {
			treeSyncWriteText(w, "root done")
			return
		}
		prompt := treeSyncLastUser(messages)
		if prompt == "child probe" {
			childRequests <- treeSyncChildRequest{Model: model, Effort: effort, Prompt: prompt}
			treeSyncWriteText(w, "child ok")
			return
		}
		if prompt == "spawn child" {
			treeSyncWriteToolCall(w, "spawn-1", "spawn_subagent", `{"prompt":"child probe","wait":true}`)
			return
		}
		treeSyncWriteText(w, "ok")
	}))
	defer server.Close()
	writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{
		"providers": map[string]any{
			"fixture": map[string]any{
				"api":     provider.OpenAIChatCompletions,
				"baseUrl": server.URL + "/v1",
				"apiKey":  "test-key",
				"models": []map[string]any{
					{"id": "alpha", "reasoning": true},
					{"id": "beta", "reasoning": true},
					{"id": "gamma", "reasoning": true},
				},
			},
		},
	})

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	front, _ := startTestFrontend(t, ctx, "--offline", "--subagents", "--sandbox", "danger-full-access",
		"--approval", "auto", "--model", "fixture/alpha")
	if err := front.prompt(ctx, "first"); err != nil {
		t.Fatalf("prompt first: %v", err)
	}
	entries := front.commands.session.Entries()
	var target string
	for _, entry := range entries {
		if entry.Message != nil && entry.Message.Role == "user" {
			target = entry.ID
			break
		}
	}
	if target == "" {
		t.Fatalf("no user entry in transcript: %+v", entries)
	}
	if _, err := front.commands.SetRPCModel("fixture", "beta"); err != nil {
		t.Fatalf("SetRPCModel(beta): %v", err)
	}
	if got := front.commands.session.Model(); got != "fixture/beta" {
		t.Fatalf("model before navigation = %q, want fixture/beta", got)
	}
	draft, err := front.commands.NavigateTree(ctx, target, transcript.TreeOptions{})
	if err != nil {
		t.Fatalf("commandSet.NavigateTree: %v", err)
	}
	if draft != "first" {
		t.Fatalf("NavigateTree draft = %q, want first", draft)
	}
	if got := front.commands.session.Model(); got != "fixture/alpha" {
		t.Fatalf("Workspace.Model() after navigation = %q, want fixture/alpha", got)
	}
	if err := front.prompt(ctx, "spawn child"); err != nil {
		t.Fatalf("spawn child prompt: %v", err)
	}
	select {
	case got := <-childRequests:
		if got.Model != "alpha" || got.Prompt != "child probe" {
			t.Fatalf("child request = %+v, want model alpha child probe", got)
		}
	case <-ctx.Done():
		t.Fatal("child subagent did not run with restored TreeManager model")
	}
	// Opening a new empty session inherits w.cfg.Model; this confirms the
	// workspace configuration stayed aligned with Workspace.Model().
	if err := front.commands.session.NewSession(ctx, "", ""); err != nil {
		t.Fatalf("NewSession after navigation: %v", err)
	}
	if got := front.commands.session.Model(); got != "fixture/alpha" {
		t.Fatalf("new session inherited workspace cfg model = %q, want fixture/alpha", got)
	}
}
