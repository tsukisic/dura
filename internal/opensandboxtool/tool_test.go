package opensandboxtool

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/internal/policy"
)

type mockOpenSandboxServer struct {
	server *httptest.Server

	mu                sync.Mutex
	createBodies      []map[string]any
	createAuthHeaders []string
	createdDirs       []map[string]any
	uploadedFiles     map[string][]byte
	commandBodies     []map[string]any
	createCalls       atomic.Int32
	deleteCalls       atomic.Int32
	hangUpload        atomic.Bool
	releaseUpload     chan struct{}
	commandSSEPayload string
	sandboxID         string
}

func newMockOpenSandboxServer(t *testing.T, sandboxID, ssePayload string) *mockOpenSandboxServer {
	t.Helper()
	m := &mockOpenSandboxServer{
		uploadedFiles:     make(map[string][]byte),
		releaseUpload:     make(chan struct{}),
		commandSSEPayload: ssePayload,
		sandboxID:         sandboxID,
	}
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes":
			m.createCalls.Add(1)
			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			_ = json.Unmarshal(raw, &body)
			m.mu.Lock()
			m.createBodies = append(m.createBodies, body)
			m.createAuthHeaders = append(m.createAuthHeaders, r.Header.Get("OPEN-SANDBOX-API-KEY"))
			m.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"` + m.sandboxID + `","status":{"state":"Running"}}`))

		case r.Method == http.MethodGet && r.URL.Path == "/v1/sandboxes/"+m.sandboxID:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"` + m.sandboxID + `","status":{"state":"Running"}}`))

		case r.Method == http.MethodGet && r.URL.Path == "/v1/sandboxes/"+m.sandboxID+"/endpoints/44772":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"endpoint":"` + srv.Listener.Addr().String() + `"}`))

		case r.Method == http.MethodDelete && r.URL.Path == "/v1/sandboxes/"+m.sandboxID:
			m.deleteCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)

		case r.Method == http.MethodPost && r.URL.Path == "/v1/metrics/events":
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusNoContent)

		case r.Method == http.MethodGet && r.URL.Path == "/ping":
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/directories":
			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			_ = json.Unmarshal(raw, &body)
			m.mu.Lock()
			m.createdDirs = append(m.createdDirs, body)
			m.mu.Unlock()
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/files/upload":
			if m.hangUpload.Load() {
				select {
				case <-r.Context().Done():
				case <-m.releaseUpload:
				}
				return
			}
			_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mr := multipart.NewReader(r.Body, params["boundary"])
			var pendingPath string
			for {
				part, err := mr.NextPart()
				if err == io.EOF {
					break
				}
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				data, _ := io.ReadAll(part)
				switch part.FormName() {
				case "metadata":
					var meta struct {
						Path string `json:"path"`
					}
					_ = json.Unmarshal(data, &meta)
					pendingPath = meta.Path
				case "file":
					m.mu.Lock()
					m.uploadedFiles[pendingPath] = data
					m.mu.Unlock()
				}
			}
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/command":
			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			_ = json.Unmarshal(raw, &body)
			m.mu.Lock()
			m.commandBodies = append(m.commandBodies, body)
			m.mu.Unlock()
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(m.commandSSEPayload))

		default:
			http.NotFound(w, r)
		}
	}))
	m.server = srv
	t.Cleanup(func() {
		close(m.releaseUpload)
		srv.Close()
	})
	return m
}

func TestSandboxExec_EndToEndUploadStreamAndKill(t *testing.T) {
	t.Setenv("OPENSANDBOX_DISABLE_METRICS", "1")
	t.Setenv("DURA_TEST_OS_KEY", "secret-token-123")

	cwd := t.TempDir()
	if err := os.MkdirAll(filepath.Join(cwd, "src"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cwd, "src", "hello.txt"), []byte("hello world\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	rawBin := []byte{0x00, 0x01, 0xfe, 0xff, 'O', 'K'}
	if err := os.MkdirAll(filepath.Join(cwd, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cwd, "bin", "payload.bin"), rawBin, 0o644); err != nil {
		t.Fatal(err)
	}

	sse := strings.Join([]string{
		`data: {"type":"init","text":"cmd-1"}`,
		``,
		`data: {"type":"stdout","text":"line-1"}`,
		``,
		`data: {"type":"stderr","text":"warn-1"}`,
		``,
		`data: {"type":"execution_complete","exit_code":0,"execution_time":12}`,
		``,
		``,
	}, "\n")
	mock := newMockOpenSandboxServer(t, "sbx-e2e-1", sse)

	tool, err := New(Config{
		CWD: cwd,
		Connection: policy.OpenSandboxConnection{
			Domain:         mock.server.Listener.Addr().String(),
			Protocol:       "http",
			APIKeyEnv:      "DURA_TEST_OS_KEY",
			Image:          "ubuntu:24.04",
			TimeoutSeconds: 120,
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if tool.ReplayPolicy() != durable.ReplayUnsafe {
		t.Fatalf("ReplayPolicy = %q, want %q", tool.ReplayPolicy(), durable.ReplayUnsafe)
	}

	ctx := durable.WithToolIntent(context.Background(), durable.ToolIntent{
		ID:             "intent-42",
		ConversationID: "conv-root",
	})
	args := json.RawMessage(`{"command":"cat src/hello.txt","upload_files":["src/hello.txt","bin/payload.bin"],"timeout":30}`)
	var updates []string
	blocks, err := tool.Execute(ctx, args, func(s string) { updates = append(updates, s) })
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(blocks) != 1 {
		t.Fatalf("len(blocks) = %d, want 1", len(blocks))
	}
	text := blocks[0].Text
	for _, want := range []string{"sandbox_id: sbx-e2e-1", "exit_code: 0", "line-1", "warn-1"} {
		if !strings.Contains(text, want) {
			t.Errorf("result text missing %q:\n%s", want, text)
		}
	}
	if mock.deleteCalls.Load() != 1 {
		t.Fatalf("deleteCalls = %d, want 1", mock.deleteCalls.Load())
	}

	mock.mu.Lock()
	defer mock.mu.Unlock()
	if len(mock.createBodies) != 1 {
		t.Fatalf("createBodies = %d, want 1", len(mock.createBodies))
	}
	if got := mock.createAuthHeaders[0]; got != "secret-token-123" {
		t.Fatalf("auth header = %q, want secret-token-123", got)
	}
	createBody := mock.createBodies[0]
	if _, ok := createBody["timeout"]; !ok {
		t.Fatalf("create body missing server TTL timeout: %v", createBody)
	}
	meta, _ := createBody["metadata"].(map[string]any)
	if meta["dura.intent_id"] != "intent-42" || meta["dura.tool"] != ToolName {
		t.Fatalf("unexpected metadata: %v", meta)
	}
	np, _ := createBody["networkPolicy"].(map[string]any)
	if np["defaultAction"] != "deny" {
		t.Fatalf("unexpected networkPolicy: %v", np)
	}
	if got := string(mock.uploadedFiles["/workspace/src/hello.txt"]); got != "hello world\n" {
		t.Fatalf("uploaded hello.txt = %q", got)
	}
	if !bytes.Equal(mock.uploadedFiles["/workspace/bin/payload.bin"], rawBin) {
		t.Fatalf("uploaded binary mismatch: got %x want %x", mock.uploadedFiles["/workspace/bin/payload.bin"], rawBin)
	}
	if len(mock.commandBodies) != 1 {
		t.Fatalf("commandBodies = %d, want 1", len(mock.commandBodies))
	}
	if mock.commandBodies[0]["cancel_on_disconnect"] != true {
		t.Fatalf("cancel_on_disconnect not true: %v", mock.commandBodies[0])
	}
	if mock.commandBodies[0]["cwd"] != "/workspace" {
		t.Fatalf("cwd = %v, want /workspace", mock.commandBodies[0]["cwd"])
	}
}

func TestSandboxExec_NonZeroExitAndExecutionErrorFailWithSandboxID(t *testing.T) {
	t.Setenv("OPENSANDBOX_DISABLE_METRICS", "1")
	cwd := t.TempDir()

	cases := []struct {
		name      string
		sandboxID string
		sse       string
		wantSub   []string
	}{
		{
			name:      "execution_error_event",
			sandboxID: "sbx-err-1",
			sse: strings.Join([]string{
				`data: {"type":"init","text":"cmd-err"}`,
				``,
				`data: {"type":"stderr","text":"boom stderr"}`,
				``,
				`data: {"type":"error","error":{"ename":"CommandExecError","evalue":"exit status 7","exit_code":7}}`,
				``,
				``,
			}, "\n"),
			wantSub: []string{"sandbox_id=sbx-err-1", "exit_code=7", "boom stderr"},
		},
		{
			name:      "nonzero_exit_code_on_complete",
			sandboxID: "sbx-err-2",
			sse: strings.Join([]string{
				`data: {"type":"init","text":"cmd-nz"}`,
				``,
				`data: {"type":"stdout","text":"partial out"}`,
				``,
				`data: {"type":"execution_complete","exit_code":2,"execution_time":5}`,
				``,
				``,
			}, "\n"),
			wantSub: []string{"sandbox_id=sbx-err-2", "exit_code=2", "partial out"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mock := newMockOpenSandboxServer(t, tc.sandboxID, tc.sse)
			tool, err := New(Config{
				CWD: cwd,
				Connection: policy.OpenSandboxConnection{
					Domain:         mock.server.Listener.Addr().String(),
					Protocol:       "http",
					Image:          "ubuntu:24.04",
					TimeoutSeconds: 60,
				},
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			_, err = tool.Execute(context.Background(), json.RawMessage(`{"command":"exit 7"}`), nil)
			if err == nil {
				t.Fatal("expected error for non-zero / execution error")
			}
			for _, want := range tc.wantSub {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q missing %q", err.Error(), want)
				}
			}
			if mock.deleteCalls.Load() != 1 {
				t.Fatalf("deleteCalls = %d, want 1", mock.deleteCalls.Load())
			}
		})
	}
}

func TestSandboxExec_APIKeyEnvNoSilentFallback(t *testing.T) {
	t.Setenv("OPENSANDBOX_DISABLE_METRICS", "1")
	t.Setenv("OPEN_SANDBOX_API_KEY", "should-never-leak")
	t.Setenv("MISSING_OS_KEY", "")

	cwd := t.TempDir()
	sse := "data: {\"type\":\"init\",\"text\":\"1\"}\n\ndata: {\"type\":\"execution_complete\",\"exit_code\":0}\n\n"
	mock := newMockOpenSandboxServer(t, "sbx-key", sse)

	t.Run("configured_env_missing_fails", func(t *testing.T) {
		tool, err := New(Config{
			CWD: cwd,
			Connection: policy.OpenSandboxConnection{
				Domain:         mock.server.Listener.Addr().String(),
				Protocol:       "http",
				APIKeyEnv:      "MISSING_OS_KEY",
				Image:          "ubuntu:24.04",
				TimeoutSeconds: 60,
			},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		_, err = tool.Execute(context.Background(), json.RawMessage(`{"command":"echo hi"}`), nil)
		if err == nil || !strings.Contains(err.Error(), "MISSING_OS_KEY") {
			t.Fatalf("expected missing env error, got %v", err)
		}
		if mock.createCalls.Load() != 0 {
			t.Fatalf("createCalls = %d, want 0", mock.createCalls.Load())
		}
	})

	t.Run("omitted_apiKeyEnv_does_not_leak_global_env", func(t *testing.T) {
		tool, err := New(Config{
			CWD: cwd,
			Connection: policy.OpenSandboxConnection{
				Domain:         mock.server.Listener.Addr().String(),
				Protocol:       "http",
				Image:          "ubuntu:24.04",
				TimeoutSeconds: 60,
			},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if _, err := tool.Execute(context.Background(), json.RawMessage(`{"command":"echo hi"}`), nil); err != nil {
			t.Fatalf("Execute: %v", err)
		}
		mock.mu.Lock()
		got := mock.createAuthHeaders[len(mock.createAuthHeaders)-1]
		mock.mu.Unlock()
		if got != "" {
			t.Fatalf("auth header leaked %q, want empty", got)
		}
	})
}

func TestSandboxExec_BlocksRestrictedAndEscapingUploads(t *testing.T) {
	t.Setenv("OPENSANDBOX_DISABLE_METRICS", "1")
	outside := t.TempDir()
	outsideFile := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("top-secret"), 0o600); err != nil {
		t.Fatal(err)
	}

	cwd := t.TempDir()
	for rel, content := range map[string]string{
		".env":                "SECRET=1",
		".env.local":          "SECRET=2",
		".envrc":              "export SECRET=3",
		".env-production":     "SECRET=4",
		".dura/settings.json": `{}`,
		".git/config":         "[core]",
		"sub/ok.txt":          "ok",
	} {
		full := filepath.Join(cwd, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(outsideFile, filepath.Join(cwd, "escape_link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(cwd, ".env"), filepath.Join(cwd, "sneaky_env")); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(cwd, ".env"), filepath.Join(cwd, "hardlink_env.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(outsideFile, filepath.Join(cwd, "hardlink_outside.txt")); err != nil {
		t.Fatal(err)
	}

	mock := newMockOpenSandboxServer(t, "sbx-never", "")
	tool, err := New(Config{
		CWD: cwd,
		Connection: policy.OpenSandboxConnection{
			Domain:         mock.server.Listener.Addr().String(),
			Protocol:       "http",
			Image:          "ubuntu:24.04",
			TimeoutSeconds: 60,
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	blocked := []string{
		outsideFile,
		"../secret.txt",
		"~/.ssh/id_rsa",
		"@sub/ok.txt",
		".env",
		".env.local",
		".envrc",
		".env-production",
		".dura/settings.json",
		".git/config",
		"escape_link",
		"sneaky_env",
		"hardlink_env.txt",
		"hardlink_outside.txt",
		"sub",
	}
	for _, p := range blocked {
		raw, _ := json.Marshal(map[string]any{
			"command":      "echo hi",
			"upload_files": []string{p},
		})
		if _, err := tool.Execute(context.Background(), raw, nil); err == nil {
			t.Errorf("upload path %q unexpectedly succeeded", p)
		}
	}
	if mock.createCalls.Load() != 0 {
		t.Fatalf("createCalls = %d, want 0 (blocked before CreateSandbox)", mock.createCalls.Load())
	}
}

func TestSandboxExec_PrepareTimeoutBoundsHungUpload(t *testing.T) {
	t.Setenv("OPENSANDBOX_DISABLE_METRICS", "1")
	cwd := t.TempDir()
	if err := os.WriteFile(filepath.Join(cwd, "a.txt"), []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}

	mock := newMockOpenSandboxServer(t, "sbx-hang-1", "")
	mock.hangUpload.Store(true)

	tool, err := New(Config{
		CWD: cwd,
		Connection: policy.OpenSandboxConnection{
			Domain:         mock.server.Listener.Addr().String(),
			Protocol:       "http",
			Image:          "ubuntu:24.04",
			TimeoutSeconds: 60,
		},
		PrepareTimeout: 250 * time.Millisecond,
		KillTimeout:    2 * time.Second,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	start := time.Now()
	_, err = tool.Execute(context.Background(), json.RawMessage(`{"command":"echo hi","upload_files":["a.txt"]}`), nil)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected prepare timeout error on hung upload")
	}
	if !strings.Contains(err.Error(), "sandbox_id=sbx-hang-1") {
		t.Fatalf("error %q missing sandbox_id=sbx-hang-1", err.Error())
	}
	if elapsed > 3*time.Second {
		t.Fatalf("hung upload took %v, expected bounded by PrepareTimeout", elapsed)
	}
	if mock.deleteCalls.Load() != 1 {
		t.Fatalf("deleteCalls = %d, want 1 (best-effort Kill must run)", mock.deleteCalls.Load())
	}
}
