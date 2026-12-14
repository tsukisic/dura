package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/internal/inspect"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
	"github.com/tsukisic/dura/workspace"
)

type inspectStubProvider struct{}

func (inspectStubProvider) Stream(_ context.Context, _ agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	block := agent.Block{Type: "text", Text: "ok"}
	if emit != nil {
		if err := emit(block); err != nil {
			return agent.Reply{}, err
		}
	}
	return agent.Reply{Content: []agent.Block{block}, StopReason: "stop"}, nil
}

func writeInspectTestSession(t *testing.T, path, cwd, model, traceID, marker string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if traceID == "" {
		entry := savedModelTestEntry()
		entry.Model = model
		entry.Message.Content = []agent.Block{{Type: "text", Text: marker}}
		writeSavedModelTestTranscript(t, path, cwd, []transcript.Entry{entry})
		return
	}
	ctx := agent.WithIdentity(t.Context(), agent.RequestIdentity{TraceID: traceID})
	w, err := workspace.Open(ctx, path, "durable", sdk.Config{
		CWD:      cwd,
		Model:    model,
		Provider: inspectStubProvider{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Prompt(ctx, marker); err != nil {
		_ = w.Close()
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func reportContainsText(report inspect.Report, needle string) bool {
	for _, conv := range report.Conversations {
		for _, entry := range conv.Entries {
			if entry.Message == nil {
				continue
			}
			for _, block := range entry.Message.Content {
				if strings.Contains(block.Text, needle) {
					return true
				}
			}
		}
	}
	return false
}

func runInspectJSON(t *testing.T, args ...string) (inspect.Report, string, error) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	err := inspectCommand(t.Context(), append([]string{"--json"}, args...), &stdout, &stderr)
	if err != nil {
		return inspect.Report{}, stderr.String(), err
	}
	var report inspect.Report
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal inspect JSON %q: %v", stdout.String(), err)
	}
	return report, stderr.String(), nil
}

func TestInspectCommandSessionLookup(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("CAPGATE_ADMIN_TOKEN", "")
	t.Setenv("DURA_TRACE_FILE", "")
	home := t.TempDir()
	t.Setenv("DURA_HOME", home)

	cwd, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	otherCWD, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(cwd)

	cwdDir := sessionDirectory(home, cwd)
	otherDir := sessionDirectory(home, otherCWD)

	olderPath := filepath.Join(cwdDir, "alpha-older.sqlite")
	newerPath := filepath.Join(cwdDir, "beta-newest.sqlite")
	shared1 := filepath.Join(cwdDir, "shared-one.sqlite")
	shared2 := filepath.Join(cwdDir, "shared-two.sqlite")
	remotePath := filepath.Join(otherDir, "remote-only.sqlite")

	for _, s := range []struct {
		path   string
		dir    string
		marker string
	}{
		{olderPath, cwd, "marker-alpha-older"},
		{newerPath, cwd, "marker-beta-newest"},
		{shared1, cwd, "marker-shared-one"},
		{shared2, cwd, "marker-shared-two"},
		{remotePath, otherCWD, "marker-remote-only"},
	} {
		writeInspectTestSession(t, s.path, s.dir, "openai/gpt-6.2-sol", "", s.marker)
	}

	now := time.Now()
	if err := os.Chtimes(olderPath, now.Add(-2*time.Hour), now.Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(shared1, now.Add(-90*time.Minute), now.Add(-90*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(shared2, now.Add(-60*time.Minute), now.Add(-60*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(newerPath, now.Add(-1*time.Minute), now.Add(-1*time.Minute)); err != nil {
		t.Fatal(err)
	}

	t.Run("full path", func(t *testing.T) {
		report, _, err := runInspectJSON(t, olderPath)
		if err != nil {
			t.Fatalf("inspect full path: %v", err)
		}
		if !reportContainsText(report, "marker-alpha-older") {
			t.Fatalf("report did not match alpha-older: %+v", report)
		}
	})

	t.Run("exact session ID", func(t *testing.T) {
		report, _, err := runInspectJSON(t, "alpha-older")
		if err != nil {
			t.Fatalf("inspect exact ID: %v", err)
		}
		if !reportContainsText(report, "marker-alpha-older") {
			t.Fatalf("report did not match alpha-older: %+v", report)
		}
	})

	t.Run("unique prefix local and cross-project", func(t *testing.T) {
		report, _, err := runInspectJSON(t, "alpha-ol")
		if err != nil {
			t.Fatalf("inspect local prefix: %v", err)
		}
		if !reportContainsText(report, "marker-alpha-older") {
			t.Fatalf("report did not match alpha-older: %+v", report)
		}

		remoteReport, _, err := runInspectJSON(t, "remote-o")
		if err != nil {
			t.Fatalf("inspect cross-project prefix: %v", err)
		}
		if !reportContainsText(remoteReport, "marker-remote-only") {
			t.Fatalf("report did not match remote-only: %+v", remoteReport)
		}
	})

	t.Run("ambiguous prefix returns error", func(t *testing.T) {
		_, _, err := runInspectJSON(t, "shared-")
		if err == nil || !strings.Contains(err.Error(), "ambiguous") {
			t.Fatalf("ambiguous prefix err = %v, want ambiguous error", err)
		}
	})

	t.Run("non-existent sqlite path returns error", func(t *testing.T) {
		for _, missing := range []string{"does-not-exist.sqlite", filepath.Join(cwd, "missing.sqlite")} {
			_, _, err := runInspectJSON(t, missing)
			if err == nil || !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("inspect(%q) err = %v, want os.ErrNotExist", missing, err)
			}
		}
	})

	t.Run("continue selects most recent session for cwd", func(t *testing.T) {
		for _, flagName := range []string{"-c", "--continue"} {
			report, _, err := runInspectJSON(t, flagName)
			if err != nil {
				t.Fatalf("inspect %s: %v", flagName, err)
			}
			if !reportContainsText(report, "marker-beta-newest") {
				t.Fatalf("inspect %s did not select beta-newest: %+v", flagName, report)
			}
		}
	})

	t.Run("continue is mutually exclusive with positional argument", func(t *testing.T) {
		_, _, err := runInspectJSON(t, "-c", "alpha-older")
		if err == nil || !strings.Contains(err.Error(), "mutually exclusive") {
			t.Fatalf("inspect -c <arg> err = %v, want mutually exclusive error", err)
		}
	})

	t.Run("continue in directory with no sessions returns error", func(t *testing.T) {
		emptyCWD := t.TempDir()
		t.Chdir(emptyCWD)
		t.Cleanup(func() { t.Chdir(cwd) })
		_, _, err := runInspectJSON(t, "-c")
		if err == nil || !strings.Contains(err.Error(), "no matching sessions") {
			t.Fatalf("inspect -c in empty dir err = %v, want no matching sessions", err)
		}
	})

	t.Run("out uses O_EXCL and refuses to overwrite existing file", func(t *testing.T) {
		outPath := filepath.Join(t.TempDir(), "report.html")
		if err := os.WriteFile(outPath, []byte("keep-existing"), 0o600); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		err := inspectCommand(t.Context(), []string{"--out", outPath, "alpha-older"}, &stdout, &stderr)
		if err == nil || !errors.Is(err, os.ErrExist) {
			t.Fatalf("inspect --out existing err = %v, want os.ErrExist", err)
		}
		got, err := os.ReadFile(outPath)
		if err != nil || string(got) != "keep-existing" {
			t.Fatalf("existing file was modified: %q, %v", string(got), err)
		}

		freshOut := filepath.Join(t.TempDir(), "fresh.html")
		if err := inspectCommand(t.Context(), []string{"--out", freshOut, "alpha-older"}, &stdout, &stderr); err != nil {
			t.Fatalf("inspect --out fresh: %v", err)
		}
		if _, err := os.Stat(freshOut); err != nil {
			t.Fatalf("fresh report not written: %v", err)
		}
	})
}

func TestInspectCommandCapGateURLInference(t *testing.T) {
	t.Setenv("DURA_TRACE_FILE", "")
	cwd, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(cwd)

	var capgateHits atomic.Int32
	var otherHits atomic.Int32
	var explicitHits atomic.Int32

	capgateSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capgateHits.Add(1)
		if r.URL.Path != "/admin/traces/trace-capgate-1" || r.Header.Get("Authorization") != "Bearer secret-admin-token" {
			t.Errorf("unexpected capgate request: path=%q auth=%q", r.URL.Path, r.Header.Get("Authorization"))
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"trace_id":"trace-capgate-1","project_id":"proj-1","requests":[{"id":"req-1","kind":"chat","status":"completed"}]}`)
	}))
	defer capgateSrv.Close()

	otherSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		otherHits.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer otherSrv.Close()

	explicitSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		explicitHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"trace_id":"trace-capgate-1","project_id":"proj-1","requests":[{"id":"req-explicit","kind":"chat","status":"completed"}]}`)
	}))
	defer explicitSrv.Close()

	capgateTraceSession := filepath.Join(t.TempDir(), "capgate-traced.sqlite")
	writeInspectTestSession(t, capgateTraceSession, cwd, "capgate/claude-sonnet", "trace-capgate-1", "hello capgate")

	capgateNoTraceSession := filepath.Join(t.TempDir(), "capgate-notrace.sqlite")
	writeInspectTestSession(t, capgateNoTraceSession, cwd, "capgate/claude-sonnet", "", "hello capgate no trace")

	nonCapGateTraceSession := filepath.Join(t.TempDir(), "openai-traced.sqlite")
	writeInspectTestSession(t, nonCapGateTraceSession, cwd, "openai/gpt-6.2-sol", "trace-capgate-1", "hello openai")

	similarNameTraceSession := filepath.Join(t.TempDir(), "mycapgate-traced.sqlite")
	writeInspectTestSession(t, similarNameTraceSession, cwd, "mycapgate/demo", "trace-capgate-1", "hello mycapgate")

	setupEnv := func(t *testing.T, token string, models map[string]any) {
		t.Helper()
		t.Setenv("HOME", t.TempDir())
		home := t.TempDir()
		t.Setenv("DURA_HOME", home)
		t.Setenv("CAPGATE_ADMIN_TOKEN", token)
		if models != nil {
			writeResourceJSON(t, provider.ModelConfigPath(home), models)
		}
	}

	t.Run("all 4 conditions met with /v1 suffix infers admin URL", func(t *testing.T) {
		for _, suffix := range []string{"/v1", "/v1/"} {
			t.Run("suffix_"+suffix, func(t *testing.T) {
				before := capgateHits.Load()
				setupEnv(t, "secret-admin-token", map[string]any{
					"endpoints": map[string]provider.EndpointProfile{
						"capgate": {BaseURL: capgateSrv.URL + suffix},
					},
				})
				report, _, err := runInspectJSON(t, capgateTraceSession)
				if err != nil {
					t.Fatalf("inspect: %v", err)
				}
				if capgateHits.Load() != before+1 {
					t.Fatalf("capgateHits delta = %d, want 1", capgateHits.Load()-before)
				}
				if len(report.Gateway) != 1 || report.Gateway[0].Error != "" || !strings.Contains(string(report.Gateway[0].Detail), `"req-1"`) {
					t.Fatalf("unexpected gateway enrichment: %+v", report.Gateway)
				}
			})
		}
	})

	t.Run("explicit --capgate-url bypasses auto-inference", func(t *testing.T) {
		beforeCapgate, beforeExplicit := capgateHits.Load(), explicitHits.Load()
		setupEnv(t, "secret-admin-token", map[string]any{
			"endpoints": map[string]provider.EndpointProfile{
				"capgate": {BaseURL: capgateSrv.URL + "/v1"},
			},
		})
		report, _, err := runInspectJSON(t, "--capgate-url", explicitSrv.URL, capgateTraceSession)
		if err != nil {
			t.Fatalf("inspect explicit: %v", err)
		}
		if capgateHits.Load() != beforeCapgate || explicitHits.Load() != beforeExplicit+1 {
			t.Fatalf("capgateHits delta=%d explicitHits delta=%d", capgateHits.Load()-beforeCapgate, explicitHits.Load()-beforeExplicit)
		}
		if len(report.Gateway) != 1 || report.Gateway[0].Error != "" || !strings.Contains(string(report.Gateway[0].Detail), `"req-explicit"`) {
			t.Fatalf("unexpected explicit gateway result: %+v", report.Gateway)
		}
	})

	t.Run("empty CAPGATE_ADMIN_TOKEN skips auto-inference", func(t *testing.T) {
		before := capgateHits.Load()
		setupEnv(t, "", map[string]any{
			"endpoints": map[string]provider.EndpointProfile{
				"capgate": {BaseURL: capgateSrv.URL + "/v1"},
			},
		})
		report, _, err := runInspectJSON(t, capgateTraceSession)
		if err != nil {
			t.Fatalf("inspect: %v", err)
		}
		if capgateHits.Load() != before || len(report.Gateway) != 0 {
			t.Fatalf("expected no gateway calls without token, hits=%d gateway=%+v", capgateHits.Load()-before, report.Gateway)
		}
	})

	t.Run("missing TraceIDs skips auto-inference", func(t *testing.T) {
		before := capgateHits.Load()
		setupEnv(t, "secret-admin-token", map[string]any{
			"endpoints": map[string]provider.EndpointProfile{
				"capgate": {BaseURL: capgateSrv.URL + "/v1"},
			},
		})
		report, _, err := runInspectJSON(t, capgateNoTraceSession)
		if err != nil {
			t.Fatalf("inspect: %v", err)
		}
		if capgateHits.Load() != before || len(report.Gateway) != 0 {
			t.Fatalf("expected no gateway calls without trace IDs, hits=%d gateway=%+v", capgateHits.Load()-before, report.Gateway)
		}
	})

	t.Run("non-capgate model skips auto-inference", func(t *testing.T) {
		for _, sessionPath := range []string{nonCapGateTraceSession, similarNameTraceSession} {
			before := capgateHits.Load()
			setupEnv(t, "secret-admin-token", map[string]any{
				"endpoints": map[string]provider.EndpointProfile{
					"capgate": {BaseURL: capgateSrv.URL + "/v1"},
				},
			})
			report, _, err := runInspectJSON(t, sessionPath)
			if err != nil {
				t.Fatalf("inspect(%s): %v", sessionPath, err)
			}
			if capgateHits.Load() != before || len(report.Gateway) != 0 {
				t.Fatalf("expected no gateway calls for non-capgate model (%s), hits=%d", sessionPath, capgateHits.Load()-before)
			}
		}
	})

	t.Run("missing models.json skips auto-inference", func(t *testing.T) {
		before := capgateHits.Load()
		setupEnv(t, "secret-admin-token", nil)
		report, _, err := runInspectJSON(t, capgateTraceSession)
		if err != nil {
			t.Fatalf("inspect: %v", err)
		}
		if capgateHits.Load() != before || len(report.Gateway) != 0 {
			t.Fatalf("expected no gateway calls without models.json")
		}
	})

	t.Run("never leaks token to non-capgate endpoint name", func(t *testing.T) {
		beforeOther := otherHits.Load()
		setupEnv(t, "secret-admin-token", map[string]any{
			"defaultEndpoint": "gateway",
			"endpoints": map[string]provider.EndpointProfile{
				"gateway":  {BaseURL: otherSrv.URL + "/v1"},
				"capgate2": {BaseURL: otherSrv.URL + "/v1"},
			},
		})
		report, _, err := runInspectJSON(t, capgateTraceSession)
		if err != nil {
			t.Fatalf("inspect: %v", err)
		}
		if otherHits.Load() != beforeOther || len(report.Gateway) != 0 {
			t.Fatalf("token leaked to non-capgate endpoint: hits=%d gateway=%+v", otherHits.Load()-beforeOther, report.Gateway)
		}
	})

	t.Run("empty capgate baseUrl skips auto-inference", func(t *testing.T) {
		before := capgateHits.Load()
		setupEnv(t, "secret-admin-token", map[string]any{
			"endpoints": map[string]provider.EndpointProfile{
				"capgate": {BaseURL: "   "},
			},
		})
		report, _, err := runInspectJSON(t, capgateTraceSession)
		if err != nil {
			t.Fatalf("inspect: %v", err)
		}
		if capgateHits.Load() != before || len(report.Gateway) != 0 {
			t.Fatalf("expected no gateway calls for empty baseUrl")
		}
	})

	t.Run("cancelled context aborts capgate URL inference", func(t *testing.T) {
		setupEnv(t, "secret-admin-token", map[string]any{
			"endpoints": map[string]provider.EndpointProfile{
				"capgate": {BaseURL: capgateSrv.URL + "/v1"},
			},
		})
		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()

		if _, err := inferCapGateAdminURL(canceledCtx, os.Getenv("DURA_HOME")); !errors.Is(err, context.Canceled) {
			t.Fatalf("inferCapGateAdminURL(canceledCtx) err = %v, want context.Canceled", err)
		}
	})

	t.Run("trimCapGateV1Suffix edge cases", func(t *testing.T) {
		cases := map[string]string{
			"http://127.0.0.1:8090/v1":        "http://127.0.0.1:8090",
			"http://127.0.0.1:8090/v1/":       "http://127.0.0.1:8090",
			"http://127.0.0.1:8090/gw/v1/":    "http://127.0.0.1:8090/gw",
			"http://127.0.0.1:8090/v10":       "http://127.0.0.1:8090/v10",
			"http://127.0.0.1:8090":           "http://127.0.0.1:8090",
			"  http://127.0.0.1:8090/v1///  ": "http://127.0.0.1:8090",
		}
		for in, want := range cases {
			if got := trimCapGateV1Suffix(in); got != want {
				t.Errorf("trimCapGateV1Suffix(%q) = %q, want %q", in, got, want)
			}
		}
	})
}
