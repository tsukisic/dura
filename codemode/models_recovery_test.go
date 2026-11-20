package codemode_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codemode"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/session"
)

func TestModelCallsRecoverWithoutRepeatingHTTP(t *testing.T) {
	for _, window := range []string{"before-receipt", "after-receipt"} {
		t.Run(window, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/systemone" {
					t.Errorf("unexpected HTTP call: %s %s", r.Method, r.URL.Path)
				}
				requests.Add(1)
				fmt.Fprint(w, positiveResponse)
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			path := filepath.Join(t.TempDir(), "model-effects.sqlite")
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestModelCallCrashProcess$")
			cmd.Env = append(os.Environ(), "GOPI_MODEL_CRASH_DB="+path, "GOPI_MODEL_CRASH_URL="+server.URL, "GOPI_MODEL_CRASH_WINDOW="+window)
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != crashStatus {
				t.Fatalf("model crash process: %v\n%s", err, output)
			}
			s := openModelCrashSession(t, ctx, path, server.URL, window, false)
			defer s.Close()
			if err := s.Resume(ctx); err != nil {
				t.Fatal(err)
			}
			want := "0.9"
			if window == "before-receipt" {
				want = "external outcome unknown"
			}
			var result string
			for _, msg := range s.Messages() {
				if msg.Role == "tool" {
					if msg.IsError {
						t.Fatalf("script unexpectedly failed: %+v", msg.Content)
					}
					for _, block := range msg.Content {
						result += block.Text
					}
				}
			}
			if requests.Load() != 1 || !strings.Contains(result, want) {
				t.Fatalf("recovery result %q, expected %q, HTTP requests %d", result, want, requests.Load())
			}
		})
	}
}

func TestModelCallCrashProcess(t *testing.T) {
	path := os.Getenv("GOPI_MODEL_CRASH_DB")
	if path == "" {
		t.Skip("crash subprocess helper")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s := openModelCrashSession(t, ctx, path, os.Getenv("GOPI_MODEL_CRASH_URL"), os.Getenv("GOPI_MODEL_CRASH_WINDOW"), true)
	defer s.Close()
	if err := s.Prompt(ctx, "classify"); err != nil {
		t.Fatal(err)
	}
	t.Fatal("model crash was not reached")
}

type crashAfterModelHTTP struct {
	*codemode.HTTPModels
	crash bool
}

func (m crashAfterModelHTTP) Classify(ctx context.Context, ref codemode.ModelRef, input codemode.ClassifierContext) (codemode.ClassifierResult, error) {
	result, err := m.HTTPModels.Classify(ctx, ref, input)
	if err == nil && result.StopReason == "stop" && m.crash {
		os.Exit(crashStatus)
	}
	return result, err
}

func openModelCrashSession(t *testing.T, ctx context.Context, path, endpoint, window string, crash bool) *durablesession.Session {
	t.Helper()
	models, err := codemode.NewHTTPModels([]codemode.HTTPModel{{
		ModelInfo: codemode.ModelInfo{ModelRef: codemode.ModelRef{Provider: "fixture", ID: "classify"}, Type: codemode.ModelClassifier, API: codemode.SystemOneAPI},
		BaseURL:   endpoint,
	}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	barrier := testTool{"barrier", func(context.Context, json.RawMessage) ([]agent.Block, error) {
		if crash && window == "after-receipt" {
			os.Exit(crashStatus)
		}
		return []agent.Block{{Type: "text", Text: "passed"}}, nil
	}}
	tool, err := codemode.NewWithModels([]agent.Tool{barrier}, codemode.NewMemoryStore(), crashAfterModelHTTP{models, crash && window == "before-receipt"})
	if err != nil {
		t.Fatal(err)
	}
	const code = `
const available = await models.getAvailableOfType("classifier");
const response = await models.classify(available[0], {state:{}, questions:{
    ok:{type:"bool",instructions:"Check the fixture",criteria:{"true":"yes","false":"no"}}
}});
if (response.stopReason !== "stop") return response.errorMessage;
try { await tools.barrier({value:"crash after the response"}); } catch {}
return response.answers.ok.probability;`
	provider := replayProvider(func(req agent.Request) agent.Reply {
		if req.Messages[len(req.Messages)-1].Role == "tool" {
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "done"}}, StopReason: "stop"}
		}
		args, _ := json.Marshal(map[string]string{"code": code})
		return agent.Reply{Content: []agent.Block{{Type: "tool_call", ID: "model-crash", Name: "codemode", Arguments: args}}, StopReason: "tool_use"}
	})
	s, err := durablesession.Open(ctx, path, session.Config{Provider: provider, Model: "fixture", Tools: []agent.Tool{tool}})
	if err != nil {
		t.Fatal(err)
	}
	return s
}
