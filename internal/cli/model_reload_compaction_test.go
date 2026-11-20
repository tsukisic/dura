package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
)

type modelRPCRecord struct {
	Type, ID, Error, Reason string
	Success                 bool
	Data                    struct {
		Text, Path, ParentSession, ThinkingLevel string
		Cancelled                                bool
		Model                                    struct{ Provider, ID string }
		Models                                   []provider.Model
	}
	Result *struct{ Summary string }
}

func startModelRPC(t *testing.T, args ...string) (func(string, string, map[string]any), func(func(modelRPCRecord) bool) modelRPCRecord) {
	t.Helper()
	in, input := extensionTestPipe(t)
	out, output := extensionTestPipe(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	stop := context.AfterFunc(ctx, func() { out.Close() })
	done := make(chan error, 1)
	go func() {
		defer output.Close()
		done <- Run(ctx, append([]string{"--mode", "rpc", "--no-session", "--no-tools", "--offline"}, args...), in, output, io.Discard)
	}()
	t.Cleanup(func() {
		defer cancel()
		defer stop()
		input.Close()
		_, _ = io.Copy(io.Discard, out)
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	})
	enc, dec := json.NewEncoder(input), json.NewDecoder(out)
	return func(id, command string, fields map[string]any) {
			t.Helper()
			if fields == nil {
				fields = make(map[string]any)
			}
			fields["id"], fields["type"] = id, command
			if err := enc.Encode(fields); err != nil {
				t.Fatal(err)
			}
		}, func(match func(modelRPCRecord) bool) modelRPCRecord {
			t.Helper()
			for {
				var record modelRPCRecord
				if err := dec.Decode(&record); err != nil {
					t.Fatal(err)
				}
				if match(record) {
					return record
				}
			}
		}
}

func TestModelFilesReloadWithProjectTrust(t *testing.T) {
	home, project := t.TempDir(), t.TempDir()
	t.Chdir(project)
	t.Setenv("GOPI_HOME", home)
	for _, key := range []string{"GOPI_API_KEY", "GOPI_BASE_URL", "GOPI_API", "GOPI_MODEL"} {
		t.Setenv(key, "")
	}
	projectConfig := filepath.Join(project, resources.ProjectDir)
	if err := os.Mkdir(projectConfig, 0700); err != nil {
		t.Fatal(err)
	}
	writeModel := func(dir, name, id string) {
		t.Helper()
		writeResourceJSON(t, provider.ModelConfigPath(dir), map[string]any{"providers": map[string]any{
			name: map[string]any{"api": "openai-completions", "models": []map[string]any{{"id": id}}},
		}})
	}
	writeModel(home, "personal", "before")
	writeModel(projectConfig, "project", "sandbox")
	send, read := startModelRPC(t, "--model", "openai/gpt-5.4")
	command := func(message, wantErr string) string {
		t.Helper()
		send("command", "prompt", map[string]any{"message": message})
		record := read(func(r modelRPCRecord) bool { return r.ID == "command" })
		if (record.Error == "") != (wantErr == "") || !strings.Contains(record.Error, wantErr) {
			t.Fatalf("%s: %+v", message, record)
		}
		return record.Data.Text
	}
	list := func(kind string) []string {
		t.Helper()
		send(kind, kind, nil)
		reply := read(func(r modelRPCRecord) bool { return r.ID == kind })
		if !reply.Success {
			t.Fatal(reply.Error)
		}
		var models []string
		for _, m := range reply.Data.Models {
			models = append(models, m.Selector())
		}
		return models
	}
	assertModels := func(present, absent string) {
		t.Helper()
		models := list("get_available_models")
		if !slices.Contains(models, present) || slices.Contains(models, absent) {
			t.Fatalf("expected %q present and %q absent in %q", present, absent, models)
		}
	}
	assertModels("personal/before", "project/sandbox")
	command("/trust yes", "")
	writeModel(home, "personal", "after")
	command("/reload", "")
	assertModels("project/sandbox", "personal/before")
	assertModels("personal/after", "personal/before")
	send("scope", "set_scoped_models", map[string]any{"models": []string{"personal/after", "project/sandbox"}})
	if reply := read(func(r modelRPCRecord) bool { return r.ID == "scope" }); !reply.Success {
		t.Fatal(reply.Error)
	}
	send("selected", "set_model", map[string]any{"modelId": "sandbox", "provider": "project"})
	if result := read(func(r modelRPCRecord) bool { return r.ID == "selected" }); !result.Success {
		t.Fatalf("select project model: %+v", result)
	}

	if err := os.WriteFile(provider.ModelConfigPath(home), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	command("/reload", "models.json")
	assertModels("personal/after", "personal/before")
	writeModel(home, "personal", "after")
	command("/trust no", "")
	command("/reload", "")
	assertModels("personal/after", "project/sandbox")
	if scoped := list("get_scoped_models"); !slices.Equal(scoped, []string{"personal/after"}) {
		t.Fatalf("scoped models = %q", scoped)
	}
}

func TestSelectedModelContextWindowDrivesCompaction(t *testing.T) {
	for _, engine := range []string{"session", "durable"} {
		t.Run(engine, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("GOPI_HOME", home)
			for _, key := range []string{"GOPI_API_KEY", "GOPI_BASE_URL", "GOPI_API", "GOPI_MODEL"} {
				t.Setenv(key, "")
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"fixture response\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
			}))
			t.Cleanup(server.Close)
			writeModels := func(smallWindow int) {
				t.Helper()
				writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{"providers": map[string]any{
					"fixture": map[string]any{"api": "openai-completions", "baseUrl": server.URL, "models": []map[string]any{
						{"id": "large", "contextWindow": 100000}, {"id": "small", "contextWindow": smallWindow},
					}},
				}})
			}
			writeModels(18000)
			send, read := startModelRPC(t, "--engine", engine, "--no-approve", "--model", "fixture/large")
			prompt := func(wantCompaction bool) {
				t.Helper()
				send("prompt", "prompt", map[string]any{"message": strings.Repeat("history ", 500)})
				compacted := false
				for {
					r := read(func(r modelRPCRecord) bool {
						return r.Type == "compaction_end" || r.Type == "agent_settled"
					})
					if r.Type == "agent_settled" {
						if r.Error != "" || compacted != wantCompaction {
							t.Fatalf("settlement %+v, successful compaction = %v, want %v", r, compacted, wantCompaction)
						}
						return
					}
					compacted = r.Reason == "threshold" && r.Result != nil && r.Result.Summary != ""
				}
			}
			for range 3 {
				prompt(false)
			}
			send("model", "set_model", map[string]any{"provider": "fixture", "modelId": "small"})
			if set := read(func(r modelRPCRecord) bool { return r.ID == "model" }); !set.Success {
				t.Fatalf("select small model: %+v", set)
			}
			prompt(true)
			writeModels(100000)
			send("reload", "prompt", map[string]any{"message": "/reload"})
			if reload := read(func(r modelRPCRecord) bool { return r.ID == "reload" }); !reload.Success {
				t.Fatalf("reload larger context: %+v", reload)
			}
			prompt(false)
		})
	}
}
