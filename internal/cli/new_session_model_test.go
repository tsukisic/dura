package cli

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
)

func TestNewSessionUsesLatestSavedModel(t *testing.T) {
	for _, engine := range []string{"session", "durable"} {
		t.Run(engine, func(t *testing.T) {
			home := connectTestHome(t)
			dir := t.TempDir()
			writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{"providers": map[string]any{
				"fixture": map[string]any{"api": "openai-completions", "models": []map[string]any{
					{"id": "original"}, {"id": "preferred", "reasoning": true},
				}},
			}})

			send, read := startModelRPC(t, "--engine", engine, "--session-dir", dir, "--model", "fixture/original")
			call := func(command string, fields map[string]string) modelRPCRecord {
				t.Helper()
				send(command, command, fields)
				record := read(func(r modelRPCRecord) bool { return r.ID == command })
				if !record.Success || record.Data.Cancelled {
					t.Fatalf("%s: %+v", command, record)
				}
				return record
			}
			assertState := func(model, thinking, path, parent string) {
				t.Helper()
				state := call("get_state", nil).Data
				if state.Model.Provider != "fixture" || state.Model.ID != model ||
					state.ThinkingLevel != thinking || state.ParentSession != parent {
					t.Fatalf("state = %+v, want fixture/%s, %s, parent %q", state, model, thinking, parent)
				}
				if path != "" {
					storedParent, err := os.ReadFile(path + ".parent")
					if err != nil || string(storedParent) != parent {
						t.Fatalf("parent sidecar = %q, %v, want %q", storedParent, err, parent)
					}
				}
			}
			switchToOriginal := func() {
				t.Helper()
				call("set_model", map[string]string{"provider": "fixture", "modelId": "original"})
			}

			assertState("original", "off", "", "")
			if err := resources.SetUserSetting(home, defaultModelSetting, "fixture/preferred:high"); err != nil {
				t.Fatal(err)
			}
			assertState("original", "off", "", "")
			if fresh := call("new_session", nil).Data.Path; fresh != "" {
				t.Fatalf("new in-memory session unexpectedly has path %q", fresh)
			}
			assertState("preferred", "high", "", "")

			switchToOriginal()
			parent := filepath.Join(dir, "parent")
			call("prompt", map[string]string{"message": "/new " + parent})
			assertState("preferred", "high", "", "")
			if got, err := os.Stat(parent); err != nil || got.IsDir() {
				t.Fatalf("slash command did not create transcript: %v, %v", got, err)
			}

			switchToOriginal()
			child := call("new_session", map[string]string{"parentSession": parent}).Data.Path
			if child == "" || child == parent {
				t.Fatalf("child path = %q", child)
			}
			assertState("preferred", "high", child, parent)

			switchToOriginal()
			clone := call("clone", nil).Data.Path
			if clone == "" || clone == child {
				t.Fatalf("clone path = %q", clone)
			}
			assertState("original", "off", "", "")

			call("switch_session", map[string]string{"sessionPath": parent})
			assertState("original", "off", "", "")
			fresh := call("new_session", nil).Data.Path
			if fresh == "" || fresh == parent {
				t.Fatalf("new file session path = %q", fresh)
			}
			assertState("preferred", "high", "", "")
		})
	}
}

func TestNewSessionSkipsUnavailableSavedModels(t *testing.T) {
	home := connectTestHome(t)
	writeModels := func(ids ...string) {
		t.Helper()
		var models []map[string]string
		for _, id := range ids {
			models = append(models, map[string]string{"id": id})
		}
		writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{
			"defaultEndpoint": "fixture",
			"endpoints":       map[string]any{"fixture": map[string]string{"baseUrl": "http://127.0.0.1:9/v1"}},
			"providers":       map[string]any{"fixture": map[string]any{"models": models}},
		})
	}
	writeModels("auto", "preferred", "removed-rotation", "rotation")
	if err := resources.SetUserSetting(home, defaultModelSetting, "fixture/preferred"); err != nil {
		t.Fatal(err)
	}
	if err := resources.SetUserSetting(home, scopedModelsSetting, []string{"fixture/removed-rotation", "fixture/rotation"}); err != nil {
		t.Fatal(err)
	}
	send, read := startModelRPC(t)
	call := func(command string, fields map[string]string) modelRPCRecord {
		t.Helper()
		send(command, command, fields)
		record := read(func(r modelRPCRecord) bool { return r.ID == command })
		if !record.Success {
			t.Fatalf("%s: %+v", command, record)
		}
		return record
	}
	assertModel := func(id string) {
		t.Helper()
		model := call("get_state", nil).Data.Model
		if model.Provider != "fixture" || model.ID != id {
			t.Fatalf("current model = %+v, want fixture/%s", model, id)
		}
	}
	assertModel("preferred")
	call("set_model", map[string]string{"provider": "fixture", "modelId": "auto"})
	writeModels("auto", "rotation")
	call("prompt", map[string]string{"message": "/reload"})
	call("new_session", nil)
	assertModel("rotation")
	call("set_model", map[string]string{"provider": "fixture", "modelId": "auto"})
	writeModels("auto")
	call("prompt", map[string]string{"message": "/reload"})
	call("new_session", nil)
	assertModel("auto")

	prefs, err := loadModelPreferences(home)
	if err != nil || prefs.DefaultModel != "fixture/preferred" || len(prefs.ScopedModels) != 2 {
		t.Fatalf("saved preferences = %+v, %v", prefs, err)
	}
}

func TestNewSessionKeepsExplicitDirectModel(t *testing.T) {
	home := connectTestHome(t)
	if err := resources.SetUserSetting(home, defaultModelSetting, "openai/gpt-6.2-sol"); err != nil {
		t.Fatal(err)
	}
	send, read := startModelRPC(t, "--api", "openai-completions", "--base-url", "http://127.0.0.1:9/v1", "--model", "direct")
	send("select", "set_model", map[string]string{"modelId": "selected-direct"})
	if selected := read(func(r modelRPCRecord) bool { return r.ID == "select" }); !selected.Success {
		t.Fatalf("set model: %+v", selected)
	}
	send("new", "new_session", nil)
	if fresh := read(func(r modelRPCRecord) bool { return r.ID == "new" }); !fresh.Success {
		t.Fatalf("new session: %+v", fresh)
	}
	send("state", "get_state", nil)
	state := read(func(r modelRPCRecord) bool { return r.ID == "state" })
	if !state.Success || state.Data.Model.Provider != "custom" || state.Data.Model.ID != "selected-direct" {
		t.Fatalf("state: %+v", state)
	}
}
