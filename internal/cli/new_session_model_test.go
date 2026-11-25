package cli

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
	"github.com/tsukisic/gopi/workspace"
)

func TestNewSessionInheritsActiveModel(t *testing.T) {
	for _, engine := range []string{"session", "durable"} {
		t.Run(engine, func(t *testing.T) {
			home := connectTestHome(t)
			dir := t.TempDir()
			writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{"providers": map[string]any{
				"fixture": map[string]any{"api": "openai-completions", "models": []map[string]any{
					{"id": "original"}, {"id": "preferred", "reasoning": true},
				}},
			}})

			front, _ := startTestFrontend(t, t.Context(), "--no-session", "--no-tools", "--offline", "--engine", engine, "--session-dir", dir, "--model", "fixture/original")
			c := front.commands
			assertState := func(model, thinking, path, parent string) {
				t.Helper()
				state := c.CurrentModel()
				storedParent, err := workspace.ReadParentSession(c.session.Path())
				if err != nil {
					t.Fatal(err)
				}
				if state.Provider != "fixture" || state.ID != model ||
					state.Thinking != provider.ThinkingLevel(thinking) || storedParent != parent {
					t.Fatalf("state = %+v, want fixture/%s, %s, parent %q", state, model, thinking, parent)
				}
				if path != "" {
					storedParent, err := os.ReadFile(path + ".parent")
					if err != nil || string(storedParent) != parent {
						t.Fatalf("parent sidecar = %q, %v, want %q", storedParent, err, parent)
					}
				}
			}
			switchToPreferred := func() {
				t.Helper()
				front.selectModel(t, "fixture", "preferred:high")
			}

			assertState("original", "", "", "")
			if err := resources.SetUserSetting(home, "defaultModel", "fixture/original"); err != nil {
				t.Fatal(err)
			}
			assertState("original", "", "", "")
			switchToPreferred()
			front.command(t, "new", "")
			if c.session.Path() != "" {
				t.Fatalf("new in-memory session has path %q", c.session.Path())
			}
			assertState("preferred", "high", "", "")

			switchToPreferred()
			parent := filepath.Join(dir, "parent")
			front.command(t, "new", parent)
			assertState("preferred", "high", "", "")
			if got, err := os.Stat(parent); err != nil || got.IsDir() {
				t.Fatalf("slash command did not create transcript: %v, %v", got, err)
			}

			switchToPreferred()
			child, err := c.NewSession(t.Context(), parent)
			if err != nil {
				t.Fatal(err)
			}
			if child == "" || child == parent {
				t.Fatalf("child path = %q", child)
			}
			assertState("preferred", "high", child, parent)

			switchToPreferred()
			clone := front.command(t, "clone", "")
			if clone == "" || clone == child {
				t.Fatalf("clone path = %q", clone)
			}
			assertState("preferred", "high", "", "")

			if err := c.OpenSession(t.Context(), parent); err != nil {
				t.Fatal(err)
			}
			assertState("preferred", "high", "", "")
			fresh, err := c.NewSession(t.Context(), "")
			if err != nil {
				t.Fatal(err)
			}
			if fresh == "" || fresh == parent {
				t.Fatalf("new file session path = %q", fresh)
			}
			assertState("preferred", "high", "", "")
		})
	}
}

func TestNewSessionKeepsExplicitDirectModel(t *testing.T) {
	home := connectTestHome(t)
	if err := resources.SetUserSetting(home, "defaultModel", "openai/gpt-6.2-sol"); err != nil {
		t.Fatal(err)
	}
	front, _ := startTestFrontend(t, t.Context(), "--no-session", "--no-tools", "--offline", "--api", "openai-completions", "--base-url", "http://127.0.0.1:9/v1", "--model", "direct")
	front.selectModel(t, "", "selected-direct")
	front.command(t, "new", "")
	if model := front.commands.CurrentModel(); model.Provider != "custom" || model.ID != "selected-direct" {
		t.Fatalf("model: %+v", model)
	}
}
