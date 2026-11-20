package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/tsukisic/gopi/resources"
)

func TestSkillAndPromptCLIRequestsAcrossEngines(t *testing.T) {
	root := t.TempDir()
	home, cwd := filepath.Join(root, "gopi"), filepath.Join(root, "repo")
	t.Setenv("HOME", filepath.Join(root, "personal"))
	t.Setenv("GOPI_HOME", home)
	write := func(path, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	project := filepath.Join(cwd, resources.ProjectDir)
	write(filepath.Join(cwd, "AGENTS.md"), "Context marker")
	write(filepath.Join(home, "SYSTEM.md"), "Personal system marker")
	write(filepath.Join(home, "APPEND_SYSTEM.md"), "Personal append marker")
	write(filepath.Join(project, "SYSTEM.md"), "Project system marker")
	write(filepath.Join(project, "APPEND_SYSTEM.md"), "Project append marker")
	write(filepath.Join(cwd, "cli-system.txt"), "\ufeffCLI system marker")
	write(filepath.Join(cwd, "cli-append.txt"), "CLI append marker")
	write(filepath.Join(cwd, ".agents", "skills", "project", "SKILL.md"),
		"---\nname: project\ndescription: Project skill marker\n---\nProject skill body")
	write(filepath.Join(os.Getenv("HOME"), ".agents", "skills", "personal", "SKILL.md"),
		"---\nname: personal\ndescription: Personal skill marker\n---\nPersonal skill body")
	privateSkill := filepath.Join(home, "skills", "private", "SKILL.md")
	write(privateSkill, "---\nname: private\ndescription: Private skill marker\ndisable-model-invocation: true\n---\nPrivate skill body")
	write(filepath.Join(project, "prompts", "review.md"), `Review "$1".`)
	t.Chdir(cwd)
	in, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.CreateTemp(root, "cli-output")
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	type request struct {
		Messages []struct {
			Role    string
			Content json.RawMessage
		}
	}
	wire := make(chan request, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var message request
		if err := json.NewDecoder(r.Body).Decode(&message); err != nil {
			t.Errorf("decode provider request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		wire <- message
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	defer server.Close()
	for _, engine := range []string{"session", "durable"} {
		t.Run(engine, func(t *testing.T) {
			for _, tc := range []struct {
				name, input, wantInput string
				flags, want, absent    []string
			}{
				{"untrusted", "/skill:personal patch", "Personal skill body\n</skill>\n\npatch",
					[]string{"--no-approve"}, []string{"Personal system marker", "Personal append marker", "Context marker", "Personal skill marker", "<cwd>"},
					[]string{"Project system marker", "Project append marker", "Project skill marker", "Private skill marker"}},
				{"trusted", `/review "sample patch"`, `Review "sample patch".`,
					[]string{"--approve"}, []string{"Project system marker", "Project append marker", "Context marker", "Project skill marker", "Personal skill marker"},
					[]string{"Personal system marker", "Personal append marker", "Private skill marker"}},
				{"cli", "/skill:private", "Private skill body\n</skill>",
					[]string{"--approve", "-nc", "-ns", "--skill", privateSkill, "--system-prompt", "cli-system.txt", "--append-system-prompt", "cli-append.txt", "--append-system-prompt", "inline append"},
					[]string{"CLI system marker", "CLI append marker", "inline append", "<cwd>"},
					[]string{"Project system marker", "Project append marker", "Context marker", "Project skill marker", "Personal skill marker", "Private skill marker"}},
				{"no-reader", "/skill:private", "Private skill body\n</skill>", []string{"--approve", "--no-builtin-tools"},
					[]string{"Project system marker", "Context marker"}, []string{"<available_skills>"}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					base := []string{"--engine", engine, "--mode", "text", "--no-session", "--no-mcp", "--offline",
						"--api", "openai-completions", "--base-url", server.URL + "/v1", "--model", "fixture", "--api-key", "fixture"}
					if err := Run(t.Context(), append(append(base, tc.flags...), tc.input), in, out, io.Discard); err != nil {
						t.Fatal(err)
					}
					select {
					case req := <-wire:
						var system, user string
						for _, msg := range req.Messages {
							if msg.Role == "system" {
								_ = json.Unmarshal(msg.Content, &system)
							}
							if msg.Role == "user" {
								_ = json.Unmarshal(msg.Content, &user)
							}
						}
						if !strings.Contains(user, tc.wantInput) {
							t.Fatalf("user prompt = %q, want %q", user, tc.wantInput)
						}
						for _, want := range tc.want {
							if !strings.Contains(system, want) {
								t.Errorf("system prompt missing %q: %s", want, system)
							}
						}
						for _, absent := range tc.absent {
							if strings.Contains(system, absent) {
								t.Errorf("system prompt contains %q: %s", absent, system)
							}
						}
					default:
						t.Fatal("CLI made no provider request")
					}
				})
			}
		})
	}
}

func TestSkillSettingsPersistAndSeparateAutocomplete(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	home, cwd := t.TempDir(), t.TempDir()
	skillPath := filepath.Join(home, "skills", "sample.md")
	if err := os.MkdirAll(filepath.Dir(skillPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(skillPath, []byte("---\nname: sample\ndescription: Sample\n---\nRun sample"), 0o600); err != nil {
		t.Fatal(err)
	}
	commands := &commandSet{}
	commands.reload = func(_ context.Context) error {
		var err error
		commands.res, err = resources.Load(cwd, home, false)
		return err
	}
	if err := commands.reload(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := commands.SetSkillAutocomplete(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(commands.AutocompleteNames(), "skill:sample") || !slices.Contains(commands.Names(), "skill:sample") {
		t.Fatal("disabled autocomplete should keep the skill callable")
	}
	if _, ok := commands.ExpandPromptInput("/skill:sample"); !ok {
		t.Fatal("typing the skill command should still expand")
	}
	skills := commands.SkillConfig()
	if len(skills) != 1 || !skills[0].Enabled || skills[0].Name != "sample" || skills[0].Path != skillPath {
		t.Fatalf("unexpected skill catalog: %+v", skills)
	}
	if err := commands.SetSkillEnabled(t.Context(), skills[0], false); err != nil {
		t.Fatal(err)
	}
	if _, ok := commands.ExpandPromptInput("/skill:sample"); ok || slices.Contains(commands.Names(), "skill:sample") || len(commands.res.Skills) != 0 {
		t.Fatal("disabled skill was still loaded")
	}
	if err := commands.SetSkillEnabled(t.Context(), commands.SkillConfig()[0], true); err != nil {
		t.Fatal(err)
	}
	if _, ok := commands.ExpandPromptInput("/skill:sample"); !ok {
		t.Fatal("re-enabled skill did not load")
	}
	catalog, err := resources.Load(cwd, home, false)
	if err != nil || catalog.SkillCommandsEnabled() || len(catalog.Skills) != 1 {
		t.Fatalf("fresh resource snapshot does not reflect both saved settings: %+v, %v", catalog, err)
	}
}
