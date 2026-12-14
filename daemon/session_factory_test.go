package daemon_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/daemon"
)

func TestBuildToolCatalogTempJournalErrorPropagates(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	workDir := t.TempDir()
	badTmp := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(badTmp, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", badTmp)

	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		Provider:           dirTestProvider{},
		Model:              "test-model",
		HomeDir:            t.TempDir(),
		DefaultSandboxMode: "danger-full-access",
	})
	_, closer, err := factory.BuildToolCatalog(context.Background(), daemon.SessionOpenParams{
		SessionID:  "s-fp-err",
		CWD:        workDir,
		JournalDir: filepath.Join(workDir, "journal"),
		ExecMode:   "danger-full-access",
		Model:      "test-model",
	})
	if closer != nil {
		_ = closer()
	}
	if err == nil {
		t.Fatalf("expected BuildToolCatalog to fail when temp fingerprint journal cannot be created")
	}
	if !strings.Contains(err.Error(), "temp fingerprint journal") {
		t.Fatalf("unexpected error: %v", err)
	}
}

type factoryTestStubRunner struct {
	policy codingtools.NormalizedSandboxPolicy
}

func (r factoryTestStubRunner) Kind() string                                { return "stub" }
func (r factoryTestStubRunner) Policy() codingtools.NormalizedSandboxPolicy { return r.policy }
func (r factoryTestStubRunner) Close() error                                { return nil }
func (r factoryTestStubRunner) Run(_ context.Context, _, _ string, _ time.Duration, _ func(string)) (codingtools.CommandResult, error) {
	return codingtools.CommandResult{}, nil
}

func TestStandardSessionFactoryProtectsExplicitHomeAndDataDirOverrides(t *testing.T) {
	// Point env vars at a completely different location than Config.HomeDir / Config.DataDir.
	envHome := t.TempDir()
	t.Setenv("HOME", envHome)
	t.Setenv("DURA_HOME", filepath.Join(envHome, ".dura-env"))
	t.Setenv("DURA_DATA_DIR", filepath.Join(envHome, "data-env"))

	overrideHome := t.TempDir()
	overrideData := t.TempDir()
	outsideDir := t.TempDir()
	workDir := t.TempDir()

	modelsFile := filepath.Join(overrideHome, "models.json")
	sessionsFile := filepath.Join(overrideHome, "sessions", "s1.sqlite")
	journalsFile := filepath.Join(overrideHome, "journals", "j1.log")
	settingsFile := filepath.Join(overrideHome, "settings.json")
	daemonDB := filepath.Join(overrideData, "daemon.db")
	outsideDoc := filepath.Join(outsideDir, "guide.txt")

	for p, content := range map[string]string{
		modelsFile:   `{"apiKey":"OVERRIDE_MODELS_SECRET"}`,
		sessionsFile: "OVERRIDE_SESSION_SECRET",
		journalsFile: "OVERRIDE_JOURNAL_SECRET",
		settingsFile: `{"theme":"OVERRIDE_SETTINGS_OK"}`,
		daemonDB:     "OVERRIDE_DAEMON_DB_SECRET",
		outsideDoc:   "OUTSIDE_GUIDE_OK",
	} {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		Provider: dirTestProvider{},
		Model:    "test-model",
		HomeDir:  overrideHome,
		DataDir:  overrideData,
		SandboxRunnerFactory: func(p codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return factoryTestStubRunner{policy: p}, nil
		},
	})

	for _, mode := range []string{"read-only", "workspace-write"} {
		t.Run(mode, func(t *testing.T) {
			tools, closer, err := factory.BuildToolCatalog(t.Context(), daemon.SessionOpenParams{
				SessionID: "override-protect-" + mode,
				CWD:       workDir,
				ExecMode:  mode,
				Model:     "test-model",
			})
			if err != nil {
				t.Fatalf("BuildToolCatalog(%s): %v", mode, err)
			}
			defer func() {
				if closer != nil {
					if closeErr := closer(); closeErr != nil {
						t.Errorf("close catalog: %v", closeErr)
					}
				}
			}()

			byName := make(map[string]agent.Tool, len(tools))
			for _, tl := range tools {
				byName[tl.Spec().Name] = tl
			}
			readTool := byName["read"]
			if readTool == nil {
				t.Fatalf("missing read tool in mode %s", mode)
			}

			for _, blocked := range []string{modelsFile, sessionsFile, journalsFile, daemonDB} {
				raw, _ := json.Marshal(map[string]string{"path": blocked})
				if _, err := readTool.Execute(t.Context(), raw, nil); !errors.Is(err, codingtools.ErrSandboxPolicyDenied) {
					t.Errorf("%s read(%q) err = %v, want ErrSandboxPolicyDenied", mode, blocked, err)
				}
			}

			for _, allowed := range []struct {
				path string
				want string
			}{
				{settingsFile, "OVERRIDE_SETTINGS_OK"},
				{outsideDoc, "OUTSIDE_GUIDE_OK"},
			} {
				raw, _ := json.Marshal(map[string]string{"path": allowed.path})
				blocks, err := readTool.Execute(t.Context(), raw, nil)
				if err != nil {
					t.Fatalf("%s read(%q) unexpected error: %v", mode, allowed.path, err)
				}
				if len(blocks) == 0 || !strings.Contains(blocks[0].Text, allowed.want) {
					t.Fatalf("%s read(%q) = %+v, want %q", mode, allowed.path, blocks, allowed.want)
				}
			}
		})
	}
}
