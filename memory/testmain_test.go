package memory

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

type sliceSummaryReader []Summary

func (s sliceSummaryReader) ReadSummaries(context.Context) ([]Summary, error) {
	return s, nil
}

// TestMain isolates all memory package tests away from any real user data
// directories (~/.agents/memory, ~/Library/Application Support/dura, Control).
func TestMain(m *testing.M) {
	if existing := os.Getenv("DURA_TEST_ISOLATED_HOME"); existing != "" {
		if _, statErr := os.Stat(existing); statErr == nil {
			_ = os.Setenv("HOME", filepath.Join(existing, "home"))
			_ = os.Setenv("DURA_DATA_DIR", filepath.Join(existing, "data"))
			_ = os.Setenv("DURA_MEMORY_DIR", filepath.Join(existing, "memory"))
			_ = os.Setenv("CONTROL_DATA_DIR", filepath.Join(existing, "control-data"))
			_ = os.Setenv("CONTROL_MEMORY_DIR", filepath.Join(existing, "control-memory"))
			_ = os.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "1")
			os.Exit(m.Run())
		}
	}
	tmp, err := os.MkdirTemp("", "dura-memory-test-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create temp root: %v\n", err)
		os.Exit(1)
	}
	dataDir := filepath.Join(tmp, "data")
	memDir := filepath.Join(tmp, "memory")
	_ = os.MkdirAll(dataDir, 0o700)
	_ = os.MkdirAll(memDir, 0o700)
	homeDir := filepath.Join(tmp, "home")
	_ = os.MkdirAll(homeDir, 0o700)
	_ = os.Setenv("DURA_TEST_ISOLATED_HOME", tmp)
	_ = os.Setenv("HOME", homeDir)
	_ = os.Setenv("DURA_DATA_DIR", dataDir)
	_ = os.Setenv("DURA_MEMORY_DIR", memDir)
	_ = os.Setenv("CONTROL_DATA_DIR", filepath.Join(tmp, "control-data"))
	_ = os.Setenv("CONTROL_MEMORY_DIR", filepath.Join(tmp, "control-memory"))
	_ = os.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "1")
	for _, hostGateEnv := range []string{
		"DURA_MEMORY_DISABLED",
		"DURA_MEMORY_DISABLE",
		"DURA_MEM_WORKER",
		"CODEX_SUBAGENT",
		"DURA_SUBAGENT",
		"PI_SUBAGENT",
		"T3CODE_THREAD_ID",
		"ANTIGRAVITY_CONVERSATION_ID",
		"ANTIGRAVITY_ROOT_CONVERSATION_ID",
	} {
		_ = os.Unsetenv(hostGateEnv)
	}
	code := m.Run()
	_ = os.RemoveAll(tmp)
	os.Exit(code)
}
