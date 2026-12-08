package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDuraMemoryWatchInboxHookMCPCLIDispatch(t *testing.T) {
	ctx := context.Background()
	t.Setenv("HOME", t.TempDir())
	dataDir := filepath.Join(t.TempDir(), "dura-data")
	memDir := filepath.Join(t.TempDir(), "dura-memory")
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", memDir)

	runCmd := func(execName string, args []string, stdinText string) (string, string, error) {
		t.Helper()
		inFile, err := os.CreateTemp(t.TempDir(), "stdin-*")
		if err != nil {
			t.Fatal(err)
		}
		if stdinText != "" {
			if _, err := inFile.WriteString(stdinText); err != nil {
				t.Fatal(err)
			}
			if _, err := inFile.Seek(0, 0); err != nil {
				t.Fatal(err)
			}
		}
		defer inFile.Close()

		outFile, err := os.CreateTemp(t.TempDir(), "stdout-*")
		if err != nil {
			t.Fatal(err)
		}
		defer outFile.Close()

		var stderr bytes.Buffer
		runErr := RunExecutable(ctx, execName, args, inFile, outFile, &stderr)
		outBytes, err := os.ReadFile(outFile.Name())
		if err != nil {
			t.Fatal(err)
		}
		return string(outBytes), stderr.String(), runErr
	}

	// 1. `dura memory add` + `dura memory context`
	stdout, _, err := runCmd("dura", []string{"memory", "add", "CLI dispatch smoke test", "--scope", "global", "--kind", "fact"}, "")
	if err != nil {
		t.Fatalf("dura memory add failed: %v", err)
	}
	if !strings.Contains(stdout, `"scope": "global"`) {
		t.Fatalf("unexpected memory add output: %s", stdout)
	}
	stdout, _, err = runCmd("dura", []string{"memory", "context", "--scope", "global"}, "")
	if err != nil || !strings.Contains(stdout, `"scope": "global"`) {
		t.Fatalf("dura memory context failed: err=%v out=%s", err, stdout)
	}

	// 2. `dura watch add` + `dura watch list`
	stdout, _, err = runCmd("dura", []string{"watch", "add", "--scope", "global", "--kind", "inbox", "--condition", "CLI watch smoke"}, "")
	if err != nil || !strings.Contains(stdout, `"kind": "inbox"`) {
		t.Fatalf("dura watch add failed: err=%v out=%s", err, stdout)
	}
	stdout, _, err = runCmd("dura", []string{"watch", "list"}, "")
	if err != nil || !strings.Contains(stdout, "CLI watch smoke") {
		t.Fatalf("dura watch list failed: err=%v out=%s", err, stdout)
	}

	// 3. `dura inbox push` + `dura inbox list`
	stdout, _, err = runCmd("dura", []string{"inbox", "push", "--title", "CLI inbox smoke", "--body", "hello", "--scope", "global"}, "")
	if err != nil || !strings.Contains(stdout, "CLI inbox smoke") {
		t.Fatalf("dura inbox push failed: err=%v out=%s", err, stdout)
	}
	stdout, _, err = runCmd("dura", []string{"inbox", "list"}, "")
	if err != nil || !strings.Contains(stdout, "CLI inbox smoke") {
		t.Fatalf("dura inbox list failed: err=%v out=%s", err, stdout)
	}

	// 4. `dura hook` fail-open `{}` + exit 0 on malformed stdin or unknown event.
	stdout, _, err = runCmd("dura", []string{"hook", "dura", "post-tool"}, "not-json")
	if err != nil || strings.TrimSpace(stdout) != "{}" {
		t.Fatalf("expected fail-open {} + nil err, got err=%v out=%q", err, stdout)
	}
	stdout, _, err = runCmd("dura", []string{"hook", "codex", "session-start", "--route-topics"}, `{"session_id":"s-cli","cwd":"`+t.TempDir()+`"}`)
	if err != nil || !json.Valid([]byte(stdout)) {
		t.Fatalf("dura hook codex session-start failed: err=%v out=%q", err, stdout)
	}

	// 5. `dura mcp` exposes all 6 identical memory tools over JSON-RPC stdio.
	mcpReq := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}` + "\n" +
		`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}` + "\n"
	stdout, _, err = runCmd("dura", []string{"mcp"}, mcpReq)
	if err != nil {
		t.Fatalf("dura mcp failed: %v", err)
	}
	for _, toolName := range []string{"memory_add", "memory_context", "memory_recall", "memory_trace", "watch_manage", "inbox_manage"} {
		if !strings.Contains(stdout, `"`+toolName+`"`) {
			t.Fatalf("dura mcp tools/list missing %q: %s", toolName, stdout)
		}
	}

	// 6. `dura memory migrate-control-db` migrates our isolated DB to a new path.
	migratedDB := filepath.Join(t.TempDir(), "migrated.db")
	stdout, _, err = runCmd("gopi", []string{"memory", "migrate-control-db", "--from", filepath.Join(dataDir, "memory.db"), "--to", migratedDB}, "")
	if err != nil || !strings.Contains(stdout, `"integrityOK": true`) {
		t.Fatalf("dura memory migrate-control-db failed: err=%v out=%s", err, stdout)
	}
	if _, err := os.Stat(migratedDB); err != nil {
		t.Fatalf("expected migrated DB to exist: %v", err)
	}
}
