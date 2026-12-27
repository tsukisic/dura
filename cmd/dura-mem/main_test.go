package main

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/internal/duraenv"
	"github.com/tsukisic/dura/memory"
)

func TestRunVersionAndHelp(t *testing.T) {
	for _, args := range [][]string{{"--version"}, {"-v"}} {
		var out, stderr bytes.Buffer
		if err := run(context.Background(), args, nil, &out, &stderr); err != nil {
			t.Fatalf("run %v: %v", args, err)
		}
		if got, want := strings.TrimSpace(out.String()), "dura-mem "+duraenv.BuildVersion(); got != want {
			t.Fatalf("run %v = %q, want %q", args, got, want)
		}
	}
	for _, args := range [][]string{{"-h"}, {"--help"}, {"help"}} {
		var out, stderr bytes.Buffer
		if err := run(context.Background(), args, nil, &out, &stderr); err != nil {
			t.Fatalf("run %v: %v", args, err)
		}
		if !strings.Contains(out.String(), "usage: dura-mem") {
			t.Fatalf("run %v help = %q", args, out.String())
		}
	}
	var out, stderr bytes.Buffer
	if err := run(context.Background(), nil, nil, &out, &stderr); err == nil {
		t.Fatal("no arguments should fail")
	}
	if !strings.Contains(stderr.String(), "usage: dura-mem") {
		t.Fatalf("no-arg stderr = %q", stderr.String())
	}
}

func TestRunDispatchMemoryHookAndMCP(t *testing.T) {
	root := t.TempDir()
	memDir := filepath.Join(root, "memory")
	t.Setenv("HOME", root)
	t.Setenv("DURA_HOME", filepath.Join(root, "home"))
	t.Setenv("DURA_DATA_DIR", filepath.Join(root, "data"))
	t.Setenv("DURA_MEMORY_DIR", memDir)

	runCLI := func(in string, args ...string) string {
		t.Helper()
		var out, stderr bytes.Buffer
		if err := run(context.Background(), args, strings.NewReader(in), &out, &stderr); err != nil {
			t.Fatalf("dura-mem %v: %v (stderr=%s)", args, err, stderr.String())
		}
		return out.String()
	}

	// Direct memory subcommand dispatch.
	addOut := runCLI("", "add", "--text", "dura-mem-dispatch-token 直接子命令", "--scope", "global")
	var added memory.MemoryAddResult
	if err := json.Unmarshal([]byte(addOut), &added); err != nil || added.ID == "" {
		t.Fatalf("direct add = %q, %v", addOut, err)
	}
	// Explicit `memory` prefix dispatch.
	recallOut := runCLI("", "memory", "recall", "--query", "dura-mem-dispatch-token", "--scope", "global")
	if !strings.Contains(recallOut, "dura-mem-dispatch-token") {
		t.Fatalf("memory recall = %q", recallOut)
	}

	// Hook dispatch: no args prints hook usage (fail-open) rather than memory CLI usage.
	hookOut := runCLI("", "hook")
	if !strings.Contains(hookOut, "usage: dura hook") {
		t.Fatalf("hook usage = %q", hookOut)
	}
	// MCP dispatch: --help is handled by RunMCPCommand.
	mcpOut := runCLI("", "mcp", "--help")
	if !strings.Contains(mcpOut, "usage: dura mcp") {
		t.Fatalf("mcp help = %q", mcpOut)
	}
}

func TestRunUnknownSubcommandSurfacesMemoryCLIError(t *testing.T) {
	root := t.TempDir()
	t.Setenv("HOME", root)
	t.Setenv("DURA_HOME", filepath.Join(root, "home"))
	t.Setenv("DURA_DATA_DIR", filepath.Join(root, "data"))
	t.Setenv("DURA_MEMORY_DIR", filepath.Join(root, "memory"))
	var out, stderr bytes.Buffer
	err := run(context.Background(), []string{"definitely-not-a-command"}, nil, &out, &stderr)
	if err == nil || !strings.Contains(err.Error(), "未知的 memory 子命令") {
		t.Fatalf("unknown subcommand error = %v", err)
	}
}
