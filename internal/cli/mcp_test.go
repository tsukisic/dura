package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/tsukisic/gopi/resources"
)

func TestMCPShellAndSlashShareConfiguration(t *testing.T) {
	ctx := context.Background()
	cwd, home := t.TempDir(), t.TempDir()
	out := new(bytes.Buffer)
	handled, err := mcpCommand(ctx, []string{"mcp", "add", "demo", "--env", "VARIABLE=value", "--", "unknown-command", "--literal"}, cwd, home, out)
	if err != nil || !handled {
		t.Fatalf("add handled = %v, %v", handled, err)
	}
	reloaded := 0
	reload := func(context.Context) error {
		reloaded++
		return nil
	}
	if err := mcpSlash(ctx, `add -l demo --cwd "./some path" -- local-command "quoted arg" ""`, cwd, home, false, out, reload); err != nil {
		t.Fatal(err)
	}
	if reloaded != 0 {
		t.Fatal("untrusted project edit reloaded the active catalog")
	}
	if err := resources.SetTrust(cwd, home, true); err != nil {
		t.Fatal(err)
	}
	if err := mcpSlash(ctx, "list --local", cwd, home, false, io.Discard, reload); !errors.Is(err, resources.ErrUntrusted) {
		t.Fatalf("active session denial after saving trust: %v", err)
	}
	if err := mcpSlash(ctx, "disable -l demo", cwd, home, true, out, reload); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := mcpSlash(ctx, "list --json", cwd, home, true, out, reload); err != nil {
		t.Fatal(err)
	}
	if reloaded != 1 {
		t.Fatalf("slash edits reloaded %d times", reloaded)
	}
	raw, err := os.ReadFile(filepath.Join(cwd, resources.ProjectDir, "mcp.json"))
	if err != nil {
		t.Fatal(err)
	}
	var config struct {
		Servers map[string]struct {
			Args    []string
			CWD     string
			Enabled bool
		} `json:"mcpServers"`
	}
	if err := json.Unmarshal(raw, &config); err != nil {
		t.Fatal(err)
	}
	entry := config.Servers["demo"]
	if entry.Enabled || entry.CWD != "./some path" || !reflect.DeepEqual(entry.Args, []string{"quoted arg", ""}) {
		t.Fatalf("slash wrote surprising settings: %+v", entry)
	}
	if !bytes.Contains(out.Bytes(), []byte(`"state": "disabled"`)) {
		t.Fatalf("list output = %s", out)
	}
	if err := mcpSlash(ctx, `add broken -- "unclosed`, cwd, home, true, out, reload); err == nil {
		t.Fatal("malformed quoted argument was accepted")
	}
}

func TestMCPTrustAndStdioLoginDiagnostics(t *testing.T) {
	ctx := t.Context()
	cwd, home := t.TempDir(), t.TempDir()
	out := new(bytes.Buffer)
	for _, args := range [][]string{
		{"mcp", "add", "demo", "--local", "--", "missing-local-command"},
		{"mcp", "add", "demo", "--", "missing-user-command"},
	} {
		if _, err := mcpCommand(ctx, args, cwd, home, out); err != nil {
			t.Fatal(err)
		}
	}
	out.Reset()
	if _, err := mcpCommand(ctx, []string{"mcp", "list", "--local"}, cwd, home, out); !errors.Is(err, resources.ErrUntrusted) || !strings.Contains(err.Error(), "gopi --trust yes") {
		t.Fatalf("list --local = %q, %v", out.String(), err)
	}
	out.Reset()
	if _, err := mcpCommand(ctx, []string{"mcp", "login", "demo"}, cwd, home, out); err == nil || !strings.Contains(err.Error(), "uses stdio") || out.Len() != 0 {
		t.Fatalf("login stdio = %q, %v", out.String(), err)
	}
}
