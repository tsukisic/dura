package cli

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
)

func runVersionCommand(t *testing.T, execName string, args ...string) string {
	t.Helper()
	out, err := os.CreateTemp(t.TempDir(), "version-*")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := out.Close(); closeErr != nil {
			t.Errorf("close version output: %v", closeErr)
		}
	}()
	if err := RunExecutable(context.Background(), execName, args, nil, out, &bytes.Buffer{}); err != nil {
		t.Fatalf("%s %v: %v", execName, args, err)
	}
	data, err := os.ReadFile(out.Name())
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(data))
}

func TestVersionCommandsUseUnifiedBuildVersion(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("DURA_HOME", home)
	t.Setenv("DURA_DATA_DIR", t.TempDir())
	t.Setenv("DURA_MEMORY_DIR", t.TempDir())
	t.Setenv("DURA_BASE_URL", "")

	version := duraBuildVersion()
	for _, tc := range []struct {
		execName string
		args     []string
		want     string
	}{
		{execName: "dura", args: []string{"--version"}, want: "dura " + version},
		{execName: "dura-acp", args: []string{"--version"}, want: "dura-acp " + version},
		{execName: "durad", args: []string{"--version"}, want: "durad " + version},
	} {
		got := runVersionCommand(t, tc.execName, tc.args...)
		if got != tc.want {
			t.Fatalf("%s --version = %q, want %q", tc.execName, got, tc.want)
		}
		if strings.Contains(got, "(devel)") {
			t.Fatalf("%s --version leaked Go pseudo-version marker: %q", tc.execName, got)
		}
	}
}
