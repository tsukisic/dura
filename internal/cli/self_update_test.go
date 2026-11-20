package cli

import (
	"archive/zip"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestUpdateGoInstall(t *testing.T) {
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.Mkdir(bin, 0700); err != nil {
		t.Fatal(err)
	}
	var fail atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			http.Error(w, "private proxy response", http.StatusBadGateway)
			return
		}
		prefix := "/" + gopiModule + "/@v/"
		versionExt := strings.TrimPrefix(r.URL.Path, prefix)
		index := strings.LastIndexByte(versionExt, '.')
		var version, ext string
		if index >= 0 {
			version, ext = versionExt[:index], versionExt[index+1:]
		}
		switch {
		case r.URL.Path == prefix+"list":
			fmt.Fprintln(w, "v1.0.0\nv1.1.0")
		case strings.HasPrefix(r.URL.Path, prefix) && ext == "info":
			fmt.Fprintf(w, `{"Version":%q,"Time":"2026-01-01T00:00:00Z"}`, version)
		case strings.HasPrefix(r.URL.Path, prefix) && ext == "mod":
			fmt.Fprintln(w, "module "+gopiModule+"\ngo 1.22")
		case strings.HasPrefix(r.URL.Path, prefix) && ext == "zip":
			archive := zip.NewWriter(w)
			dir := gopiModule + "@" + version + "/"
			for name, data := range map[string]string{
				"go.mod":           "module " + gopiModule + "\ngo 1.22\n",
				"cmd/gopi/main.go": fmt.Sprintf("package main\nimport \"fmt\"\nfunc main() {fmt.Println(%q)}\n", version),
			} {
				entry, err := archive.Create(dir + name)
				if err != nil {
					t.Error(err)
					return
				}
				if _, err := fmt.Fprint(entry, data); err != nil {
					t.Error(err)
					return
				}
			}
			if err := archive.Close(); err != nil {
				t.Error(err)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer proxy.Close()
	t.Setenv("GOPROXY", proxy.URL)
	t.Setenv("GONOPROXY", "none")
	t.Setenv("GOSUMDB", "off")
	t.Setenv("GOPRIVATE", "")
	t.Setenv("GOINSECURE", "")
	modCache := filepath.Join(root, "mod")
	t.Setenv("GOMODCACHE", modCache)
	t.Cleanup(func() {
		clean := exec.Command("go", "clean", "-modcache")
		clean.Dir = root
		clean.Env = append(clean.Environ(), "GOMODCACHE="+modCache)
		if err := clean.Run(); err != nil {
			t.Error(err)
		}
	})
	t.Setenv("GOBIN", bin)
	t.Setenv("GOWORK", "off")
	t.Setenv("GOFLAGS", "")
	cmd := exec.Command("go", "install", gopiCommand+"@v1.0.0")
	cmd.Dir = root
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("install fixture: %v\n%s", err, output)
	}
	executable := filepath.Join(bin, "gopi")
	link := filepath.Join(root, "renamed")
	if err := os.Symlink(executable, link); err != nil {
		t.Fatal(err)
	}
	runFixture := func(want string) {
		t.Helper()
		if output, err := exec.Command(link).Output(); err != nil || strings.TrimSpace(string(output)) != want {
			t.Fatalf("fixture output %q, error %v, want %q", output, err, want)
		}
	}
	runFixture("v1.0.0")
	ctx := context.Background()
	got, err := updateGoInstall(ctx, link, "v1.0.0", false)
	if err != nil || !strings.Contains(got, "v1.0.0 → v1.1.0") {
		t.Fatalf("update got %q, %v", got, err)
	}
	runFixture("v1.1.0")
	before, err := os.Stat(executable)
	if err != nil {
		t.Fatal(err)
	}
	got, err = updateGoInstall(ctx, link, "v1.1.0", false)
	after, statErr := os.Stat(executable)
	if err != nil || statErr != nil || !strings.Contains(got, "already up to date") || !os.SameFile(before, after) {
		t.Fatalf("up to date got %q, %v, stat %v", got, err, statErr)
	}
	got, err = updateGoInstall(ctx, link, "v1.1.0", true)
	after, statErr = os.Stat(executable)
	if err != nil || statErr != nil || !strings.Contains(got, "Reinstalled") || os.SameFile(before, after) {
		t.Fatalf("reinstall got %q, %v, stat %v", got, err, statErr)
	}
	fail.Store(true)
	t.Setenv("GOMODCACHE", filepath.Join(root, "empty-mod"))
	if _, err := updateGoInstall(ctx, link, "v1.1.0", false); err == nil || strings.Contains(err.Error(), "private proxy response") {
		t.Fatalf("failed update got %v", err)
	}
	runFixture("v1.1.0")
}
