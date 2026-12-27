// Package archguard enforces Dura's compile-time dependency boundaries.
package archguard

import (
	"bytes"
	"encoding/json"
	"io"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

const modulePath = "github.com/tsukisic/dura"

type packageInfo struct {
	ImportPath   string
	Deps         []string
	TestImports  []string
	XTestImports []string
	Standard     bool
}

func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Dir(filepath.Dir(filepath.Dir(file)))
}

func loadPackages(t *testing.T, root string, targets []string) map[string]packageInfo {
	t.Helper()
	args := append([]string{"list", "-json", "-deps"}, targets...)
	cmd := exec.CommandContext(t.Context(), "go", args...)
	cmd.Dir = root
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("go %s failed: %v\n%s", strings.Join(args, " "), err, stderr.String())
	}
	pkgs := make(map[string]packageInfo)
	dec := json.NewDecoder(&stdout)
	for {
		var info packageInfo
		if err := dec.Decode(&info); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("decode go list JSON: %v", err)
		}
		if info.ImportPath != "" {
			pkgs[info.ImportPath] = info
		}
	}
	return pkgs
}

func targetPath(target string) string {
	if target == "modernc.org/sqlite" {
		return target
	}
	return modulePath + strings.TrimPrefix(target, ".")
}

func packageFor(t *testing.T, pkgs map[string]packageInfo, target string) packageInfo {
	t.Helper()
	p, ok := pkgs[targetPath(target)]
	if !ok {
		t.Fatalf("go list output missing target %s (%s)", target, targetPath(target))
	}
	return p
}

func durablePkg(dep, name string) bool {
	full := modulePath + "/" + name
	return dep == full || strings.HasPrefix(dep, full+"/")
}

func isStdlib(pkgs map[string]packageInfo, dep string) bool {
	if info, ok := pkgs[dep]; ok {
		return info.Standard
	}
	return false
}

func isModulePkg(dep string) bool {
	return dep == modulePath || strings.HasPrefix(dep, modulePath+"/")
}

func isThirdParty(pkgs map[string]packageInfo, dep string) bool {
	return !isStdlib(pkgs, dep) && !isModulePkg(dep)
}

func charmTUI(dep string) bool {
	return strings.Contains(dep, "charmbracelet") || strings.Contains(dep, "bubbletea")
}

func forbiddenDura(dep string, names ...string) string {
	for _, name := range names {
		if durablePkg(dep, name) {
			return "dura/" + name
		}
	}
	return ""
}

func assertNoForbidden(t *testing.T, pkgs map[string]packageInfo, target string, deps []string, what string, forbidden func(string) string) {
	t.Helper()
	for _, dep := range deps {
		if reason := forbidden(dep); reason != "" {
			t.Errorf("%s %s dependency %q is forbidden (%s)", target, what, dep, reason)
		}
	}
}

// assertTestClosureNoForbidden checks the transitive test dependency graph
// (`go list -test -deps`) so test-only imports cannot indirectly pull a
// forbidden package into a guarded boundary.
func assertTestClosureNoForbidden(t *testing.T, root, target, what string, forbidden func(string) string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "go", "list", "-test", "-json", "-deps", target)
	cmd.Dir = root
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("go list -test -json -deps %s failed: %v\n%s", target, err, stderr.String())
	}
	dec := json.NewDecoder(&stdout)
	for {
		var info packageInfo
		if err := dec.Decode(&info); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("decode go list -test JSON: %v", err)
		}
		if info.ImportPath == "" {
			continue
		}
		if reason := forbidden(info.ImportPath); reason != "" {
			t.Errorf("%s %s package %q is forbidden (%s)", target, what, info.ImportPath, reason)
		}
		for _, dep := range info.Deps {
			if reason := forbidden(dep); reason != "" {
				t.Errorf("%s %s transitive dependency %q from %q is forbidden (%s)", target, what, dep, info.ImportPath, reason)
			}
		}
	}
}

func sqliteClosure(pkgs map[string]packageInfo) map[string]bool {
	closure := make(map[string]bool)
	p, ok := pkgs["modernc.org/sqlite"]
	if !ok {
		panic("go list output missing modernc.org/sqlite")
	}
	closure["modernc.org/sqlite"] = true
	for _, dep := range p.Deps {
		closure[dep] = true
	}
	return closure
}

func TestArchitectureDependencyBoundaries(t *testing.T) {
	root := repoRoot(t)
	targets := []string{
		"./agent", "./provider", "./durable", "./durablesession", "./filejournal", "./transcript", "./sdk",
		"./sdk/durabletool",
		"./daemon", "./acp", "./internal/toolruntime",
		"./memory",
		"./cmd/dura-acp", "./cmd/dura-mem", "./cmd/durad",
		"modernc.org/sqlite",
	}
	pkgs := loadPackages(t, root, targets)
	sqliteDeps := sqliteClosure(pkgs)

	t.Run("core", func(t *testing.T) {
		coreForbidden := func(dep string) string {
			if reason := forbiddenDura(dep, "memory", "daemon", "acp", "tui", "codingtools", "internal/procmanager", "internal/tui", "internal/cli"); reason != "" {
				return reason
			}
			if charmTUI(dep) {
				return "TUI library"
			}
			return ""
		}
		for _, target := range []string{"./agent", "./provider", "./durable", "./durablesession", "./filejournal", "./transcript", "./sdk", "./sdk/durabletool"} {
			p := packageFor(t, pkgs, target)
			assertNoForbidden(t, pkgs, target, p.Deps, "production", coreForbidden)
		}
	})

	t.Run("runtime_daemon", func(t *testing.T) {
		runtimeForbidden := func(dep string) string {
			if reason := forbiddenDura(dep, "memory", "tui", "internal/tui"); reason != "" {
				return reason
			}
			if charmTUI(dep) {
				return "TUI library"
			}
			return ""
		}
		for _, target := range []string{"./daemon", "./acp", "./internal/toolruntime"} {
			p := packageFor(t, pkgs, target)
			assertNoForbidden(t, pkgs, target, p.Deps, "production", runtimeForbidden)
		}
	})

	t.Run("acp", func(t *testing.T) {
		p := packageFor(t, pkgs, "./acp")
		codingtoolsForbidden := func(dep string) string {
			if durablePkg(dep, "codingtools") {
				return "codingtools is forbidden in ACP"
			}
			return ""
		}
		assertNoForbidden(t, pkgs, "./acp", p.Deps, "production", codingtoolsForbidden)
		assertNoForbidden(t, pkgs, "./acp", p.TestImports, "TestImports", codingtoolsForbidden)
		assertNoForbidden(t, pkgs, "./acp", p.XTestImports, "XTestImports", codingtoolsForbidden)
		assertTestClosureNoForbidden(t, root, "./acp", "test", codingtoolsForbidden)
		if runtime.GOOS != "windows" {
			assertNoForbidden(t, pkgs, "./acp", p.Deps, "production", func(dep string) string {
				if isThirdParty(pkgs, dep) {
					return "non-stdlib/non-module third-party dependency"
				}
				return ""
			})
		}
	})

	t.Run("memory", func(t *testing.T) {
		p := packageFor(t, pkgs, "./memory")
		memoryForbidden := func(dep string) string {
			if isModulePkg(dep) && dep != modulePath+"/memory" {
				return "memory may only depend on github.com/tsukisic/dura/memory"
			}
			return ""
		}
		assertNoForbidden(t, pkgs, "./memory", p.Deps, "production", memoryForbidden)
		assertNoForbidden(t, pkgs, "./memory", p.TestImports, "TestImports", memoryForbidden)
		assertNoForbidden(t, pkgs, "./memory", p.XTestImports, "XTestImports", memoryForbidden)
		assertNoForbidden(t, pkgs, "./memory", p.Deps, "production external", func(dep string) string {
			if isThirdParty(pkgs, dep) && !sqliteDeps[dep] {
				return "outside modernc.org/sqlite closure"
			}
			return ""
		})
	})

	t.Run("cmd_dura_acp", func(t *testing.T) {
		p := packageFor(t, pkgs, "./cmd/dura-acp")
		allowedModuleDeps := map[string]bool{
			modulePath + "/cmd/dura-acp":      true,
			modulePath + "/internal/acpproxy": true,
			modulePath + "/internal/duraenv":  true,
		}
		assertNoForbidden(t, pkgs, "./cmd/dura-acp", p.Deps, "production", func(dep string) string {
			if isThirdParty(pkgs, dep) {
				return "non-stdlib/non-module third-party dependency"
			}
			if isModulePkg(dep) && !allowedModuleDeps[dep] {
				return "outside cmd/dura-acp whitelist (cmd/dura-acp, internal/acpproxy, internal/duraenv)"
			}
			return ""
		})
	})

	t.Run("cmd_dura_mem", func(t *testing.T) {
		p := packageFor(t, pkgs, "./cmd/dura-mem")
		assertNoForbidden(t, pkgs, "./cmd/dura-mem", p.Deps, "production", func(dep string) string {
			if reason := forbiddenDura(dep, "daemon", "acp", "tui", "internal/tui", "codingtools", "durablesession", "durable", "agent", "provider", "orchestrate", "internal/memoryhost"); reason != "" {
				return reason
			}
			if isThirdParty(pkgs, dep) && !sqliteDeps[dep] {
				return "outside modernc.org/sqlite closure"
			}
			return ""
		})
	})

	t.Run("cmd_durad", func(t *testing.T) {
		p := packageFor(t, pkgs, "./cmd/durad")
		assertNoForbidden(t, pkgs, "./cmd/durad", p.Deps, "production", func(dep string) string {
			if reason := forbiddenDura(dep, "tui", "internal/tui"); reason != "" {
				return reason
			}
			if charmTUI(dep) {
				return "TUI library"
			}
			return ""
		})
	})
}
