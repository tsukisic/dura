package codingtools

import (
	"context"
	"os/exec"
	"path/filepath"
	"strings"
)

// resolveSandboxWorkDir confines cwd to root and returns the directory a
// sandboxed or fallback command runs in. An empty cwd uses root itself.
func resolveSandboxWorkDir(root, cwd string) (string, error) {
	workDir := root
	if strings.TrimSpace(cwd) != "" {
		rel, err := ConfineRelativePath(root, cwd)
		if err != nil {
			return "", err
		}
		if rel != "." {
			workDir = filepath.Join(root, rel)
		}
	}
	return workDir, nil
}

// prepareFallbackHostCommand builds the unsandboxed fallback command used on
// platforms without an OS sandbox implementation: cwd is confined to root and
// non-interactive Git/SSH environment defaults are injected.
func prepareFallbackHostCommand(ctx context.Context, root, cwd, command string) (*exec.Cmd, error) {
	workDir, err := resolveSandboxWorkDir(root, cwd)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command("bash", "-c", command)
	cmd.Dir = workDir
	cmd.Env = nonInteractiveCommandEnv(ctx, workDir, cmd.Env)
	return cmd, nil
}
