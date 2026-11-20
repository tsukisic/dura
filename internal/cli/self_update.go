package cli

import (
	"context"
	"debug/buildinfo"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
)

const gopiModule = "github.com/tsukisic/gopi"
const gopiCommand = gopiModule + "/cmd/gopi"

func updateSelf(ctx context.Context, force bool) (string, error) {
	info, ok := debug.ReadBuildInfo()
	if !ok || !versionedGoPi(info) {
		return "Update GoPi with the tool used to install it, or rebuild from source", nil
	}
	path, err := os.Executable()
	if err != nil {
		return "", err
	}
	return updateGoInstall(ctx, path, info.Main.Version, force)
}

func versionedGoPi(info *debug.BuildInfo) bool {
	return info.Path == gopiCommand && info.Main.Path == gopiModule &&
		info.Main.Replace == nil && strings.HasPrefix(info.Main.Version, "v")
}

func updateGoInstall(ctx context.Context, path, current string, force bool) (string, error) {
	path, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	original, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	info, err := buildinfo.ReadFile(path)
	if err != nil || !versionedGoPi(info) || info.Main.Version != current {
		return "", errors.New("GoPi executable changed since launch. Run the installed executable again")
	}
	stage, err := os.MkdirTemp(filepath.Dir(path), ".gopi-update-*")
	if err != nil {
		return "", fmt.Errorf("stage GoPi update: %w", err)
	}
	defer os.RemoveAll(stage)

	// Build in the destination filesystem so publishing requires one rename.
	// Ignore the caller's workspace and build flags, retaining Go proxy settings.
	cmd := exec.CommandContext(ctx, "go", "install", gopiCommand+"@latest")
	cmd.Dir = stage
	cmd.Env = append(cmd.Environ(), "GOBIN="+stage, "GOFLAGS=", "GOWORK=off",
		"GOOS="+runtime.GOOS, "GOARCH="+runtime.GOARCH)
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		// Go diagnostics can contain URLs with the proxy's credentials.
		return "", fmt.Errorf("go install %s@latest failed (%w)", gopiCommand, err)
	}
	candidate := filepath.Join(stage, "gopi")
	if runtime.GOOS == "windows" {
		candidate += ".exe"
	}
	installed, err := buildinfo.ReadFile(candidate)
	if err != nil || !versionedGoPi(installed) {
		return "", errors.New("go install did not produce a versioned GoPi executable")
	}
	next := installed.Main.Version
	if next == current && !force {
		return "GoPi is already up to date (" + current + ")", nil
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	now, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if !os.SameFile(original, now) {
		return "", errors.New("GoPi executable changed during the update. Run the installed executable again")
	}
	if err := os.Rename(candidate, path); err != nil {
		return "", fmt.Errorf("replace GoPi executable: %w", err)
	}
	if next == current {
		return "Reinstalled GoPi " + current, nil
	}
	return "Updated GoPi " + current + " → " + next, nil
}
