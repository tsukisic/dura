package cli

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"github.com/tsukisic/dura/daemon"
)

type daemonLauncher func(context.Context, string) (<-chan error, error)

func launchDaemon(ctx context.Context, dataDir string) (<-chan error, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	executable, err := os.Executable()
	if err != nil {
		return nil, err
	}
	// The daemon outlives the terminal and owns its own shutdown context.
	cmd := exec.CommandContext(context.WithoutCancel(ctx), executable, "durad", "run", "--data-dir", dataDir)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait(); close(done) }()
	return done, nil
}

func daemonUnavailable(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ECONNREFUSED)
}

func ensureDaemon(ctx context.Context, dataDir string, build daemon.BuildIdentity, launch daemonLauncher) (net.Conn, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	dial := func() (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", daemon.DefaultACPSocketPath(dataDir))
	}
	status, err := daemon.FetchStatus(ctx, dataDir)
	if err != nil && !daemonUnavailable(err) {
		return nil, "", fmt.Errorf("probe durad: %w", err)
	}
	if err == nil && status.BuildHash == build.BuildHash {
		conn, err := dial()
		return conn, "", err
	}
	replacing := err == nil
	if replacing {
		warning := fmt.Sprintf("durad version mismatch (client %s, daemon %s)", buildLabel(build), buildLabel(status.BuildIdentity))
		if status.ActiveCount > 0 || status.BuildHash == "" {
			conn, err := dial()
			return conn, warning, err
		}
		if err := daemon.RequestIdleShutdown(ctx, dataDir, status); err != nil && !daemonUnavailable(err) {
			latest, probeErr := daemon.FetchStatus(ctx, dataDir)
			if probeErr == nil && latest.ActiveCount > 0 {
				conn, dialErr := dial()
				return conn, warning, dialErr
			}
			if probeErr == nil && latest.BuildHash == build.BuildHash {
				conn, dialErr := dial()
				return conn, "", dialErr
			}
			return nil, "", errors.Join(err, probeErr)
		}
	}
	ticker := time.NewTicker(35 * time.Millisecond)
	defer ticker.Stop()
	var exit <-chan error
	var exitErr error
	attempts := 0
	for {
		current, probeErr := daemon.FetchStatus(ctx, dataDir)
		switch {
		case probeErr == nil && current.BuildHash == build.BuildHash:
			if conn, err := dial(); err == nil {
				return conn, "", nil
			} else if !daemonUnavailable(err) {
				return nil, "", err
			}
		case probeErr != nil && !daemonUnavailable(probeErr) && !replacing:
			return nil, "", errors.Join(probeErr, exitErr)
		case daemonUnavailable(probeErr) && exit == nil && attempts < 2:
			attempts++
			exit, err = launch(ctx, dataDir)
			if errors.Is(err, daemon.ErrDaemonAlreadyRunning) {
				exitErr = err
			} else if err != nil {
				return nil, "", err
			}
		}
		select {
		case <-ctx.Done():
			return nil, "", fmt.Errorf("wait for durad sockets: %w", errors.Join(ctx.Err(), exitErr))
		case <-ticker.C:
		case launchErr := <-exit:
			// Another terminal may have won the writer lock. Probe again before retrying.
			exitErr = launchErr
			exit = nil
		}
	}
}

func buildLabel(build daemon.BuildIdentity) string {
	hash := build.BuildHash
	if hash == "" {
		hash = "unknown"
	}
	return strings.TrimSpace(build.Version + " " + hash[:min(8, len(hash))])
}
