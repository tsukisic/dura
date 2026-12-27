package cli

import (
	"context"
	"io"

	"github.com/tsukisic/dura/internal/daemoncli"
)

func isDaemonExecutableName(execName string) bool {
	return daemoncli.IsExecutableName(execName)
}

func daemonCommand(ctx context.Context, args []string, out io.Writer, stderr io.Writer) error {
	return daemoncli.Run(ctx, args, out, stderr)
}

func daemonRunCommand(ctx context.Context, args []string, out, stderr io.Writer) error {
	return daemoncli.RunDaemon(ctx, args, out, stderr)
}

func resolveDaemonDataDir(override string) (string, error) {
	return daemoncli.ResolveDataDir(override)
}
