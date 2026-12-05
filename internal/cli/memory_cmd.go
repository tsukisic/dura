package cli

import (
	"context"
	"io"
	"os"

	"github.com/tsukisic/gopi/memory"
)

func memoryCommand(ctx context.Context, args []string, out, stderr io.Writer) error {
	return memory.RunMemoryCLI(ctx, args, out, stderr)
}

func watchCommand(ctx context.Context, args []string, out, stderr io.Writer) error {
	return memory.RunWatchCLI(ctx, args, out, stderr)
}

func inboxCommand(ctx context.Context, args []string, out, stderr io.Writer) error {
	return memory.RunInboxCLI(ctx, args, out, stderr)
}

func hookCommand(ctx context.Context, args []string, in *os.File, out, stderr io.Writer) error {
	var stdin io.Reader = in
	if in == nil {
		stdin = os.Stdin
	}
	return memory.RunHookCLI(ctx, args, stdin, out, stderr)
}

func mcpCommand(ctx context.Context, args []string, in *os.File, out io.Writer) error {
	var stdin io.Reader = in
	if in == nil {
		stdin = os.Stdin
	}
	return memory.RunMCPCommand(ctx, args, stdin, out)
}
