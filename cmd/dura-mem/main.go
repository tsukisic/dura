package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/tsukisic/dura/internal/duraenv"
	"github.com/tsukisic/dura/memory"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, in io.Reader, out, stderr io.Writer) error {
	if in == nil {
		in = strings.NewReader("")
	}
	if out == nil {
		out = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	if len(args) == 0 {
		memoryUsage(stderr)
		return errors.New("dura-mem 需要一个子命令")
	}
	switch args[0] {
	case "-v", "--version":
		_, err := fmt.Fprintln(out, "dura-mem", duraenv.BuildVersion())
		return err
	case "-h", "--help", "help":
		memoryUsage(out)
		return nil
	case "hook":
		return memory.RunHookCLI(ctx, args[1:], in, out, stderr)
	case "mcp":
		return memory.RunMCPCommand(ctx, args[1:], in, out)
	case "memory":
		return memory.RunMemoryCLI(ctx, args[1:], out, stderr)
	default:
		return memory.RunMemoryCLI(ctx, args, out, stderr)
	}
}

func memoryUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "usage: dura-mem <command> [args]")
	_, _ = fmt.Fprintln(w)
	_, _ = fmt.Fprintln(w, "  add|context|recall|route-topics|topic|read|consolidate   memory CLI (same as `dura memory <cmd>`)")
	_, _ = fmt.Fprintln(w, "  memory <subcommand> [flags]                               explicit memory CLI form")
	_, _ = fmt.Fprintln(w, "  hook <codex|agy|dura> <event>                             host lifecycle hook (JSON on stdin/stdout)")
	_, _ = fmt.Fprintln(w, "  mcp                                                       memory MCP server over stdio")
	_, _ = fmt.Fprintln(w, "  --version, -v                                             print build version")
	_, _ = fmt.Fprintln(w, "  -h, --help, help                                          show this help")
}
