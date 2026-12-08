package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"

	"github.com/tsukisic/dura/daemon"
)

type acpOptions struct {
	dataDir string
	version bool
}

func isACPExecutableName(execName string) bool {
	base := strings.TrimSuffix(strings.ToLower(filepath.Base(strings.TrimSpace(execName))), ".exe")
	return base == "dura-acp"
}

func parseACPOptions(args []string, stderr io.Writer) (acpOptions, error) {
	if stderr == nil {
		stderr = io.Discard
	}
	var o acpOptions
	fs := flag.NewFlagSet("dura-acp", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.dataDir, "data-dir", "", "override Dura daemon data directory")
	fs.BoolVar(&o.version, "version", false, "print build version")
	fs.BoolVar(&o.version, "v", false, "print build version")
	fs.Usage = func() {
		_, _ = fmt.Fprintln(stderr, "Usage: dura-acp [--data-dir PATH] [--version]")
		_, _ = fmt.Fprintln(stderr, "Proxies ACP stdio to a running durad instance (configure model/policy flags on durad).")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return o, err
		}
		return o, fmt.Errorf("dura-acp: %w (dura-acp proxies stdio to durad; configure runtime flags on durad)", err)
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("dura-acp: unexpected arguments %q (dura-acp proxies stdio to durad)", strings.Join(fs.Args(), " "))
	}
	return o, nil
}

func acpCommand(ctx context.Context, args []string, in, out *os.File, stderr io.Writer) error {
	if stderr == nil {
		stderr = io.Discard
	}
	opts, err := parseACPOptions(args, stderr)
	if err != nil {
		return err
	}
	if opts.version {
		_, err := fmt.Fprintln(out, "dura-acp", duraBuildVersion())
		return err
	}
	dataDir, err := resolveDaemonDataDir(opts.dataDir)
	if err != nil {
		return fmt.Errorf("dura-acp: resolve daemon data dir: %w", err)
	}
	sockPath := daemon.DefaultACPSocketPath(dataDir)
	return proxyACPToDaemon(ctx, sockPath, acpProxyDialTimeout, in, out)
}

func duraBuildVersion() string {
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return "devel"
}
