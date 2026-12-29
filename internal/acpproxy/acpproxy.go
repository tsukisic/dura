// Package acpproxy implements the pure-stdlib dura-acp stdio to acp.sock proxy.
package acpproxy

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"path/filepath"
	"strings"

	"github.com/tsukisic/dura/internal/duraenv"
)

type options struct {
	dataDir string
	version bool
}

// IsExecutableName reports whether execName is the dura-acp entrypoint name.
func IsExecutableName(execName string) bool {
	base := strings.TrimSuffix(strings.ToLower(filepath.Base(strings.TrimSpace(execName))), ".exe")
	return base == "dura-acp"
}

func parseOptions(args []string, stderr io.Writer) (options, error) {
	if stderr == nil {
		stderr = io.Discard
	}
	var o options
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

func resolveDataDir(override string) (string, error) {
	if strings.TrimSpace(override) != "" {
		return filepath.Abs(strings.TrimSpace(override))
	}
	return duraenv.DefaultDataDir()
}

// Run executes the dura-acp entrypoint, proxying stdio to acp.sock.
func Run(ctx context.Context, args []string, in io.Reader, out, stderr io.Writer) error {
	if stderr == nil {
		stderr = io.Discard
	}
	if out == nil {
		out = io.Discard
	}
	if in == nil {
		in = strings.NewReader("")
	}
	opts, err := parseOptions(args, stderr)
	if err != nil {
		return err
	}
	if opts.version {
		_, err := fmt.Fprintln(out, "dura-acp", duraenv.BuildVersion())
		return err
	}
	dataDir, err := resolveDataDir(opts.dataDir)
	if err != nil {
		return fmt.Errorf("dura-acp: resolve daemon data dir: %w", err)
	}
	sockPath := duraenv.DefaultACPSocketPath(dataDir)
	return ProxyToDaemon(ctx, sockPath, DialTimeout, in, out)
}
