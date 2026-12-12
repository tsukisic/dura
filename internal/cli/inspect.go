package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/tsukisic/dura/internal/inspect"
)

func inspectCommand(ctx context.Context, args []string, out, stderr io.Writer) error {
	fs := flag.NewFlagSet("dura inspect", flag.ContinueOnError)
	fs.SetOutput(stderr)
	tracePath := fs.String("trace", os.Getenv("DURA_TRACE_FILE"), "execution trace JSONL path")
	asJSON := fs.Bool("json", false, "write the inspect JSON report to stdout")
	output := fs.String("out", "", "path for a new HTML report (use - for stdout)")
	fs.StringVar(output, "o", "", "alias for --out")
	gateway := fs.String("capgate-url", "", "CapGate admin base URL")
	project := fs.String("capgate-project", "", "CapGate project ID")
	fs.Usage = func() {
		_, _ = fmt.Fprintln(stderr, "usage: dura inspect [flags] <session.sqlite>")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 || (*asJSON && *output != "") {
		return errors.New("usage: dura inspect [flags] <session.sqlite>; use either --json or --out")
	}
	path := fs.Arg(0)
	report, err := inspect.Build(ctx, path, *tracePath)
	if err != nil {
		return err
	}
	if *gateway != "" {
		if err := inspect.EnrichGateway(ctx, report, *gateway, *project, os.Getenv("CAPGATE_ADMIN_TOKEN")); err != nil {
			return err
		}
	}
	if *asJSON {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(report)
	}
	if *output == "-" {
		return inspect.RenderHTML(out, report)
	}
	if *output == "" {
		*output = strings.TrimSuffix(path, filepath.Ext(path)) + ".inspect.html"
	}
	// Never overwrite a database, trace, or other pre-existing file.
	f, err := os.OpenFile(*output, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if err := errors.Join(inspect.RenderHTML(f, report), f.Close()); err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, *output)
	return err
}
