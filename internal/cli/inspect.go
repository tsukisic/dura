package cli

import (
	"bytes"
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
	"github.com/tsukisic/dura/provider"
)

func inspectCommand(ctx context.Context, args []string, out, stderr io.Writer) error {
	fs := flag.NewFlagSet("dura inspect", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cont := fs.Bool("continue", false, "inspect the most recent session for the current directory")
	fs.BoolVar(cont, "c", false, "alias for --continue")
	tracePath := fs.String("trace", os.Getenv("DURA_TRACE_FILE"), "execution trace JSONL path")
	asJSON := fs.Bool("json", false, "write the inspect JSON report to stdout")
	output := fs.String("out", "", "path for a new HTML report (use - for stdout)")
	fs.StringVar(output, "o", "", "alias for --out")
	gateway := fs.String("capgate-url", "", "CapGate admin base URL")
	project := fs.String("capgate-project", "", "CapGate project ID")
	fs.Usage = func() {
		_, _ = fmt.Fprintln(stderr, "usage: dura inspect [flags] (<session.sqlite|session-id|prefix> | -c)")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if (*cont && fs.NArg() != 0) || (!*cont && fs.NArg() != 1) || (*asJSON && *output != "") {
		return errors.New("usage: dura inspect [flags] (<session.sqlite|session-id|prefix> | -c); -c and a session argument are mutually exclusive; use either --json or --out")
	}
	home, err := agentHome()
	if err != nil {
		return err
	}
	cwd, err := os.Getwd()
	if err != nil {
		return err
	}
	var path string
	if *cont {
		dir := sessionDirectory(home, cwd)
		files, err := listSessions(dir)
		if err != nil {
			return err
		}
		if len(files) == 0 {
			return fmt.Errorf("no matching sessions in %s", dir)
		}
		path = files[0].path
	} else {
		match, err := (options{}).findSession(ctx, home, cwd, fs.Arg(0))
		if err != nil {
			return err
		}
		path = match.path
	}
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s is not a session file", path)
	}
	report, err := inspect.Build(ctx, path, *tracePath)
	if err != nil {
		return err
	}
	gatewayURL := strings.TrimSpace(*gateway)
	token := os.Getenv("CAPGATE_ADMIN_TOKEN")
	if gatewayURL == "" && strings.TrimSpace(token) != "" && reportUsesCapGateModel(report) {
		inferred, inferErr := inferCapGateAdminURL(ctx, home)
		if inferErr != nil {
			if ctx.Err() != nil && errors.Is(inferErr, ctx.Err()) {
				return inferErr
			}
			_, _ = fmt.Fprintf(stderr, "warning: capgate URL inference: %v\n", inferErr)
		} else {
			gatewayURL = inferred
		}
	}
	if gatewayURL != "" {
		if err := inspect.EnrichGateway(ctx, report, gatewayURL, *project, token); err != nil {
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

func reportUsesCapGateModel(report *inspect.Report) bool {
	if report == nil || len(report.TraceIDs) == 0 {
		return false
	}
	for _, conv := range report.Conversations {
		if conv == nil {
			continue
		}
		for _, entry := range conv.Entries {
			if strings.HasPrefix(entry.Model, "capgate/") {
				return true
			}
		}
	}
	return false
}

func inferCapGateAdminURL(ctx context.Context, home string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	modelsPath := provider.ModelConfigPath(home)
	data, err := os.ReadFile(modelsPath)
	if errors.Is(err, os.ErrNotExist) {
		return "", ctx.Err()
	}
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	data = bytes.TrimPrefix(data, []byte("\ufeff"))
	var cfg struct {
		Endpoints map[string]provider.EndpointProfile `json:"endpoints"`
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return "", fmt.Errorf("parse %s: %w", modelsPath, err)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	ep, ok := cfg.Endpoints["capgate"]
	if !ok {
		return "", nil
	}
	return trimCapGateV1Suffix(ep.BaseURL), nil
}

func trimCapGateV1Suffix(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	trimmed = strings.TrimRight(trimmed, "/")
	trimmed = strings.TrimSuffix(trimmed, "/v1")
	return strings.TrimRight(trimmed, "/")
}
