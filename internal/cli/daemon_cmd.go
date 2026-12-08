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
	"time"

	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/memory"
)

func isDaemonExecutableName(execName string) bool {
	base := strings.TrimSuffix(strings.ToLower(filepath.Base(strings.TrimSpace(execName))), ".exe")
	return base == "durad"
}

func daemonCommand(ctx context.Context, args []string, out io.Writer, stderr io.Writer) error {
	if stderr == nil {
		stderr = io.Discard
	}
	if out == nil {
		out = io.Discard
	}
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		switch args[0] {
		case "status":
			return daemonStatusCommand(ctx, args[1:], out, stderr)
		case "logs":
			return daemonLogsCommand(ctx, args[1:], out, stderr)
		case "approve":
			return daemonApproveCommand(ctx, args[1:], out, stderr)
		case "run":
			return daemonRunCommand(ctx, args[1:], out, stderr)
		case "help", "-h", "--help":
			_, _ = fmt.Fprintln(out, "Usage: durad [run | status | logs | approve] [flags]")
			return nil
		default:
			return fmt.Errorf("unknown durad subcommand %q (use run, status, logs, or approve)", args[0])
		}
	}
	return daemonRunCommand(ctx, args, out, stderr)
}

func resolveDaemonDataDir(override string) (string, error) {
	if strings.TrimSpace(override) != "" {
		return filepath.Abs(strings.TrimSpace(override))
	}
	return memory.DefaultDataDir()
}

func daemonRunCommand(ctx context.Context, args []string, out, stderr io.Writer) error {
	fs := flag.NewFlagSet("durad", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		dataDir        string
		memoryDir      string
		homeDir        string
		sessionDir     string
		sandboxMode    string
		sandboxBackend string
		networkAccess  bool
		subagents      bool
		execMode       string
		sandboxImage   string
		model          string
		api            string
		baseURL        string
		apiKey         string
		tick           time.Duration
		version        bool
	)
	fs.StringVar(&dataDir, "data-dir", "", "Dura data directory (default DURA_DATA_DIR or user config dir)")
	fs.StringVar(&memoryDir, "memory-dir", "", "Markdown memory directory override")
	fs.StringVar(&homeDir, "home", "", "Dura home directory override")
	fs.StringVar(&sessionDir, "session-dir", "", "sessions directory override")
	fs.StringVar(&sandboxMode, "sandbox", "", "default ACP sandbox mode (workspace-write, read-only, danger-full-access)")
	fs.StringVar(&sandboxBackend, "sandbox-backend", "", "default sandbox backend (os, docker)")
	fs.BoolVar(&networkAccess, "network-access", false, "allow network access inside workspace-write sandbox")
	fs.BoolVar(&subagents, "subagents", false, "override default subagents enabled state")
	fs.StringVar(&execMode, "exec-mode", "", "legacy ACP execution mode (host, readonly, sandbox, container)")
	fs.StringVar(&sandboxImage, "sandbox-image", os.Getenv("DURA_SANDBOX_IMAGE"), "Docker image for docker/container sandbox")
	fs.StringVar(&model, "model", os.Getenv("DURA_MODEL"), "default model selector")
	fs.StringVar(&api, "api", os.Getenv("DURA_API"), "provider API (openai-completions or openai-responses)")
	fs.StringVar(&baseURL, "base-url", os.Getenv("DURA_BASE_URL"), "provider base URL")
	fs.StringVar(&apiKey, "api-key", os.Getenv("DURA_API_KEY"), "provider API key")
	fs.DurationVar(&tick, "tick", time.Second, "supervisor/scheduler/outbox tick interval")
	fs.BoolVar(&version, "version", false, "print build version and exit")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var (
		networkAccessExplicit bool
		subagentsExplicit     bool
	)
	fs.Visit(func(fl *flag.Flag) {
		if fl.Name == "network-access" {
			networkAccessExplicit = true
		}
		if fl.Name == "subagents" {
			subagentsExplicit = true
		}
	})
	if version {
		_, err := fmt.Fprintln(out, "durad", duraBuildVersion())
		return err
	}
	if strings.TrimSpace(sandboxMode) != "" && strings.TrimSpace(execMode) != "" {
		return errors.New("cannot combine --sandbox and --exec-mode")
	}
	if strings.TrimSpace(sandboxMode) != "" {
		if _, err := policy.ParseSandboxMode(sandboxMode); err != nil {
			return err
		}
	}
	if strings.TrimSpace(sandboxBackend) != "" {
		if _, err := policy.ParseSandboxBackend(sandboxBackend); err != nil {
			return err
		}
	}
	if strings.TrimSpace(execMode) != "" {
		if _, err := parseExecMode(execMode); err != nil {
			return err
		}
	}
	resolvedData, err := resolveDaemonDataDir(dataDir)
	if err != nil {
		return err
	}
	if strings.TrimSpace(homeDir) == "" {
		homeDir, _ = agentHome()
	}
	cwd, _ := os.Getwd()
	dCfg := daemon.Config{
		DataDir:               resolvedData,
		MemoryDir:             memoryDir,
		HomeDir:               homeDir,
		SessionDir:            sessionDir,
		DefaultCWD:            cwd,
		DefaultACPExecMode:    execMode,
		DefaultSandboxMode:    sandboxMode,
		DefaultSandboxBackend: sandboxBackend,
		DefaultSandboxImage:   sandboxImage,
		Model:                 model,
		API:                   api,
		BaseURL:               baseURL,
		APIKey:                apiKey,
		TickInterval:          tick,
		Stderr:                stderr,
	}
	if networkAccessExplicit {
		v := networkAccess
		dCfg.DefaultNetworkAccess = &v
	}
	if subagentsExplicit {
		v := subagents
		dCfg.DefaultSubagents = &v
	}
	d, err := daemon.Start(ctx, dCfg)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "durad listening on %s and %s (pid=%d)\n", d.DaemonSocketPath(), d.ACPSocketPath(), os.Getpid())
	return d.Run(ctx)
}

func daemonStatusCommand(ctx context.Context, args []string, out, stderr io.Writer) error {
	fs := flag.NewFlagSet("durad status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		asJSON  bool
		dataDir string
	)
	fs.BoolVar(&asJSON, "json", false, "output JSON")
	fs.StringVar(&dataDir, "data-dir", "", "Dura data directory override")
	if err := fs.Parse(args); err != nil {
		return err
	}
	resolvedData, err := resolveDaemonDataDir(dataDir)
	if err != nil {
		return err
	}
	status, err := daemon.FetchStatus(ctx, resolvedData)
	if err != nil {
		return err
	}
	if asJSON {
		enc := json.NewEncoder(out)
		enc.SetEscapeHTML(false)
		enc.SetIndent("", "  ")
		return enc.Encode(status)
	}
	_, _ = fmt.Fprintf(out, "durad pid=%d started=%s\n", status.PID, status.StartedAt)
	_, _ = fmt.Fprintf(out, "  data_dir:     %s\n", status.DataDir)
	_, _ = fmt.Fprintf(out, "  durad.sock:   %s\n", status.DaemonSocket)
	_, _ = fmt.Fprintf(out, "  acp.sock:     %s\n", status.ACPSocket)
	_, _ = fmt.Fprintf(out, "  writer_lock:  %v\n", status.WriterLockHeld)
	_, _ = fmt.Fprintf(out, "  acp:          sessions=%d conns=%d\n", status.OpenACPSessions, status.ActiveACPConns)
	_, _ = fmt.Fprintf(out, "  runs:         total=%d counts=%v\n", len(status.SupervisedRuns), status.RunCounts)
	_, _ = fmt.Fprintf(out, "  scheduler:    jobs=%d queue=%v outbox_pending=%d\n", status.ScheduledJobs, status.QueueCounts, status.UndeliveredOutbox)
	_, _ = fmt.Fprintf(out, "  memory:       revisions=%d watchers=%d inbox_pending=%d\n", status.Memory.ActiveRevisions, status.Memory.EnabledWatchers, status.Memory.PendingInbox)
	return nil
}

func daemonLogsCommand(ctx context.Context, args []string, out, stderr io.Writer) error {
	fs := flag.NewFlagSet("durad logs", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		tail      int
		component string
		asJSON    bool
		dataDir   string
	)
	fs.IntVar(&tail, "tail", 50, "maximum number of recent events")
	fs.StringVar(&component, "component", "", "filter by component (daemon, acp, supervisor, scheduler, outbox, watcher, consolidator)")
	fs.BoolVar(&asJSON, "json", false, "output JSON")
	fs.StringVar(&dataDir, "data-dir", "", "Dura data directory override")
	if err := fs.Parse(args); err != nil {
		return err
	}
	resolvedData, err := resolveDaemonDataDir(dataDir)
	if err != nil {
		return err
	}
	events, err := daemon.FetchLogs(ctx, resolvedData, tail, component)
	if err != nil {
		return err
	}
	if asJSON {
		enc := json.NewEncoder(out)
		enc.SetEscapeHTML(false)
		enc.SetIndent("", "  ")
		return enc.Encode(events)
	}
	for _, ev := range events {
		line := fmt.Sprintf("%s [%s/%s]", ev.At, ev.Component, ev.Kind)
		if ev.SessionID != "" {
			line += " session=" + ev.SessionID
		}
		line += " " + ev.Message
		if ev.Error != "" {
			line += " err=" + ev.Error
		}
		_, _ = fmt.Fprintln(out, line)
	}
	return nil
}

func daemonApproveCommand(ctx context.Context, args []string, out, stderr io.Writer) error {
	fs := flag.NewFlagSet("durad approve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		action    string
		intentCSV string
		dataDir   string
	)
	fs.StringVar(&action, "action", "", "approval action: ack-interrupted, unfreeze, or retry")
	fs.StringVar(&intentCSV, "intent", "", "comma-separated intent IDs to acknowledge")
	fs.StringVar(&dataDir, "data-dir", "", "Dura data directory override")
	flags, pos := splitArguments(fs, args)
	if err := fs.Parse(flags); err != nil {
		return err
	}
	if len(pos) == 0 || strings.TrimSpace(pos[0]) == "" {
		return errors.New("usage: durad approve <session_db> --action <ack-interrupted|unfreeze|retry> [--intent <id,...>]")
	}
	if strings.TrimSpace(action) == "" {
		return errors.New("--action is required (ack-interrupted, unfreeze, or retry)")
	}
	var intents []string
	for _, part := range strings.Split(intentCSV, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			intents = append(intents, trimmed)
		}
	}
	resolvedData, err := resolveDaemonDataDir(dataDir)
	if err != nil {
		return err
	}
	updated, err := daemon.SendApprove(ctx, resolvedData, daemon.ApproveRequest{
		SessionDB: pos[0],
		Action:    action,
		Intents:   intents,
	})
	if err != nil {
		return err
	}
	enc := json.NewEncoder(out)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	return enc.Encode(updated)
}
