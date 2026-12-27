// Package daemoncli implements the TUI-free durad CLI lifecycle commands.
package daemoncli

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
	"github.com/tsukisic/dura/internal/duraenv"
	"github.com/tsukisic/dura/internal/memoryhost"
	"github.com/tsukisic/dura/internal/policy"
)

// IsExecutableName reports whether execName is the durad entrypoint name.
func IsExecutableName(execName string) bool {
	base := strings.TrimSuffix(strings.ToLower(filepath.Base(strings.TrimSpace(execName))), ".exe")
	return base == "durad"
}

// Run executes the durad CLI entrypoint.
func Run(ctx context.Context, args []string, out io.Writer, stderr io.Writer) error {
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

// RunDaemon runs the daemon `run` subcommand with the given flags.
func RunDaemon(ctx context.Context, args []string, out, stderr io.Writer) error {
	if stderr == nil {
		stderr = io.Discard
	}
	if out == nil {
		out = io.Discard
	}
	return daemonRunCommand(ctx, args, out, stderr)
}

// ResolveDataDir resolves an explicit data-dir override or the default dir.
func ResolveDataDir(override string) (string, error) {
	if strings.TrimSpace(override) != "" {
		return filepath.Abs(strings.TrimSpace(override))
	}
	return duraenv.DefaultDataDir()
}

func rejectRetiredSandboxEnvironment() error {
	if strings.TrimSpace(os.Getenv("DURA_SANDBOX_IMAGE")) != "" {
		return errors.New("DURA_SANDBOX_IMAGE has been retired; remove it from the environment")
	}
	return nil
}

func agentHome() (string, error) {
	if dir := os.Getenv("DURA_HOME"); dir != "" {
		return filepath.Abs(dir)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".dura"), nil
}

type runOptions struct {
	dataDir               string
	memoryDir             string
	homeDir               string
	sessionDir            string
	sandboxMode           string
	networkAccess         bool
	subagents             bool
	noMemory              bool
	model                 string
	api                   string
	baseURL               string
	apiKey                string
	tick                  time.Duration
	version               bool
	networkAccessExplicit bool
	subagentsExplicit     bool
}

func parseRunFlags(args []string, stderr io.Writer) (runOptions, error) {
	var o runOptions
	fs := flag.NewFlagSet("durad", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.dataDir, "data-dir", "", "Dura data directory (default DURA_DATA_DIR or user config dir)")
	fs.StringVar(&o.memoryDir, "memory-dir", "", "Markdown memory directory override")
	fs.StringVar(&o.homeDir, "home", "", "Dura home directory override")
	fs.StringVar(&o.sessionDir, "session-dir", "", "sessions directory override")
	fs.StringVar(&o.sandboxMode, "sandbox", "", "default ACP sandbox mode (workspace-write, read-only, danger-full-access)")
	fs.BoolVar(&o.networkAccess, "network-access", false, "allow network access inside workspace-write sandbox")
	fs.BoolVar(&o.subagents, "subagents", false, "override default subagents enabled state")
	fs.BoolVar(&o.noMemory, "no-memory", false, "disable the hosted memory service (no memory-writer.lock or memory.sock)")
	fs.StringVar(&o.model, "model", os.Getenv("DURA_MODEL"), "default model selector")
	fs.StringVar(&o.api, "api", os.Getenv("DURA_API"), "provider API (openai-completions or openai-responses)")
	fs.StringVar(&o.baseURL, "base-url", os.Getenv("DURA_BASE_URL"), "provider base URL")
	fs.StringVar(&o.apiKey, "api-key", os.Getenv("DURA_API_KEY"), "provider API key")
	fs.DurationVar(&o.tick, "tick", time.Second, "supervisor/scheduler tick interval")
	fs.BoolVar(&o.version, "version", false, "print build version and exit")
	fs.BoolVar(&o.version, "v", false, "print build version and exit")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected argument %q (usage: durad <subcommand> [flags])", fs.Arg(0))
	}
	fs.Visit(func(fl *flag.Flag) {
		if fl.Name == "network-access" {
			o.networkAccessExplicit = true
		}
		if fl.Name == "subagents" {
			o.subagentsExplicit = true
		}
	})
	return o, nil
}

func daemonRunCommand(ctx context.Context, args []string, out, stderr io.Writer) error {
	opts, err := parseRunFlags(args, stderr)
	if err != nil {
		return err
	}
	if opts.version {
		_, err := fmt.Fprintln(out, "durad", duraenv.BuildVersion())
		return err
	}
	if err := rejectRetiredSandboxEnvironment(); err != nil {
		return err
	}
	if strings.TrimSpace(opts.sandboxMode) != "" {
		if _, err := policy.ParseSandboxMode(opts.sandboxMode); err != nil {
			return err
		}
	}
	resolvedData, err := ResolveDataDir(opts.dataDir)
	if err != nil {
		return err
	}
	homeDir := opts.homeDir
	if strings.TrimSpace(homeDir) == "" {
		homeDir, err = agentHome()
		if err != nil {
			return err
		}
	}
	cwd, err := os.Getwd()
	if err != nil {
		return err
	}
	dCfg := daemon.Config{
		DataDir:            resolvedData,
		HomeDir:            homeDir,
		SessionDir:         opts.sessionDir,
		DefaultCWD:         cwd,
		DefaultSandboxMode: opts.sandboxMode,
		Model:              opts.model,
		API:                opts.api,
		BaseURL:            opts.baseURL,
		APIKey:             opts.apiKey,
		TickInterval:       opts.tick,
		Stderr:             stderr,
	}
	if !opts.noMemory {
		dCfg.OpenMemoryHost = memoryhost.Opener(memoryhost.Options{MemoryDir: opts.memoryDir})
	}
	if opts.networkAccessExplicit {
		v := opts.networkAccess
		dCfg.DefaultNetworkAccess = &v
	}
	if opts.subagentsExplicit {
		v := opts.subagents
		dCfg.DefaultSubagents = &v
	}
	d, err := daemon.Start(ctx, dCfg)
	if err != nil {
		return err
	}
	if memSock := d.MemorySocketPath(); memSock != "" {
		_, _ = fmt.Fprintf(out, "durad listening on %s, %s, and %s (pid=%d)\n", d.DaemonSocketPath(), d.ACPSocketPath(), memSock, os.Getpid())
	} else {
		_, _ = fmt.Fprintf(out, "durad listening on %s and %s (memory disabled, pid=%d)\n", d.DaemonSocketPath(), d.ACPSocketPath(), os.Getpid())
	}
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
	resolvedData, err := ResolveDataDir(dataDir)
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
	_, _ = fmt.Fprintf(out, "durad pid=%d started=%s version=%s build=%s active=%d\n", status.PID, status.StartedAt, status.Version, status.BuildHash, status.ActiveCount)
	_, _ = fmt.Fprintf(out, "  data_dir:     %s\n", status.DataDir)
	_, _ = fmt.Fprintf(out, "  durad.sock:   %s\n", status.DaemonSocket)
	_, _ = fmt.Fprintf(out, "  acp.sock:     %s\n", status.ACPSocket)
	if status.MemorySocket != "" {
		_, _ = fmt.Fprintf(out, "  memory.sock:  %s\n", status.MemorySocket)
	} else {
		_, _ = fmt.Fprintln(out, "  memory.sock:  disabled")
	}
	_, _ = fmt.Fprintf(out, "  writer_lock:  %v\n", status.WriterLockHeld)
	_, _ = fmt.Fprintf(out, "  acp:          sessions=%d conns=%d\n", status.OpenACPSessions, status.ActiveACPConns)
	_, _ = fmt.Fprintf(out, "  runs:         total=%d counts=%v\n", len(status.SupervisedRuns), status.RunCounts)
	_, _ = fmt.Fprintf(out, "  scheduler:    jobs=%d queue=%v\n", status.ScheduledJobs, status.QueueCounts)
	_, _ = fmt.Fprintf(out, "  memory:       revisions=%d\n", status.MemoryActiveRevisions())
	if _, err := fmt.Fprintf(out, "  background:   active=%d\n", status.ActiveProcesses); err != nil {
		return err
	}
	for _, process := range status.BackgroundProcesses {
		if _, err := fmt.Fprintf(out, "    %s %s %q\n", process.ID, process.Status, process.Command); err != nil {
			return err
		}
	}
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
	fs.StringVar(&component, "component", "", "filter by component (daemon, acp, supervisor, scheduler, consolidator)")
	fs.BoolVar(&asJSON, "json", false, "output JSON")
	fs.StringVar(&dataDir, "data-dir", "", "Dura data directory override")
	if err := fs.Parse(args); err != nil {
		return err
	}
	resolvedData, err := ResolveDataDir(dataDir)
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
	resolvedData, err := ResolveDataDir(dataDir)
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

func splitOption(arg string) (name string, inline bool) {
	if arg == "-" || arg == "--" || !strings.HasPrefix(arg, "-") {
		return "", false
	}
	name, _, inline = strings.Cut(strings.TrimPrefix(strings.TrimPrefix(arg, "-"), "-"), "=")
	return name, inline
}

func boolOption(f *flag.Flag) bool {
	b, ok := f.Value.(interface{ IsBoolFlag() bool })
	return ok && b.IsBoolFlag()
}

// splitArguments keeps command-owned arguments and everything after -- literal.
func splitArguments(f *flag.FlagSet, args []string) (flags, operands []string) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			operands = append(operands, args[i+1:]...)
			break
		}
		name, inline := splitOption(arg)
		if name == "" {
			operands = append(operands, arg)
			continue
		}
		flags = append(flags, arg)
		if inline || i+1 == len(args) {
			continue
		}
		opt := f.Lookup(name)
		if opt != nil && !boolOption(opt) {
			i++
			flags = append(flags, args[i])
		}
	}
	return flags, operands
}
