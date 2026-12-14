package cli

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"time"

	"github.com/charmbracelet/x/term"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/internal/preferences"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
	"github.com/tsukisic/dura/tui"
	"github.com/tsukisic/dura/workspace"
)

func isTerminal(file *os.File) bool { return term.IsTerminal(file.Fd()) }

func Run(ctx context.Context, args []string, in, out *os.File, stderr io.Writer) error {
	return RunExecutable(ctx, "dura", args, in, out, stderr)
}

// RunExecutable runs Dura using the unified durable SQLite engine.
func RunExecutable(ctx context.Context, execName string, args []string, in, out *os.File, stderr io.Writer) error {
	if isACPExecutableName(execName) {
		return acpCommand(ctx, args, in, out, stderr)
	}
	if isDaemonExecutableName(execName) {
		return daemonCommand(ctx, args, out, stderr)
	}
	return run(ctx, args, in, out, stderr, tui.RunWithOptions)
}

type tuiRunner func(context.Context, sdk.Conversation, io.Reader, io.Writer, []agent.Message, tui.Options, ...sdk.Commands) error

func run(ctx context.Context, args []string, in, out *os.File, stderr io.Writer, runTUI tuiRunner) (runErr error) {
	if len(args) > 0 {
		switch args[0] {
		case "acp":
			return acpCommand(ctx, args[1:], in, out, stderr)
		case "daemon", "durad":
			return daemonCommand(ctx, args[1:], out, stderr)
		case "connect":
			return connectCommand(ctx, args[1:], out, stderr)
		case "inspect":
			return inspectCommand(ctx, args[1:], out, stderr)
		case "trace":
			return traceCommand(args[1:], out, stderr)
		case "agents":
			return agentsCommand(ctx, args[1:], out, stderr)
		case "memory":
			return memoryCommand(ctx, args[1:], out, stderr)
		case "hook":
			return hookCommand(ctx, args[1:], in, out, stderr)
		case "mcp":
			return mcpCommand(ctx, args[1:], in, out)
		}
	}
	cwd, err := os.Getwd()
	if err != nil {
		return err
	}
	launchCWD := cwd
	home, err := agentHome()
	if err != nil {
		return err
	}
	options, err := parseOptions(args, stderr)
	if err != nil {
		return err
	}
	if options.sessionDir != "" {
		options.sessionDir, err = filepath.Abs(options.sessionDir)
		if err != nil {
			return err
		}
	}
	if options.version {
		version := "devel"
		if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
			version = info.Main.Version
		}
		_, err := fmt.Fprintln(out, "dura", version)
		return err
	}
	mode := options.frontendMode(in, out)
	if options.exportPath != "" {
		return exportSaved(ctx, options, out)
	}
	if !options.listModels && options.session != "" {
		if err := rejectJSONLSessionInput(options.session); err != nil {
			return err
		}
		if options.trust == "" || len(options.args) != 0 {
			// An explicit transcript path supplies the workspace before loading resources.
			if _, statErr := os.Stat(options.session); statErr == nil {
				metadata, _, err := workspace.ReadTranscriptMetadata(ctx, options.session)
				if err != nil {
					return err
				}
				if metadata.CWD != "" {
					cwd, err = savedWorkspace(metadata.CWD)
					if err != nil {
						return err
					}
				}
			}
		}
	}
	if !options.listModels && options.sourceFork != "" {
		if err := rejectJSONLSessionInput(options.sourceFork); err != nil {
			return err
		}
	}
	if options.trust != "" {
		if err := resources.SetTrust(cwd, home, options.trust == "yes"); err != nil {
			return err
		}
		if len(options.args) == 0 {
			_, err = fmt.Fprintf(out, "%s trust=%s\n", cwd, options.trust)
			return err
		}
	}
	options.sessionTrust, err = options.startupTrust(ctx, cwd, home, in, out)
	if err != nil {
		return err
	}
	if mode == "tui" && options.useDaemon(home, cwd) {
		return runDaemonTUI(ctx, options, home, cwd, in, out, stderr, runTUI)
	}
	routes, model, err := modelSetup(ctx, options, cwd, home, stderr)
	if err != nil {
		return err
	}
	base, err := options.loadResources(cwd, home)
	if err != nil {
		return err
	}
	if !options.listModels {
		if err := errors.Join(base.Diagnostics...); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
		}
	}
	registry := routes.registry.Load()
	if options.listModels {
		query := strings.ToLower(strings.Join(options.args, " "))
		for _, m := range registry.Available() {
			if strings.Contains(strings.ToLower(m.Selector()+" "+m.Name), query) {
				if _, err := fmt.Fprintln(out, m.Selector()); err != nil {
					return err
				}
			}
		}
		return nil
	}
	selector := options.session
	fork := options.sourceFork != ""
	if fork {
		selector = options.sourceFork
	}
	var source sessionMatch
	if selector != "" {
		source, err = options.findSession(ctx, home, cwd, selector)
		if err != nil {
			return err
		}
		if source.crossProject && !fork {
			fork, err = confirmSessionFork(in, stderr, source)
			if err != nil || !fork {
				return err
			}
		}
	}
	compaction := sdk.AutoCompactionConfig{ThresholdTokens: options.compactTokens, KeepLast: options.keepMessages}
	if !options.compactTokensExplicit {
		compaction.ModelReserveTokens = 16384
	}
	settings, err := options.configuredPreferences(base)
	if err != nil {
		return err
	}
	controls := sdk.NewControls(true)
	applyGenerationPreferences(controls, nil, settings)
	path := source.path
	if !options.ephemeral && (path == "" || fork) {
		path, err = options.sessionPath(home, cwd, in, stderr)
		if err != nil {
			return err
		}
	}
	if path != "" {
		if err := rejectJSONLSessionInput(path); err != nil {
			return err
		}
		if !fork {
			actual, detectErr := workspace.DetectEngine(path)
			if detectErr == nil && actual != "durable" {
				return fmt.Errorf("session %q is not a durable SQLite session", path)
			}
			if detectErr != nil && !errors.Is(detectErr, os.ErrNotExist) {
				return detectErr
			}
		}
		if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return err
		}
	}
	allowDeferredModel := mode == "tui" && len(options.args) == 0
	if model == "" {
		existing := source.path
		if existing == "" {
			existing = path
		}
		model, err = savedModelOrError(ctx, existing, !fork, options, registry)
		if err != nil {
			if !allowDeferredModel || !errors.Is(err, errNoEndpointModel) {
				return err
			}
			_, _ = fmt.Fprintf(stderr, "%v; select one with /model\n", err)
		}
	}
	resolvedPol, err := resolvePolicyFromCLI(options, base, home, nil, mode == "tui")
	if err != nil {
		return err
	}
	treeMgr := newSubagentTreeManagerForPolicy(routes.execution(), model, base.CWD, home, resolvedPol.Policy, nil)
	cfg := sdk.Config{CWD: base.CWD, Provider: routes, Controls: controls, Model: model, AutoCompaction: compaction}
	if fork {
		if err := forkSavedSession(ctx, source.path, path, cfg); err != nil {
			return err
		}
	}
	s, err := workspace.OpenWithOptions(ctx, path, "durable", cfg, workspace.Options{
		SessionOptions: treeMgr.SessionOptions(),
	})
	if err != nil {
		return err
	}
	var host *toolHost
	defer func() {
		// Close the workspace first so active tools cancel and drain before MCP clients shut down.
		runErr = errors.Join(runErr, s.Close())
		if host != nil {
			runErr = errors.Join(runErr, host.close())
		}
	}()
	if !s.HasPending() && s.Model() != "" {
		if _, err := registry.Resolve(s.Model()); err != nil {
			if !allowDeferredModel {
				return fmt.Errorf("saved session model: %w", err)
			}
			_, _ = fmt.Fprintf(stderr, "saved session model: %v; select one with /model\n", err)
		}
	}
	var dialogUI *tui.UI
	if mode == "tui" {
		dialogUI = tui.NewUI()
		defer dialogUI.Close()
	}
	commands := &commandSet{
		session: s, routes: routes, dir: options.sessionDir, sessionDir: options.sessionDir, launchCWD: launchCWD, interactive: mode == "tui",
		preferences: settings, tuiModeExplicit: options.tuiModeExplicit,
	}
	if commands.dir == "" {
		commands.dir = sessionDirectory(home, cwd)
	}
	host = &toolHost{cwd: cwd, home: home, options: options, stderr: stderr, target: s, commands: commands, ui: dialogUI, treeMgr: treeMgr}
	commands.host = host
	commands.openProjectSession = host.openProjectSession
	commands.saveTrust = host.saveTrust
	if options.sessionName != "" {
		if err := commands.SetSessionName(options.sessionName); err != nil {
			return err
		}
	}
	if err := host.installExecution(ctx, base, routes, options.sessionTrust, "", nil); err != nil {
		return err
	}
	if mode == "tui" {
		var initial []agent.Message
		if len(options.args) > 0 {
			initial, err = readPrompts("", options.args)
			if err != nil {
				return err
			}
			commands.expandMessageSkills(initial)
		}
		return runTUI(ctx, s, in, out, initial, tui.Options{
			UI: dialogUI, Regular: settings.TUIMode == preferences.Regular,
		}, commands)
	}
	var input []byte
	if !isTerminal(in) {
		input, err = io.ReadAll(in)
		if err != nil {
			return err
		}
	}
	if options.print && len(options.args) == 0 && len(input) == 0 && !s.HasPending() && mode == "text" {
		return nil
	}
	var prompts []agent.Message
	if len(options.args) > 0 || len(input) > 0 || !s.HasPending() {
		prompts, err = readPrompts(string(input), options.args)
		if err != nil {
			return err
		}
	}
	commands.expandMessageSkills(prompts)
	if mode == "json" {
		id := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
		metadata := transcript.TranscriptMetadata{}
		if path != "" {
			metadata, _, err = workspace.ReadTranscriptMetadata(ctx, path)
			if err != nil {
				return err
			}
			id = metadata.ID
		}
		if path == "" {
			id = rand.Text()
		}
		stamp := metadata.Timestamp
		if stamp.IsZero() {
			stamp = time.Now().UTC()
			if entries := s.Entries(); len(entries) > 0 {
				stamp = entries[0].Time
			}
		}
		if metadata.CWD != "" {
			cwd = metadata.CWD
		}
		if err := writeRecord(out, map[string]any{"type": "session", "version": 4, "id": id, "cwd": cwd, "timestamp": stamp}); err != nil {
			return err
		}
	}
	return Print(ctx, s, prompts, out, mode == "json")
}
