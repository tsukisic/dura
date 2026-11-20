package cli

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"time"

	"github.com/charmbracelet/x/term"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/extensions"
	"github.com/tsukisic/gopi/internal/preferences"
	"github.com/tsukisic/gopi/resources"
	"github.com/tsukisic/gopi/rpc"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/session"
	"github.com/tsukisic/gopi/tui"
	"github.com/tsukisic/gopi/workspace"
)

func isTerminal(file *os.File) bool { return term.IsTerminal(file.Fd()) }

func Run(ctx context.Context, args []string, in, out *os.File, stderr io.Writer) error {
	return RunExecutable(ctx, "gopi", args, in, out, stderr)
}

// RunExecutable applies the engine selected by the executable's invocation name.
func RunExecutable(ctx context.Context, executable string, args []string, in, out *os.File, stderr io.Writer) error {
	var engine string
	switch filepath.Base(executable) {
	case "gop":
		engine = "session"
	case "god":
		engine = "durable"
	}
	return run(ctx, args, in, out, stderr, engine, realCacheClock)
}

func run(ctx context.Context, args []string, in, out *os.File, stderr io.Writer, launchEngine string, clock cacheClock) (runErr error) {
	stderr = &synchronizedWriter{Writer: stderr}
	if len(args) > 0 && args[0] == "import-durable" {
		return importDurableCommand(ctx, args[1:], out, stderr)
	}
	if len(args) > 0 && args[0] == "connect" {
		return connectCommand(ctx, args[1:], out, stderr)
	}
	bootstrap, loadExtensions, err := bootstrapOptions(args)
	if err != nil {
		return err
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
	if loadExtensions && !bootstrap.helpRequested && !bootstrap.listModels && bootstrap.sourceFork == "" && bootstrap.session != "" {
		// An explicit existing transcript supplies the workspace before trust
		// and extension flags are resolved. ID lookup retains its fork rules.
		if _, statErr := os.Stat(bootstrap.session); statErr == nil {
			metadata, _, err := workspace.ReadTranscriptMetadata(ctx, bootstrap.session)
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
	var generation *extensionGeneration
	var extensionUI *sdk.UI
	var specs []extensions.Flag
	if loadExtensions {
		bootstrap.sessionTrust, err = bootstrap.startupTrust(ctx, cwd, home, in, out)
		if err != nil {
			return err
		}
		mode := bootstrap.frontendMode(in, out)
		if !bootstrap.listModels && (mode == "tui" || mode == "rpc") {
			extensionUI = sdk.NewUI()
			defer extensionUI.Close()
		}
		inventory, err := bootstrap.loadResourceInventory(cwd, home, bootstrap.sessionTrust == trustAllowed)
		if err != nil {
			return err
		}
		if err := bootstrap.addExtensionPaths(inventory); err != nil {
			return err
		}
		generation, err = startExtensionGeneration(ctx, inventory, extensionUI)
		if err != nil {
			return err
		}
		if generation != nil {
			specs = generation.host.Flags()
			defer func() {
				if generation != nil {
					runErr = errors.Join(runErr, generation.host.Close())
				}
			}()
		}
	}
	options, err := parseOptions(args, stderr, specs, launchEngine)
	if err != nil {
		return err
	}
	options.sessionTrust = bootstrap.sessionTrust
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
		_, err := fmt.Fprintln(out, "gopi", version)
		return err
	}
	mode := options.frontendMode(in, out)
	if handled, err := authCommand(ctx, args, cwd, home, in, out, stderr); handled {
		return err
	}
	if handled, err := mcpCommand(ctx, args, cwd, home, out); handled {
		return err
	}
	if handled, err := packageCommand(ctx, options, cwd, home, in, out); handled {
		return err
	}
	if options.exportPath != "" {
		return exportSaved(ctx, options, out)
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
	if err := refreshModelEndpoints(ctx, options, home, stderr); err != nil {
		return err
	}
	if !options.listModels && !options.explicitEndpoint() {
		options.modelPreferences, err = loadModelPreferences(home)
		if err != nil {
			return err
		}
	}
	routes, model, err := modelSetup(options, cwd, home)
	if err != nil {
		return err
	}
	base, err := options.loadResources(cwd, home)
	if err != nil {
		return err
	}
	if !options.listModels {
		if err := errors.Join(base.Diagnostics...); err != nil {
			fmt.Fprintln(stderr, err)
		}
	}
	catalog, err := generation.discover(ctx, base.CWD, "startup", options.flagOverrides)
	if err != nil {
		return err
	}
	registry := routes.registry.base
	if catalog != nil {
		registry, err = withExtensionModels(registry, catalog.Resources())
		if err != nil {
			return err
		}
	}
	if options.listModels {
		query := strings.ToLower(strings.Join(options.args, " "))
		for _, m := range registry.List() {
			if strings.Contains(strings.ToLower(m.Selector()+" "+m.Name), query) {
				if _, err := fmt.Fprintln(out, m.Selector()); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if routes.direct == nil {
		options.modelPreferences = usableModelPreferences(options.modelPreferences, routes, registry, stderr)
		model, err = options.initialRegistryModel(registry, model)
		if err != nil {
			return err
		}
	}
	model, err = routes.resolveIn(model, registry)
	if err != nil {
		return err
	}
	if routes.direct == nil && options.thinking != "" {
		model, err = registry.SelectModel(model, nil, &options.thinking)
		if err != nil {
			return err
		}
	}
	selector := options.session
	fork := options.sourceFork != ""
	if fork {
		selector = options.sourceFork
	}
	var source sessionMatch
	if selector != "" {
		source, err = options.findSession(home, cwd, selector)
		if err != nil {
			return err
		}
		if source.crossProject && !fork {
			fork, err = confirmSessionFork(in, stderr, source)
			if err != nil || !fork {
				return err
			}
		}
		if !options.engineExplicit {
			options.engine, err = detectEngine(source.path)
			if err != nil {
				return err
			}
		}
	}
	compaction := session.AutoCompactionConfig{ThresholdTokens: options.compactTokens, KeepLast: options.keepMessages}
	if !options.compactTokensExplicit {
		compaction.ModelReserveTokens = 16384
	}
	settings, err := options.configuredPreferences(base)
	if err != nil {
		return err
	}
	controls := session.NewControls(true)
	applyGenerationPreferences(controls, nil, settings)
	cfg := session.Config{CWD: base.CWD, Provider: routes, Controls: controls, Model: model, AutoCompaction: compaction}
	path := source.path
	if !options.ephemeral && (path == "" || fork) {
		path, err = options.sessionPath(home, cwd, in, stderr)
		if err != nil {
			return err
		}
	}
	if !options.engineExplicit && (options.latest || options.resume) {
		options.engine, err = detectEngine(path)
		if err != nil {
			return err
		}
	}
	if path != "" {
		if options.engineExplicit && !fork {
			actual, err := workspace.DetectEngine(path)
			if err == nil && actual != options.engine {
				return fmt.Errorf("session %q uses the %s engine (selected %s). Use --engine %s with --session to open this file", path, actual, options.engine, actual)
			}
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return err
		}
	}
	if fork {
		if err := forkSavedSession(ctx, source.path, path, options.engine, cfg); err != nil {
			return err
		}
	}
	s, err := workspace.Open(ctx, path, options.engine, cfg)
	if err != nil {
		return err
	}
	conversation := cliWorkspace{Workspace: s, routes: routes}
	commands := &commandSet{
		session: s, routes: routes, dir: options.sessionDir, sessionDir: options.sessionDir, launchCWD: launchCWD, ui: extensionUI, interactive: mode == "tui",
		preferences: settings, themeExplicit: options.themeExplicit, tuiModeExplicit: options.tuiModeExplicit,
	}
	if commands.dir == "" {
		commands.dir = sessionDirectory(home, cwd)
	}
	updateCtx, stopUpdates := context.WithCancel(ctx)
	host := &toolHost{cwd: cwd, home: home, options: options, stderr: stderr, provider: cfg.Provider, target: s, commands: commands, ui: extensionUI, cacheClock: clock, updateCtx: updateCtx, stopUpdates: stopUpdates}
	if extensionUI != nil {
		// RPC closes the UI on EOF before draining accepted commands. An
		// extension command can be waiting for its resource update to finish.
		go func() {
			select {
			case <-extensionUI.Done():
				stopUpdates()
			case <-updateCtx.Done():
			}
		}()
	}
	commands.reload = host.reload
	commands.openProjectSession = host.openProjectSession
	commands.saveTrust = host.saveTrust
	commands.mcpHost = host
	defer func() {
		stopUpdates()
		routes.warming.Load().stop()
		runErr = errors.Join(runErr, s.Close())
		runErr = errors.Join(runErr, host.close())
	}()
	if options.sessionName != "" {
		if err := commands.SetSessionName(options.sessionName); err != nil {
			return err
		}
	}
	// install owns the prepared generation from here, including failure cleanup.
	host.mu.Lock()
	err = host.install(ctx, base, generation, catalog, routes.registry.base, registry, options.sessionTrust)
	generation = nil
	host.mu.Unlock()
	conversation.prepareMCP = host.prepareMCP
	commands.resumeSession = conversation.Resume
	if err != nil {
		return err
	}
	scopedModels := options.modelPreferences.ScopedModels
	if options.modelsExplicit {
		scopedModels = splitSelection(options.models)
	}
	if len(scopedModels) != 0 {
		if err := commands.SetScopedModels(scopedModels); err != nil {
			if options.modelsExplicit {
				return err
			}
			fmt.Fprintln(stderr, err)
		}
	}
	if mode == "tui" {
		var initial []agent.Message
		if len(options.args) > 0 {
			initial, err = readPrompts("", options.args)
			if err != nil {
				return err
			}
			commands.expandMessagePrompts(initial)
		}
		return tui.RunWithOptions(ctx, conversation, in, out, initial, tui.Options{
			UI: extensionUI, Regular: settings.TUIMode == preferences.Regular,
		}, commands)
	}
	if mode == "rpc" {
		return rpc.RunWithUI(ctx, conversation, in, out, extensionUI, commands)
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
	commands.expandMessagePrompts(prompts)
	if mode == "json" {
		id := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
		metadata := session.TranscriptMetadata{}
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
		if err := json.NewEncoder(out).Encode(map[string]any{"type": "session", "version": 3, "id": id, "cwd": cwd, "timestamp": stamp}); err != nil {
			return err
		}
	}
	return Print(ctx, conversation, prompts, out, mode == "json")
}
