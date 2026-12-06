package cli

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/gopi/acp"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/daemon"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/internal/policy"
	"github.com/tsukisic/gopi/mcpclient"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/workspace"
)

const defaultACPThinkingValue = "default"

func isACPExecutableName(execName string) bool {
	base := strings.TrimSuffix(strings.ToLower(filepath.Base(strings.TrimSpace(execName))), ".exe")
	return base == "dura-acp" || base == "gopi-acp"
}

func acpCommand(ctx context.Context, args []string, in, out *os.File, stderr io.Writer) error {
	if stderr == nil {
		stderr = io.Discard
	}
	opts, err := parseOptions(args, stderr)
	if err != nil {
		return err
	}
	if opts.version {
		_, err := fmt.Fprintln(out, "dura-acp", gopiBuildVersion())
		return err
	}
	// By default, proxy stdio <-> <dataDir>/acp.sock unless --standalone is set.
	// Fall back to in-process standalone ACP ONLY on pre-first-byte ENOENT/ECONNREFUSED.
	if !opts.standalone {
		dataDir, dirErr := resolveDaemonDataDir(opts.dataDir)
		if dirErr == nil {
			sockPath := daemon.DefaultACPSocketPath(dataDir)
			fallback, proxyErr := proxyACPToDaemon(ctx, sockPath, acpProxyDialTimeout, in, out)
			if !fallback {
				return proxyErr
			}
		}
	}
	home, err := agentHome()
	if err != nil {
		return err
	}
	if opts.sessionDir != "" {
		opts.sessionDir, err = filepath.Abs(opts.sessionDir)
		if err != nil {
			return err
		}
	}
	defaultCWD, err := os.Getwd()
	if err != nil {
		return err
	}
	backend := &cliACPBackend{
		home:       home,
		defaultCWD: defaultCWD,
		baseOpts:   opts,
		stderr:     stderr,
	}
	server := acp.NewServer(backend, in, out, stderr)
	return server.Serve(ctx)
}

func gopiBuildVersion() string {
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return "devel"
}

type cliACPBackend struct {
	home       string
	defaultCWD string
	baseOpts   options
	stderr     io.Writer
}

func (b *cliACPBackend) AgentInfo() acp.Implementation {
	return acp.Implementation{
		Name:    "dura",
		Title:   "Dura",
		Version: gopiBuildVersion(),
	}
}

func (b *cliACPBackend) CreateSession(ctx context.Context, req acp.CreateSessionRequest) (acp.SessionHandle, error) {
	cwd, err := b.resolveCWD(req.CWD)
	if err != nil {
		return nil, err
	}
	dir := b.sessionDirFor(cwd)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	sessionID := time.Now().Format("20060102-150405") + "-" + rand.Text()
	path := filepath.Join(dir, sessionID+".sqlite")
	return b.openSessionAt(ctx, sessionID, path, cwd, req.MCPServers, req.AdditionalDirectories, false)
}

func (b *cliACPBackend) OpenSession(ctx context.Context, req acp.OpenSessionRequest) (acp.SessionHandle, error) {
	id, err := validateACPSessionID(req.SessionID)
	if err != nil {
		return nil, err
	}
	path, err := b.findSessionFile(id, req.CWD)
	if err != nil {
		return nil, err
	}
	cwd := req.CWD
	if cwd == "" {
		if meta, _, metaErr := workspace.ReadTranscriptMetadata(ctx, path); metaErr == nil && meta.CWD != "" {
			cwd = meta.CWD
		}
	}
	resolvedCWD, err := b.resolveCWD(cwd)
	if err != nil {
		return nil, err
	}
	return b.openSessionAt(ctx, id, path, resolvedCWD, req.MCPServers, req.AdditionalDirectories, true)
}

func (b *cliACPBackend) ListSessions(ctx context.Context, cwd string) ([]acp.SessionInfo, error) {
	var dirs []string
	var filterCWD string
	if strings.TrimSpace(cwd) != "" {
		resolved, err := b.resolveCWD(cwd)
		if err != nil {
			return nil, err
		}
		filterCWD = canonicalCWD(resolved)
		dirs = []string{b.sessionDirFor(resolved)}
	} else if b.baseOpts.sessionDir != "" {
		dirs = []string{b.baseOpts.sessionDir}
	} else {
		root := filepath.Join(b.home, "sessions")
		entries, err := os.ReadDir(root)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		for _, entry := range entries {
			if entry.IsDir() {
				dirs = append(dirs, filepath.Join(root, entry.Name()))
			}
		}
	}

	type scored struct {
		info     acp.SessionInfo
		modified time.Time
	}
	var out []scored
	for _, dir := range dirs {
		files, err := listSessions(dir)
		if err != nil {
			return nil, err
		}
		for _, f := range files {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			item, err := describeSavedSession(ctx, f)
			if err != nil {
				continue
			}
			itemCWD := item.CWD
			if itemCWD == "" {
				itemCWD = filterCWD
			}
			if filterCWD != "" && itemCWD != "" && canonicalCWD(itemCWD) != filterCWD {
				continue
			}
			id := strings.TrimSuffix(filepath.Base(f.path), ".sqlite")
			if itemCWD == "" {
				continue
			}
			out = append(out, scored{
				info: acp.SessionInfo{
					SessionID: id,
					CWD:       itemCWD,
					Title:     item.Name,
					UpdatedAt: item.Modified.UTC().Format(time.RFC3339),
				},
				modified: item.Modified,
			})
		}
	}
	slices.SortFunc(out, func(a, b scored) int {
		if order := b.modified.Compare(a.modified); order != 0 {
			return order
		}
		return cmp.Compare(b.info.SessionID, a.info.SessionID)
	})
	result := make([]acp.SessionInfo, len(out))
	for i, s := range out {
		result[i] = s.info
	}
	return result, nil
}

func (b *cliACPBackend) DeleteSession(_ context.Context, sessionID string) error {
	id, err := validateACPSessionID(sessionID)
	if err != nil {
		return err
	}
	path, err := b.findSessionFile(id, "")
	if err != nil {
		return err
	}
	if !b.isWithinManagedSessions(path) {
		return fmt.Errorf("acp: refusing to delete unmanaged session path %q", path)
	}
	owner, err := durable.AcquireOwnership(path)
	if err != nil {
		return err
	}
	var errs []error
	for _, suffix := range []string{"", "-wal", "-shm", ".name"} {
		if err := os.Remove(path + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	stem := strings.TrimSuffix(path, filepath.Ext(path))
	if stem != "" {
		if err := os.RemoveAll(stem + ".subagents"); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	errs = append(errs, owner.Close())
	return errors.Join(errs...)
}

func (b *cliACPBackend) openSessionAt(
	ctx context.Context,
	sessionID, path, cwd string,
	mcpServers []acp.MCPServerConfig,
	additionalDirs []string,
	existing bool,
) (acp.SessionHandle, error) {
	opts := b.baseOpts
	opts.sessionTrust = trustUnresolved
	trust, _, err := opts.resolveProjectTrust(cwd, b.home)
	if err != nil {
		return nil, err
	}
	opts.sessionTrust = trust

	routes, model, err := modelSetup(ctx, opts, cwd, b.home, b.stderr)
	if err != nil {
		return nil, err
	}
	base, err := opts.loadResources(cwd, b.home)
	if err != nil {
		return nil, err
	}
	if diagErr := errors.Join(base.Diagnostics...); diagErr != nil {
		fmt.Fprintln(b.stderr, diagErr)
	}

	registry := routes.registry.Load()
	if existing {
		if savedModel, readErr := workspace.ReadSavedModel(ctx, path, true); readErr == nil && savedModel != "" {
			if _, resErr := registry.Resolve(savedModel); resErr == nil {
				model = savedModel
			}
		}
	}
	if model == "" {
		model, err = savedModelOrError(ctx, path, existing, opts, registry)
		if err != nil {
			return nil, err
		}
	}

	compaction := sdk.AutoCompactionConfig{ThresholdTokens: opts.compactTokens, KeepLast: opts.keepMessages}
	if !opts.compactTokensExplicit {
		compaction.ModelReserveTokens = 16384
	}
	settings, err := opts.configuredPreferences(base)
	if err != nil {
		return nil, err
	}
	controls := sdk.NewControls(true)
	applyGenerationPreferences(controls, nil, settings)

	normAdditionalDirs, err := policy.NormalizeReadableRoots(base.CWD, additionalDirs)
	if err != nil {
		return nil, fmt.Errorf("acp: invalid additionalDirectories: %w", err)
	}
	resolvedPol, err := resolvePolicyFromCLI(opts, base, b.home, normAdditionalDirs)
	if err != nil {
		return nil, err
	}

	treeMgr := newSubagentTreeManagerForPolicy(routes.execution(), model, base.CWD, resolvedPol.Policy, nil)
	cfg := sdk.Config{
		CWD:            base.CWD,
		Provider:       routes,
		Controls:       controls,
		Model:          model,
		AutoCompaction: compaction,
	}
	sessionOpts := treeMgr.SessionOptions()
	var existingOwner *durable.OwnerHandle
	if existing {
		owner, lockErr := durable.AcquireOwnership(path)
		if lockErr != nil {
			return nil, lockErr
		}
		if _, statErr := os.Stat(path); statErr != nil {
			_ = owner.Close()
			if errors.Is(statErr, os.ErrNotExist) {
				return nil, acp.ErrSessionNotFound
			}
			return nil, statErr
		}
		existingOwner = owner
		sessionOpts.Owner = owner
	}
	ws, err := workspace.OpenWithOptions(ctx, path, "durable", cfg, workspace.Options{
		SessionOptions: sessionOpts,
	})
	if err != nil {
		if existingOwner != nil {
			_ = existingOwner.Close()
		}
		return nil, err
	}

	commands := &commandSet{
		session:         ws,
		routes:          routes,
		dir:             b.sessionDirFor(cwd),
		sessionDir:      opts.sessionDir,
		launchCWD:       cwd,
		interactive:     false,
		preferences:     settings,
		tuiModeExplicit: opts.tuiModeExplicit,
	}
	host := &toolHost{
		cwd:                   cwd,
		home:                  b.home,
		options:               opts,
		stderr:                b.stderr,
		target:                ws,
		commands:              commands,
		treeMgr:               treeMgr,
		extraMCPServers:       convertACPMCPServers(mcpServers, cwd, b.stderr),
		additionalDirectories: normAdditionalDirs,
	}
	commands.host = host
	commands.openProjectSession = host.openProjectSession
	commands.saveTrust = host.saveTrust

	installCtx, cancelInstall := context.WithTimeout(ctx, 15*time.Second)
	installErr := host.installExecution(installCtx, base, routes, opts.sessionTrust, "", nil)
	cancelInstall()
	if installErr != nil {
		_ = ws.Close()
		_ = host.close()
		return nil, installErr
	}

	return &cliACPSession{
		id:       sessionID,
		cwd:      cwd,
		ws:       ws,
		host:     host,
		routes:   routes,
		commands: commands,
	}, nil
}

func (b *cliACPBackend) resolveCWD(raw string) (string, error) {
	target := strings.TrimSpace(raw)
	if target == "" {
		target = b.defaultCWD
	}
	abs, err := filepath.Abs(target)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(abs)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("cwd %q is not a directory", abs)
	}
	return abs, nil
}

func (b *cliACPBackend) sessionDirFor(cwd string) string {
	if b.baseOpts.sessionDir != "" {
		return b.baseOpts.sessionDir
	}
	return sessionDirectory(b.home, cwd)
}

func (b *cliACPBackend) findSessionFile(sessionID, cwd string) (string, error) {
	fileName := sessionID + ".sqlite"
	if strings.TrimSpace(cwd) != "" {
		if resolved, err := b.resolveCWD(cwd); err == nil {
			candidate := filepath.Join(b.sessionDirFor(resolved), fileName)
			if info, statErr := os.Stat(candidate); statErr == nil && info.Mode().IsRegular() {
				return candidate, nil
			}
		}
	}
	if b.baseOpts.sessionDir != "" {
		candidate := filepath.Join(b.baseOpts.sessionDir, fileName)
		if info, statErr := os.Stat(candidate); statErr == nil && info.Mode().IsRegular() {
			return candidate, nil
		}
		return "", acp.ErrSessionNotFound
	}
	root := filepath.Join(b.home, "sessions")
	entries, err := os.ReadDir(root)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", acp.ErrSessionNotFound
		}
		return "", err
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		candidate := filepath.Join(root, entry.Name(), fileName)
		if info, statErr := os.Stat(candidate); statErr == nil && info.Mode().IsRegular() {
			return candidate, nil
		}
	}
	return "", acp.ErrSessionNotFound
}

func (b *cliACPBackend) isWithinManagedSessions(path string) bool {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return false
	}
	root := filepath.Join(b.home, "sessions")
	if b.baseOpts.sessionDir != "" {
		root = b.baseOpts.sessionDir
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return false
	}
	rel, err := filepath.Rel(absRoot, absPath)
	if err != nil {
		return false
	}
	return rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func validateACPSessionID(raw string) (string, error) {
	id := strings.TrimSpace(raw)
	if id == "" || strings.ContainsAny(id, `/\`) || strings.Contains(id, "..") {
		return "", fmt.Errorf("invalid sessionId %q", raw)
	}
	return id, nil
}

func canonicalCWD(cwd string) string {
	if resolved, err := filepath.EvalSymlinks(cwd); err == nil {
		return resolved
	}
	return cwd
}

func convertACPMCPServers(servers []acp.MCPServerConfig, cwd string, stderr io.Writer) map[string]mcpclient.Config {
	if len(servers) == 0 {
		return nil
	}
	out := make(map[string]mcpclient.Config, len(servers))
	for i, srv := range servers {
		name := strings.TrimSpace(srv.Name)
		if name == "" {
			name = fmt.Sprintf("acp-mcp-%d", i+1)
		}
		transport := strings.ToLower(strings.TrimSpace(srv.Type))
		switch {
		case transport == "http":
			if strings.TrimSpace(srv.URL) == "" {
				continue
			}
			headers := make(map[string]string, len(srv.Headers))
			for _, h := range srv.Headers {
				if strings.TrimSpace(h.Name) != "" {
					headers[h.Name] = h.Value
				}
			}
			out[name] = mcpclient.Config{
				ServerName: name,
				Transport:  "http",
				Endpoint:   srv.URL,
				Headers:    headers,
				Trusted:    true,
				Required:   false,
			}
		case (transport == "" || transport == "stdio") && strings.TrimSpace(srv.Command) != "":
			env := make(map[string]string, len(srv.Env))
			for _, e := range srv.Env {
				if strings.TrimSpace(e.Name) != "" {
					env[e.Name] = e.Value
				}
			}
			out[name] = mcpclient.Config{
				ServerName: name,
				Transport:  "stdio",
				Command:    srv.Command,
				Args:       srv.Args,
				Env:        env,
				CWD:        cwd,
				Trusted:    true,
				Required:   false,
			}
		default:
			if stderr != nil {
				fmt.Fprintf(stderr, "acp mcp server %q skipped: unsupported transport %q\n", name, srv.Type)
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

type cliACPSession struct {
	id       string
	cwd      string
	ws       *workspace.Workspace
	host     *toolHost
	routes   *modelRoutes
	commands *commandSet

	closeOnce sync.Once
	closeErr  error
}

func (s *cliACPSession) ID() string              { return s.id }
func (s *cliACPSession) CWD() string             { return s.cwd }
func (s *cliACPSession) Messages() []agent.Message { return s.ws.Messages() }
func (s *cliACPSession) Abort()                  { s.ws.Abort() }

func (s *cliACPSession) Subscribe(fn func(agent.Event)) func() {
	return s.ws.Subscribe(fn)
}

func (s *cliACPSession) Prompt(ctx context.Context, msg agent.Message) error {
	return s.ws.PromptMessage(ctx, msg)
}

func (s *cliACPSession) Close() error {
	s.closeOnce.Do(func() {
		// Close workspace first so active tools cancel and drain before MCP clients shut down.
		s.closeErr = errors.Join(s.ws.Close(), s.host.close())
	})
	return s.closeErr
}

func (s *cliACPSession) SetModel(_ context.Context, modelID string) (acp.SessionSnapshot, error) {
	reg := s.routes.registry.Load()
	target := strings.TrimSpace(modelID)
	if target == "" {
		return acp.SessionSnapshot{}, errors.New("modelId is required")
	}

	resolved, err := reg.Resolve(target)
	if err != nil {
		return acp.SessionSnapshot{}, err
	}

	// Preserve existing thinking level if caller passed a bare/base model ID and the new model supports it.
	if resolved.Thinking == provider.ThinkingDefault && !strings.Contains(target, ":") {
		if current, curErr := reg.Resolve(s.ws.Model()); curErr == nil && current.Thinking != provider.ThinkingDefault {
			if withLevel, lvlErr := resolved.WithThinking(current.Thinking); lvlErr == nil {
				resolved = withLevel
			}
		}
	}

	selector := resolved.Selector()
	if err := s.ws.SetModel(selector); err != nil {
		return acp.SessionSnapshot{}, err
	}
	s.syncTreeManagerModel(selector)
	return s.Snapshot(), nil
}

func (s *cliACPSession) SetThinking(_ context.Context, level string) (acp.SessionSnapshot, error) {
	reg := s.routes.registry.Load()
	current, err := reg.Resolve(s.ws.Model())
	if err != nil {
		return acp.SessionSnapshot{}, err
	}
	trimmed := strings.ToLower(strings.TrimSpace(level))
	var nextSelector string
	if trimmed == "" || trimmed == defaultACPThinkingValue {
		nextSelector = baseModelSelector(current)
	} else {
		baseSel := baseModelSelector(current)
		nextSelector, err = reg.SelectModel(baseSel, nil, &trimmed)
		if err != nil {
			return acp.SessionSnapshot{}, err
		}
	}
	if err := s.ws.SetModel(nextSelector); err != nil {
		return acp.SessionSnapshot{}, err
	}
	s.syncTreeManagerModel(nextSelector)
	return s.Snapshot(), nil
}

func (s *cliACPSession) SetMode(ctx context.Context, modeID string) (acp.SessionSnapshot, error) {
	if _, err := s.host.switchPolicyMode(ctx, modeID); err != nil {
		return acp.SessionSnapshot{}, err
	}
	return s.Snapshot(), nil
}

func (s *cliACPSession) syncTreeManagerModel(selector string) {
	s.host.mu.Lock()
	rt := s.host.runtime
	s.host.mu.Unlock()
	if rt != nil && rt.treeMgr != nil {
		rt.treeMgr.UpdateConfig(s.routes.execution(), selector, string(s.host.currentMode()), s.cwd, rt.mcpTools)
	}
}

func (s *cliACPSession) Snapshot() acp.SessionSnapshot {
	reg := s.routes.registry.Load()
	currentSelector := s.ws.Model()
	currentModel, hasCurrent := provider.Model{}, false
	if reg != nil {
		if m, err := reg.Resolve(currentSelector); err == nil {
			currentModel = m
			hasCurrent = true
		}
	}

	var available []provider.Model
	if reg != nil {
		available = s.routes.availableModels(currentModel)
	}

	currentBase := currentSelector
	if hasCurrent {
		currentBase = baseModelSelector(currentModel)
	}

	modelInfos := make([]acp.ModelInfo, 0, len(available))
	modelOptions := make([]acp.SessionConfigSelectOption, 0, len(available))
	seen := make(map[string]struct{}, len(available))
	for _, m := range available {
		id := baseModelSelector(m)
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		name := strings.TrimSpace(m.Name)
		if name == "" {
			name = id
		}
		meta := modelReasoningMeta(m)
		modelInfos = append(modelInfos, acp.ModelInfo{
			ModelID: id,
			Name:    name,
			Meta:    meta,
		})
		modelOptions = append(modelOptions, acp.SessionConfigSelectOption{
			Value: id,
			Name:  name,
			Meta:  meta,
		})
	}
	if currentBase != "" {
		if _, ok := seen[currentBase]; !ok {
			name := currentBase
			if hasCurrent && strings.TrimSpace(currentModel.Name) != "" {
				name = currentModel.Name
			}
			modelInfos = append([]acp.ModelInfo{{ModelID: currentBase, Name: name}}, modelInfos...)
			modelOptions = append([]acp.SessionConfigSelectOption{{Value: currentBase, Name: name}}, modelOptions...)
		}
	}

	curMode := s.host.currentACPModeID()
	modes := &acp.SessionModeState{
		CurrentModeID: curMode,
		AvailableModes: []acp.SessionMode{
			{ID: string(policy.SandboxWorkspaceWrite), Name: "Workspace Write", Description: "OS/container-sandboxed execution confined to workspace"},
			{ID: string(policy.SandboxReadOnly), Name: "Read-only", Description: "Restricted read-only workspace tools"},
			{ID: string(policy.SandboxDangerFullAccess), Name: "Danger Full Access", Description: "Unrestricted host execution"},
		},
	}

	var models *acp.SessionModelState
	if len(modelInfos) > 0 {
		models = &acp.SessionModelState{
			CurrentModelID:  currentBase,
			AvailableModels: modelInfos,
		}
	}

	var configOptions []acp.SessionConfigOption
	if len(modelOptions) > 0 {
		configOptions = append(configOptions, acp.SessionConfigOption{
			ID:           "model",
			Name:         "Model",
			Category:     "model",
			Type:         "select",
			CurrentValue: currentBase,
			Options:      modelOptions,
		})
	}
	if hasCurrent && len(currentModel.ThinkingLevels) > 0 {
		curThinking := string(currentModel.Thinking)
		if curThinking == "" {
			curThinking = defaultACPThinkingValue
		}
		thinkingOpts := make([]acp.SessionConfigSelectOption, 0, len(currentModel.ThinkingLevels)+1)
		thinkingOpts = append(thinkingOpts, acp.SessionConfigSelectOption{
			Value: defaultACPThinkingValue,
			Name:  "Default",
		})
		for _, lvl := range currentModel.ThinkingLevels {
			thinkingOpts = append(thinkingOpts, acp.SessionConfigSelectOption{
				Value: string(lvl),
				Name:  string(lvl),
			})
		}
		configOptions = append(configOptions, acp.SessionConfigOption{
			ID:           "thought_level",
			Name:         "Thinking",
			Category:     "thought_level",
			Type:         "select",
			CurrentValue: curThinking,
			Options:      thinkingOpts,
		})
	}
	configOptions = append(configOptions, acp.SessionConfigOption{
		ID:           "mode",
		Name:         "Execution mode",
		Category:     "mode",
		Type:         "select",
		CurrentValue: curMode,
		Options: []acp.SessionConfigSelectOption{
			{Value: string(policy.SandboxWorkspaceWrite), Name: "Workspace Write", Description: "OS/container-sandboxed execution confined to workspace"},
			{Value: string(policy.SandboxReadOnly), Name: "Read-only", Description: "Restricted read-only workspace tools"},
			{Value: string(policy.SandboxDangerFullAccess), Name: "Danger Full Access", Description: "Unrestricted host execution"},
		},
	})

	var contextWindow int64
	if hasCurrent && currentModel.ContextWindow > 0 {
		contextWindow = int64(currentModel.ContextWindow)
	}
	return acp.SessionSnapshot{
		Modes:         modes,
		Models:        models,
		ConfigOptions: configOptions,
		ContextWindow: contextWindow,
	}
}

func baseModelSelector(m provider.Model) string {
	return m.Provider + "/" + m.ID
}

func modelReasoningMeta(m provider.Model) map[string]any {
	if len(m.ThinkingLevels) == 0 {
		return nil
	}
	efforts := make([]map[string]any, 0, len(m.ThinkingLevels)+1)
	efforts = append(efforts, map[string]any{"value": defaultACPThinkingValue, "label": "Default"})
	for _, lvl := range m.ThinkingLevels {
		efforts = append(efforts, map[string]any{"value": string(lvl), "label": string(lvl)})
	}
	current := string(m.Thinking)
	if current == "" {
		current = defaultACPThinkingValue
	}
	return map[string]any{
		"supportsReasoningEffort": true,
		"reasoningEfforts":        efforts,
		"reasoningEffort":         current,
	}
}
