package memory

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	dataDirEnv       = "DURA_DATA_DIR"
	duraMemoryEnv    = "DURA_MEMORY_DIR"
	controlMemoryEnv = "CONTROL_MEMORY_DIR"

	defaultDBFilename     = "memory.db"
	defaultSocketFilename = "durad.sock"
	defaultConfigFilename = "config.json"

	jevEndpoint = "http://127.0.0.1:3425/v1/systemone"

	intervalLevel = "interval"
	periodLevel   = "period"
	dayLevel      = "day"
)

// Engine is the standalone Dura memory engine owning the SQLite store, Markdown
// projection root, consolidator, and semantic watcher evaluator.
type Engine = MemoryEngine

// EventRecord describes an operational lifecycle event emitted by the memory
// engine (used by durad structured logging / daemon_events).
type EventRecord struct {
	Component string    `json:"component"`
	Kind      string    `json:"kind"`
	Message   string    `json:"message"`
	Err       string    `json:"error,omitempty"`
	At        time.Time `json:"at"`
}

// Item describes one activity source entry inside a desktop activity summary.
type Item struct {
	ID     string `json:"id"`
	Name   string `json:"name,omitempty"`
	Detail string `json:"detail,omitempty"`
	Path   string `json:"path,omitempty"`
}

// Summary is one read-only desktop activity summary window loaded from
// ActivitySummaryDir (produced by Control 1.0).
type Summary struct {
	Level     string    `json:"level"`
	From      time.Time `json:"from"`
	To        time.Time `json:"to"`
	CreatedAt time.Time `json:"createdAt"`
	Model     string    `json:"model"`
	Text      string    `json:"text"`
	Title     string    `json:"title,omitempty"`
	Sources   []Item    `json:"sources,omitempty"`
}

// ActivitySummaryReader loads read-only desktop activity summaries for
// consolidation background evidence.
type ActivitySummaryReader interface {
	ReadSummaries(ctx context.Context) ([]Summary, error)
}

// FileActivitySummaryReader reads Markdown and JSON activity summaries from a
// directory (such as Control 1.0's summaries directory), preferring Markdown
// over JSON for identical (from, to, level) windows and filtering system items.
type FileActivitySummaryReader struct {
	Dir string
}

// ReadSummaries parses all valid summary files under r.Dir. Missing or empty
// Dir cleanly returns an empty slice and nil error.
func (r FileActivitySummaryReader) ReadSummaries(ctx context.Context) ([]Summary, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	dir := strings.TrimSpace(r.Dir)
	if dir == "" {
		return nil, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	type summaryKey struct {
		from  int64
		to    int64
		level string
	}
	loaded := make(map[summaryKey]struct {
		summary    Summary
		isMarkdown bool
	})
	for _, entry := range entries {
		if entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		ext := filepath.Ext(entry.Name())
		if ext != ".md" && ext != ".json" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			continue
		}
		var s Summary
		if ext == ".md" {
			s, err = parseSummaryMarkdown(data)
		} else {
			err = json.Unmarshal(data, &s)
		}
		if err != nil || !s.To.After(s.From) || s.Text == "" || slices.ContainsFunc(s.Sources, systemActivity) {
			continue
		}
		s.Level = summaryLevel(s)
		key := summaryKey{from: s.From.UnixNano(), to: s.To.UnixNano(), level: s.Level}
		if prev, exists := loaded[key]; exists && prev.isMarkdown && ext != ".md" {
			continue
		}
		loaded[key] = struct {
			summary    Summary
			isMarkdown bool
		}{summary: s, isMarkdown: ext == ".md"}
	}
	if len(loaded) == 0 {
		return nil, nil
	}
	out := make([]Summary, 0, len(loaded))
	for _, entry := range loaded {
		out = append(out, entry.summary)
	}
	slices.SortFunc(out, compareSummary)
	return out, nil
}

// Config configures a standalone memory Engine and is persisted in
// <dataDir>/config.json.
type Config struct {
	DataDir                 string                                      `json:"dataDir,omitempty"`
	MemoryDir               string                                      `json:"memoryDir,omitempty"`
	DBPath                  string                                      `json:"dbPath,omitempty"`
	SocketPath              string                                      `json:"socketPath,omitempty"`
	ActivitySummaryDir      string                                      `json:"activitySummaryDir,omitempty"`
	AgentModel              string                                      `json:"agentModel,omitempty"`
	APIBaseURL              string                                      `json:"apiBaseURL,omitempty"`
	APIKey                  string                                      `json:"apiKey,omitempty"`
	JevEndpoint             string                                      `json:"jevEndpoint,omitempty"`
	ConsolidateHours        int                                         `json:"consolidateHours,omitempty"`
	ConsolidateScanSessions bool                                        `json:"consolidateScanSessions,omitempty"`
	WatchCheckMinutes       int                                         `json:"watchCheckMinutes,omitempty"`
	Notifier                func(context.Context, string, string) error `json:"-"`
	OnEvent                 func(EventRecord)                           `json:"-"`
	ActivityReader          ActivitySummaryReader                       `json:"-"`
}

// StatusSnapshot is a point-in-time read-only status summary of the engine.
type StatusSnapshot struct {
	DataDir                 string    `json:"dataDir"`
	MemoryDir               string    `json:"memoryDir"`
	DBPath                  string    `json:"dbPath"`
	SocketPath              string    `json:"socketPath"`
	AgentModel              string    `json:"agentModel"`
	APIBaseURL              string    `json:"apiBaseURL"`
	JevEndpoint             string    `json:"jevEndpoint"`
	ConsolidateHours        int       `json:"consolidateHours"`
	ConsolidateScanSessions bool      `json:"consolidateScanSessions"`
	WatchCheckMinutes       int       `json:"watchCheckMinutes"`
	Consolidating           bool      `json:"consolidating"`
	WatchRunning            bool      `json:"watchRunning"`
	LastConsolidateAt       time.Time `json:"lastConsolidateAt,omitempty"`
	PendingInbox            int       `json:"pendingInbox"`
	EnabledWatchers         int       `json:"enabledWatchers"`
	ActiveRevisions         int       `json:"activeRevisions"`
}

// DefaultDataDir resolves the Dura data directory:
// DURA_DATA_DIR -> os.UserConfigDir()/dura.
func DefaultDataDir() (string, error) {
	return dataRoot()
}

// DefaultMemoryDir resolves the Markdown memory directory:
// DURA_MEMORY_DIR -> CONTROL_MEMORY_DIR -> ~/.agents/memory.
func DefaultMemoryDir() (string, error) {
	return memoryRoot()
}

// DefaultDBPath returns <dataDir>/memory.db.
func DefaultDBPath(dataDir string) string {
	return storePath(dataDir)
}

// DefaultSocketPath returns <dataDir>/durad.sock.
func DefaultSocketPath(dataDir string) string {
	return filepath.Join(dataDir, defaultSocketFilename)
}

// ConfigPath returns <dataDir>/config.json.
func ConfigPath(dataDir string) string {
	return filepath.Join(dataDir, defaultConfigFilename)
}

func dataRoot() (string, error) {
	if path := strings.TrimSpace(os.Getenv(dataDirEnv)); path != "" {
		return path, nil
	}
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "dura"), nil
}

// LoadConfig reads <dataDir>/config.json if present. Missing config.json
// returns a zero Config with nil error.
func LoadConfig(dataDir string) (Config, error) {
	if strings.TrimSpace(dataDir) == "" {
		var err error
		dataDir, err = dataRoot()
		if err != nil {
			return Config{}, err
		}
	}
	path := ConfigPath(dataDir)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Config{}, nil
		}
		return Config{}, fmt.Errorf("read memory config %s: %w", path, err)
	}
	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return Config{}, fmt.Errorf("parse memory config %s: %w", path, err)
	}
	return cfg, nil
}

// SaveConfig atomically persists cfg to <dataDir>/config.json with 0600 mode.
func SaveConfig(dataDir string, cfg Config) error {
	if strings.TrimSpace(dataDir) == "" {
		var err error
		dataDir, err = dataRoot()
		if err != nil {
			return err
		}
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return err
	}
	return saveConfigFile(ConfigPath(dataDir), cfg)
}

func saveConfigFile(path string, cfg Config) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := atomicWriteMode(path, data, 0o600); err != nil {
		return err
	}
	return nil
}

// Open opens a standalone Dura memory Engine from cfg, applying path defaults
// and loading <dataDir>/config.json when fields are not explicitly provided.
func Open(cfg Config) (*Engine, error) {
	resolved, err := resolveEngineConfig(cfg)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(resolved.DataDir, 0o700); err != nil {
		return nil, err
	}
	store, files, err := openMemory(resolved.MemoryDir, resolved.DBPath)
	if err != nil {
		return nil, err
	}
	engine := newMemoryEngine(store, files, resolved.MemoryDir, resolved)
	return engine, nil
}

func resolveEngineConfig(cfg Config) (Config, error) {
	if strings.TrimSpace(cfg.DataDir) == "" {
		dir, err := dataRoot()
		if err != nil {
			return Config{}, err
		}
		cfg.DataDir = dir
	}
	// If the caller did not specify memory/model/schedule fields and a persisted
	// config.json exists in DataDir, use persisted values only for omitted paths
	// or when the caller wants config-backed defaults.
	if strings.TrimSpace(cfg.MemoryDir) == "" {
		dir, err := memoryRoot()
		if err != nil {
			return Config{}, err
		}
		cfg.MemoryDir = dir
	}
	if strings.TrimSpace(cfg.DBPath) == "" {
		cfg.DBPath = storePath(cfg.DataDir)
	}
	if strings.TrimSpace(cfg.SocketPath) == "" {
		cfg.SocketPath = DefaultSocketPath(cfg.DataDir)
	}
	if strings.TrimSpace(cfg.JevEndpoint) == "" {
		if strings.TrimSpace(cfg.APIBaseURL) != "" {
			cfg.JevEndpoint = jevEndpointOf(cfg.APIBaseURL)
		} else {
			cfg.JevEndpoint = jevEndpoint
		}
	}
	if cfg.ActivityReader == nil && strings.TrimSpace(cfg.ActivitySummaryDir) != "" {
		cfg.ActivityReader = FileActivitySummaryReader{Dir: cfg.ActivitySummaryDir}
	}
	return cfg, nil
}

// OpenFromDataDir loads <dataDir>/config.json (if present) and opens the engine.
func OpenFromDataDir(dataDir string) (*Engine, error) {
	if strings.TrimSpace(dataDir) == "" {
		var err error
		dataDir, err = dataRoot()
		if err != nil {
			return nil, err
		}
	}
	cfg, err := LoadConfig(dataDir)
	if err != nil {
		return nil, err
	}
	cfg.DataDir = dataDir
	return Open(cfg)
}

// Close closes the underlying SQLite store cleanly.
func (e *MemoryEngine) Close() error {
	if e == nil || e.store == nil {
		return nil
	}
	err := e.store.close()
	e.store = nil
	return err
}

// Config returns a snapshot of the engine's current configuration.
func (e *MemoryEngine) Config() Config {
	if e == nil {
		return Config{}
	}
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	return e.cfg
}

// UpdateConfig replaces the engine's live runtime configuration.
func (e *MemoryEngine) UpdateConfig(cfg Config) {
	if e == nil {
		return
	}
	e.cfgMu.Lock()
	defer e.cfgMu.Unlock()
	e.cfg = cfg
	if strings.TrimSpace(cfg.JevEndpoint) != "" {
		e.JevEndpoint = cfg.JevEndpoint
	} else if strings.TrimSpace(cfg.APIBaseURL) != "" {
		e.JevEndpoint = jevEndpointOf(cfg.APIBaseURL)
	}
	if strings.TrimSpace(cfg.APIKey) != "" {
		e.JevAPIKey = cfg.APIKey
	}
	if cfg.Notifier != nil {
		e.Notifier = cfg.Notifier
	}
	if cfg.OnEvent != nil {
		e.OnEvent = cfg.OnEvent
	}
	if cfg.ActivityReader != nil {
		e.ActivityReader = cfg.ActivityReader
	} else if strings.TrimSpace(cfg.ActivitySummaryDir) != "" {
		e.ActivityReader = FileActivitySummaryReader{Dir: cfg.ActivitySummaryDir}
	}
}

// StatusSnapshot returns current configuration, activity flags, and store counts.
func (e *MemoryEngine) StatusSnapshot() StatusSnapshot {
	if e == nil {
		return StatusSnapshot{}
	}
	cfg := e.Config()
	model := strings.TrimSpace(cfg.AgentModel)
	if model == "" {
		model = defaultAgentModel
	}
	baseURL := strings.TrimSpace(cfg.APIBaseURL)
	if baseURL == "" {
		baseURL = defaultAPIBaseURL
	}
	jev := strings.TrimSpace(e.JevEndpoint)
	if jev == "" {
		jev = strings.TrimSpace(cfg.JevEndpoint)
	}
	if jev == "" {
		jev = jevEndpointOf(baseURL)
	}
	snap := StatusSnapshot{
		DataDir:                 cfg.DataDir,
		MemoryDir:               e.root,
		DBPath:                  cfg.DBPath,
		SocketPath:              cfg.SocketPath,
		AgentModel:              model,
		APIBaseURL:              baseURL,
		JevEndpoint:             jev,
		ConsolidateHours:        cfg.ConsolidateHours,
		ConsolidateScanSessions: cfg.ConsolidateScanSessions,
		WatchCheckMinutes:       cfg.WatchCheckMinutes,
		Consolidating:           e.consolidating.Load(),
		WatchRunning:            e.watchRunning.Load(),
		LastConsolidateAt:       e.lastConsolidateRun(cfg.ConsolidateScanSessions),
	}
	if e.store != nil && e.store.db != nil {
		_ = e.store.db.QueryRow(`SELECT COUNT(*) FROM inbox WHERE status = 'pending'`).Scan(&snap.PendingInbox)
		_ = e.store.db.QueryRow(`SELECT COUNT(*) FROM watchers WHERE COALESCE(enabled, 1) != 0`).Scan(&snap.EnabledWatchers)
		_ = e.store.db.QueryRow(`SELECT COUNT(*) FROM revisions WHERE status = 'active'`).Scan(&snap.ActiveRevisions)
	}
	return snap
}

func (e *MemoryEngine) readActivitySummaries(ctx context.Context) ([]Summary, error) {
	if e == nil {
		return nil, nil
	}
	e.cfgMu.RLock()
	reader := e.ActivityReader
	if reader == nil && strings.TrimSpace(e.cfg.ActivitySummaryDir) != "" {
		reader = FileActivitySummaryReader{Dir: e.cfg.ActivitySummaryDir}
	}
	e.cfgMu.RUnlock()
	if reader == nil {
		return nil, nil
	}
	return reader.ReadSummaries(ctx)
}

func (e *MemoryEngine) emitEvent(component, kind, message string, err error) {
	if e == nil {
		return
	}
	e.cfgMu.RLock()
	cb := e.OnEvent
	e.cfgMu.RUnlock()
	if cb == nil {
		return
	}
	rec := EventRecord{
		Component: component,
		Kind:      kind,
		Message:   message,
		At:        e.now().UTC(),
	}
	if err != nil {
		rec.Err = err.Error()
	}
	cb(rec)
}

func summaryLevel(s Summary) string {
	if s.Level == "" {
		return intervalLevel
	}
	return s.Level
}

func compareSummary(left, right Summary) int {
	if d := left.From.Compare(right.From); d != 0 {
		return d
	}
	if d := left.To.Compare(right.To); d != 0 {
		return d
	}
	return cmp.Compare(summaryLevel(left), summaryLevel(right))
}

func systemActivity(item Item) bool {
	switch item.ID {
	case "com.apple.loginwindow", "com.apple.ScreenSaver.Engine", "com.apple.screensaver", "local.akane.control":
		return true
	}
	return false
}

func atomicWrite(path string, data []byte) error {
	return atomicWriteMode(path, data, 0o600)
}

func atomicWriteMode(path string, data []byte, perm os.FileMode) (err error) {
	file, err := os.CreateTemp(filepath.Dir(path), ".write-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(file.Name()) }()
	if err = file.Chmod(perm); err != nil {
		_ = file.Close()
		return err
	}
	if _, err = file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	if err = file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

func limitRunes(s string, n int) string {
	runes := []rune(s)
	return string(runes[:min(n, len(runes))])
}

func denyRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

func magpieClient() *http.Client {
	return &http.Client{
		Transport:     &http.Transport{DialContext: (&net.Dialer{Timeout: 3 * time.Second}).DialContext, DisableKeepAlives: true},
		CheckRedirect: denyRedirect,
	}
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(value)
}
