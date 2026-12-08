package daemon

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/memory"
)

const (
	DaemonLockFilename = "durad.lock"
	DaemonSockFilename = "durad.sock"
	ACPSockFilename    = "acp.sock"
	DaemonDBFilename   = "daemon.db"

	defaultOrphanContainerCleanupTimeout = 10 * time.Second
)

// ErrDaemonAlreadyRunning indicates another durad instance holds durad.lock.
var ErrDaemonAlreadyRunning = errors.New("daemon: durad.lock is held by another process")

// DefaultDaemonSocketPath returns <dataDir>/durad.sock.
func DefaultDaemonSocketPath(dataDir string) string {
	return filepath.Join(dataDir, DaemonSockFilename)
}

// DefaultACPSocketPath returns <dataDir>/acp.sock.
func DefaultACPSocketPath(dataDir string) string {
	return filepath.Join(dataDir, ACPSockFilename)
}

// TestHooks provides deterministic fault-injection hooks for E2E crash tests.
type TestHooks struct {
	AfterQueueClaimBeforeDBCreate      func(ev QueueEvent) error
	AfterPromptSubmitBeforeQueueUpdate func(ev QueueEvent) error
}

// Config configures a durad Daemon instance.
type Config struct {
	DataDir                       string
	MemoryDir                     string
	HomeDir                       string
	SessionDir                    string
	DefaultCWD                    string
	DefaultSandboxMode            string // --sandbox override (empty = use settings.json or workspace-write)
	DefaultSandboxBackend         string // --sandbox-backend override (empty = use settings.json or os)
	DefaultNetworkAccess          *bool  // --network-access override (nil = use settings.json or false)
	DefaultSubagents              *bool  // --subagents override (nil = use settings.json or default)
	DefaultSandboxImage           string
	Model                         string
	API                           string
	BaseURL                       string
	APIKey                        string
	MemoryConfig                  *memory.Config
	SessionFactory                SessionFactory
	DisableMemoryLoops            bool
	RetryBaseDelay                time.Duration
	RetryMaxDelay                 time.Duration
	MaxRetryAttempts              int
	TickInterval                  time.Duration
	Stderr                        io.Writer
	OrphanContainerCleanup        func(ctx context.Context) ([]string, error)
	OrphanContainerCleanupTimeout time.Duration
	TestHooks                     TestHooks
}

// StatusResponse is the JSON payload returned by GET /daemon/status.
type StatusResponse struct {
	PID             int                   `json:"pid"`
	StartedAt       string                `json:"startedAt"`
	DataDir         string                `json:"dataDir"`
	DaemonSocket    string                `json:"daemonSocket"`
	ACPSocket       string                `json:"acpSocket"`
	DaemonDB        string                `json:"daemonDb"`
	WriterLockHeld  bool                  `json:"writerLockHeld"`
	OpenACPSessions int                   `json:"openAcpSessions"`
	ActiveACPConns  int                   `json:"activeAcpConns"`
	SupervisedRuns  []SupervisedRun       `json:"supervisedRuns"`
	RunCounts       map[string]int        `json:"runCounts"`
	ScheduledJobs   int                   `json:"scheduledJobs"`
	QueueCounts     map[string]int        `json:"queueCounts"`
	Memory          memory.StatusSnapshot `json:"memory"`
}

// Daemon is the durad background supervisor, scheduler, memory host,
// and multiplexed ACP v1 daemon.
type Daemon struct {
	cfg       Config
	startedAt time.Time

	daemonLock   *os.File
	writerLock   *memory.WriterLock
	memoryEngine *memory.Engine
	store        *Store
	factory      SessionFactory
	registry     *SessionRegistry

	httpListener net.Listener
	httpServer   *http.Server
	acpListener  net.Listener

	loopCtx    context.Context
	loopCancel context.CancelFunc
	wg         sync.WaitGroup

	stderrMu       sync.Mutex
	workerMu       sync.Mutex
	activeWorkers  map[string]bool
	activeQueueEvs map[string]bool

	acpConnMu sync.Mutex
	acpConns  map[net.Conn]struct{}

	closeOnce sync.Once
	closeErr  error
}

// Start acquires durad.lock and memory-writer.lock (in strict order BEFORE
// opening memory.db), opens memory.Engine and daemon.db, binds 0600 durad.sock
// and acp.sock, and starts all background loops.
func Start(ctx context.Context, cfg Config) (*Daemon, error) {
	if strings.TrimSpace(cfg.DataDir) == "" {
		dir, err := memory.DefaultDataDir()
		if err != nil {
			return nil, err
		}
		cfg.DataDir = dir
	}
	absData, err := filepath.Abs(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	cfg.DataDir = absData
	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return nil, fmt.Errorf("daemon: create data dir: %w", err)
	}
	if strings.TrimSpace(cfg.HomeDir) == "" {
		if env := strings.TrimSpace(os.Getenv("DURA_HOME")); env != "" {
			cfg.HomeDir, _ = filepath.Abs(env)
		} else if home, err := os.UserHomeDir(); err == nil {
			cfg.HomeDir = filepath.Join(home, ".dura")
		} else {
			cfg.HomeDir = filepath.Join(cfg.DataDir, "home")
		}
	}
	if cfg.Stderr == nil {
		cfg.Stderr = io.Discard
	}
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = time.Second
	}
	if cfg.RetryBaseDelay <= 0 {
		cfg.RetryBaseDelay = 2 * time.Second
	}
	if cfg.RetryMaxDelay <= 0 {
		cfg.RetryMaxDelay = 60 * time.Second
	}
	if cfg.MaxRetryAttempts <= 0 {
		cfg.MaxRetryAttempts = 5
	}
	if cfg.OrphanContainerCleanupTimeout <= 0 {
		cfg.OrphanContainerCleanupTimeout = defaultOrphanContainerCleanupTimeout
	}

	// Step 1: Acquire single-instance <dataDir>/durad.lock.
	daemonLock, err := acquireDaemonLock(filepath.Join(cfg.DataDir, DaemonLockFilename))
	if err != nil {
		return nil, err
	}
	cleanup := func(e error) (*Daemon, error) {
		_ = releaseDaemonLock(daemonLock)
		return nil, e
	}

	// Step 2: Acquire <dataDir>/memory-writer.lock BEFORE memory.OpenFromDataDir!
	writerLock, err := memory.AcquireWriterLock(cfg.DataDir)
	if err != nil {
		return cleanup(fmt.Errorf("daemon: acquire memory-writer.lock: %w", err))
	}

	// Step 3: Open memory.Engine.
	var memEngine *memory.Engine
	if cfg.MemoryConfig != nil {
		mc := *cfg.MemoryConfig
		mc.DataDir = cfg.DataDir
		if mc.MemoryDir == "" && cfg.MemoryDir != "" {
			mc.MemoryDir = cfg.MemoryDir
		}
		memEngine, err = memory.Open(mc)
	} else if strings.TrimSpace(cfg.MemoryDir) != "" {
		loaded, loadErr := memory.LoadConfig(cfg.DataDir)
		if loadErr != nil {
			_ = writerLock.Release()
			return cleanup(loadErr)
		}
		loaded.DataDir = cfg.DataDir
		loaded.MemoryDir = cfg.MemoryDir
		memEngine, err = memory.Open(loaded)
	} else {
		memEngine, err = memory.OpenFromDataDir(cfg.DataDir)
	}
	if err != nil {
		_ = writerLock.Release()
		return cleanup(fmt.Errorf("daemon: open memory engine: %w", err))
	}

	// Step 4: Open <dataDir>/daemon.db (SQLite WAL, 0600).
	store, err := OpenStore(filepath.Join(cfg.DataDir, DaemonDBFilename))
	if err != nil {
		_ = memEngine.Close()
		_ = writerLock.Release()
		return cleanup(fmt.Errorf("daemon: open daemon.db: %w", err))
	}

	factory := cfg.SessionFactory
	if factory == nil {
		fCfg := StandardFactoryConfig{
			HomeDir:               cfg.HomeDir,
			Model:                 cfg.Model,
			API:                   cfg.API,
			BaseURL:               cfg.BaseURL,
			APIKey:                cfg.APIKey,
			DefaultSandboxMode:    cfg.DefaultSandboxMode,
			DefaultSandboxBackend: cfg.DefaultSandboxBackend,
			DefaultNetworkAccess:  cfg.DefaultNetworkAccess,
			SandboxImage:          cfg.DefaultSandboxImage,
			AutoRetry:             false,
		}
		if cfg.DefaultSubagents != nil {
			fCfg.EnableSubagents = *cfg.DefaultSubagents
			fCfg.EnableSubagentsSet = true
		}
		factory = NewStandardSessionFactory(fCfg)
	}

	// Step 5: Bind 0600 Unix domain sockets (durad.sock + acp.sock).
	duradSock := DefaultDaemonSocketPath(cfg.DataDir)
	acpSock := DefaultACPSocketPath(cfg.DataDir)
	httpLis, err := listenUnix0600(duradSock)
	if err != nil {
		_ = store.Close()
		_ = memEngine.Close()
		_ = writerLock.Release()
		return cleanup(fmt.Errorf("daemon: listen %s: %w", duradSock, err))
	}
	acpLis, err := listenUnix0600(acpSock)
	if err != nil {
		_ = httpLis.Close()
		_ = os.Remove(duradSock)
		_ = store.Close()
		_ = memEngine.Close()
		_ = writerLock.Release()
		return cleanup(fmt.Errorf("daemon: listen %s: %w", acpSock, err))
	}

	loopCtx, loopCancel := context.WithCancel(context.Background())
	d := &Daemon{
		cfg:            cfg,
		startedAt:      time.Now().UTC(),
		daemonLock:     daemonLock,
		writerLock:     writerLock,
		memoryEngine:   memEngine,
		store:          store,
		factory:        factory,
		httpListener:   httpLis,
		acpListener:    acpLis,
		loopCtx:        loopCtx,
		loopCancel:     loopCancel,
		activeWorkers:  make(map[string]bool),
		activeQueueEvs: make(map[string]bool),
		acpConns:       make(map[net.Conn]struct{}),
	}
	d.registry = newSessionRegistry(d, factory)

	// Bridge memory engine operational events into daemon_events.
	curMemCfg := memEngine.Config()
	prevOnEvent := curMemCfg.OnEvent
	curMemCfg.OnEvent = func(rec memory.EventRecord) {
		if prevOnEvent != nil {
			prevOnEvent(rec)
		}
		d.store.RecordEvent(context.Background(), rec.Component, rec.Kind, "", rec.Message, rec.Err, nil)
	}
	memEngine.UpdateConfig(curMemCfg)

	mux := http.NewServeMux()
	memEngine.RegisterHTTPHandlers(mux)
	d.registerDaemonHTTPHandlers(mux)
	d.httpServer = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	d.store.RecordEvent(ctx, "daemon", "started", "", "durad started", "", map[string]any{
		"pid":       os.Getpid(),
		"dataDir":   cfg.DataDir,
		"duradSock": duradSock,
		"acpSock":   acpSock,
	})

	// Launch HTTP server on durad.sock.
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		if err := d.httpServer.Serve(httpLis); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			d.store.RecordEvent(context.Background(), "http", "serve_error", "", "durad.sock server error", err.Error(), nil)
		}
	}()

	// Launch multiplexed ACP v1 server on acp.sock.
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		d.serveACP(acpLis)
	}()

	// Launch background memory consolidation loop (held inside writerLock lifetime!).
	if !cfg.DisableMemoryLoops {
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			memEngine.RunConsolidatorLoop(loopCtx)
		}()
	}

	// Launch Supervisor and Scheduler loops.
	d.wg.Add(2)
	go func() {
		defer d.wg.Done()
		d.runSupervisorLoop(loopCtx)
	}()
	go func() {
		defer d.wg.Done()
		d.runSchedulerLoop(loopCtx)
	}()

	// Launch bounded-timeout orphan Docker container GC asynchronously when
	// configured (production durad wires daemon.DefaultOrphanContainerCleanup in
	// CLI startup; tests leave it nil to stay isolated from host Docker daemons).
	if d.cfg.OrphanContainerCleanup != nil {
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			d.runStartupOrphanContainerCleanup()
		}()
	}

	return d, nil
}

// Run blocks until ctx is canceled, then cleanly shuts down the daemon.
func (d *Daemon) Run(ctx context.Context) error {
	<-ctx.Done()
	return d.Close()
}

// Store returns the underlying daemon.db Store.
func (d *Daemon) Store() *Store { return d.store }

// MemoryEngine returns the hosted memory.Engine.
func (d *Daemon) MemoryEngine() *memory.Engine { return d.memoryEngine }

// Registry returns the multi-connection ACP SessionRegistry.
func (d *Daemon) Registry() *SessionRegistry { return d.registry }

// DataDir returns the daemon's canonical data directory.
func (d *Daemon) DataDir() string { return d.cfg.DataDir }

// DaemonSocketPath returns <dataDir>/durad.sock.
func (d *Daemon) DaemonSocketPath() string { return DefaultDaemonSocketPath(d.cfg.DataDir) }

// ACPSocketPath returns <dataDir>/acp.sock.
func (d *Daemon) ACPSocketPath() string { return DefaultACPSocketPath(d.cfg.DataDir) }

// Status builds a point-in-time operational snapshot of the daemon.
func (d *Daemon) Status(ctx context.Context) (StatusResponse, error) {
	runs, err := d.store.ListSupervisedRuns(ctx)
	if err != nil {
		return StatusResponse{}, err
	}
	runCounts := make(map[string]int)
	for _, r := range runs {
		runCounts[r.State]++
	}
	jobs, err := d.store.ListScheduledJobs(ctx)
	if err != nil {
		return StatusResponse{}, err
	}
	queueEvents, err := d.store.ListQueueEvents(ctx)
	if err != nil {
		return StatusResponse{}, err
	}
	queueCounts := make(map[string]int)
	for _, ev := range queueEvents {
		queueCounts[ev.Status]++
	}
	openSess, activeConns := d.registry.OpenSessionCount()
	return StatusResponse{
		PID:             os.Getpid(),
		StartedAt:       formatTS(d.startedAt),
		DataDir:         d.cfg.DataDir,
		DaemonSocket:    d.DaemonSocketPath(),
		ACPSocket:       d.ACPSocketPath(),
		DaemonDB:        d.store.Path(),
		WriterLockHeld:  d.writerLock != nil,
		OpenACPSessions: openSess,
		ActiveACPConns:  activeConns,
		SupervisedRuns:  runs,
		RunCounts:       runCounts,
		ScheduledJobs:   len(jobs),
		QueueCounts:     queueCounts,
		Memory:          d.memoryEngine.StatusSnapshot(),
	}, nil
}

// Close gracefully stops listeners, cancels background loops, drains all
// goroutines, closes memory.Engine and daemon.db, removes sockets, and ONLY
// THEN releases memory-writer.lock and durad.lock.
func (d *Daemon) Close() error {
	if d == nil {
		return nil
	}
	d.closeOnce.Do(func() {
		var errs []error
		d.store.RecordEvent(context.Background(), "daemon", "stopping", "", "durad shutting down", "", nil)

		// 1. Stop accepting new connections and cancel all loops.
		d.loopCancel()
		if d.acpListener != nil {
			_ = d.acpListener.Close()
		}
		d.closeActiveACPConns()
		if d.httpServer != nil {
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			errs = append(errs, d.httpServer.Shutdown(shutCtx))
			cancel()
		}

		// 2. Drain all background loops (consolidator, supervisor, scheduler, ACP handlers).
		d.wg.Wait()

		// 3. Close any remaining open ACP sessions.
		if d.registry != nil {
			d.registry.CloseAll()
		}

		// 4. Close memory.Engine and daemon.db BEFORE releasing memory-writer.lock!
		if d.memoryEngine != nil {
			errs = append(errs, d.memoryEngine.Close())
		}
		if d.store != nil {
			errs = append(errs, d.store.Close())
		}

		// 5. Remove socket files.
		_ = os.Remove(DefaultDaemonSocketPath(d.cfg.DataDir))
		_ = os.Remove(DefaultACPSocketPath(d.cfg.DataDir))

		// 6. Release memory-writer.lock ONLY AFTER background loops drained and engine.Close() completed!
		if d.writerLock != nil {
			errs = append(errs, d.writerLock.Release())
			d.writerLock = nil
		}

		// 7. Release durad.lock last.
		if d.daemonLock != nil {
			errs = append(errs, releaseDaemonLock(d.daemonLock))
			d.daemonLock = nil
		}
		d.closeErr = errors.Join(errs...)
	})
	return d.closeErr
}

// DefaultOrphanContainerCleanup runs the production Docker orphan container
// cleanup pass wired by durad on startup.
func DefaultOrphanContainerCleanup(ctx context.Context) ([]string, error) {
	return codingtools.CleanupOrphanContainers(ctx, "", codingtools.DockerCleanupOptions{})
}

func (d *Daemon) runStartupOrphanContainerCleanup() {
	cleanupFn := d.cfg.OrphanContainerCleanup
	if cleanupFn == nil {
		return
	}
	timeout := d.cfg.OrphanContainerCleanupTimeout
	if timeout <= 0 {
		timeout = defaultOrphanContainerCleanupTimeout
	}
	cleanupCtx, cancel := context.WithTimeout(d.loopCtx, timeout)
	defer cancel()

	reaped, err := cleanupFn(cleanupCtx)
	if len(reaped) > 0 {
		d.store.RecordEvent(
			context.Background(),
			"daemon",
			"docker_orphans_reaped",
			"",
			fmt.Sprintf("reaped %d orphan Docker container(s)", len(reaped)),
			"",
			map[string]any{
				"count":      len(reaped),
				"containers": reaped,
			},
		)
	}
	if err == nil {
		return
	}
	if errors.Is(err, codingtools.ErrDockerDaemonUnavailable) || errors.Is(err, exec.ErrNotFound) {
		return
	}
	filteredErr := filterShutdownCancelError(err, d.loopCtx.Err() != nil)
	if filteredErr == nil {
		return
	}
	meta := map[string]any{
		"timeoutMs": timeout.Milliseconds(),
	}
	if len(reaped) > 0 {
		meta["reapedCount"] = len(reaped)
		meta["containers"] = reaped
	}
	d.store.RecordEvent(
		context.Background(),
		"daemon",
		"docker_gc_error",
		"",
		"startup orphan Docker container cleanup failed",
		filteredErr.Error(),
		meta,
	)
}

// filterShutdownCancelError drops pure shutdown-induced context.Canceled leaves
// from joined errors while preserving real removal/list errors recorded before
// daemon shutdown.
func filterShutdownCancelError(err error, shuttingDown bool) error {
	if err == nil || !shuttingDown {
		return err
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		var kept []error
		for _, sub := range multi.Unwrap() {
			if sub == nil {
				continue
			}
			if f := filterShutdownCancelError(sub, true); f != nil {
				kept = append(kept, f)
			}
		}
		return errors.Join(kept...)
	}
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

func (d *Daemon) serveACP(lis net.Listener) {
	for {
		conn, err := lis.Accept()
		if err != nil {
			if d.loopCtx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		d.trackACPConn(conn)
		d.wg.Add(1)
		go func(c net.Conn) {
			defer d.wg.Done()
			defer d.untrackACPConn(c)
			defer func() { _ = c.Close() }()
			backend := d.registry.NewConnBackend()
			srv := acp.NewServer(backend, c, c, d.cfg.Stderr)
			_ = srv.Serve(d.loopCtx)
		}(conn)
	}
}

func (d *Daemon) trackACPConn(c net.Conn) {
	d.acpConnMu.Lock()
	d.acpConns[c] = struct{}{}
	d.acpConnMu.Unlock()
}

func (d *Daemon) untrackACPConn(c net.Conn) {
	d.acpConnMu.Lock()
	delete(d.acpConns, c)
	d.acpConnMu.Unlock()
}

func (d *Daemon) closeActiveACPConns() {
	d.acpConnMu.Lock()
	conns := make([]net.Conn, 0, len(d.acpConns))
	for c := range d.acpConns {
		conns = append(conns, c)
	}
	d.acpConnMu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (d *Daemon) recordPersistError(ctx context.Context, component, op, sessionID string, err error, meta map[string]any) {
	if err == nil || d == nil {
		return
	}
	if d.cfg.Stderr != nil {
		d.stderrMu.Lock()
		_, _ = fmt.Fprintf(d.cfg.Stderr, "durad: %s %s failed (session=%s): %v\n", component, op, sessionID, err)
		d.stderrMu.Unlock()
	}
	if d.store != nil {
		evCtx := ctx
		if evCtx == nil || evCtx.Err() != nil {
			evCtx = context.Background()
		}
		evMeta := make(map[string]any, len(meta)+1)
		for k, v := range meta {
			evMeta[k] = v
		}
		evMeta["op"] = op
		d.store.RecordEvent(evCtx, component, "persist_error", sessionID, op+" failed", err.Error(), evMeta)
	}
}

func (d *Daemon) claimBackgroundWorker(sessionID string) bool {
	d.workerMu.Lock()
	defer d.workerMu.Unlock()
	if d.activeWorkers[sessionID] {
		return false
	}
	d.activeWorkers[sessionID] = true
	return true
}

func (d *Daemon) releaseBackgroundWorker(sessionID string) {
	d.workerMu.Lock()
	delete(d.activeWorkers, sessionID)
	d.workerMu.Unlock()
}

func (d *Daemon) isOwnedByBackgroundWorker(sessionID string) bool {
	d.workerMu.Lock()
	defer d.workerMu.Unlock()
	return d.activeWorkers[sessionID]
}

func (d *Daemon) claimQueueEventWorker(eventID string) bool {
	d.workerMu.Lock()
	defer d.workerMu.Unlock()
	if d.activeQueueEvs[eventID] {
		return false
	}
	d.activeQueueEvs[eventID] = true
	return true
}

func (d *Daemon) releaseQueueEventWorker(eventID string) {
	d.workerMu.Lock()
	delete(d.activeQueueEvs, eventID)
	d.workerMu.Unlock()
}

func (d *Daemon) isQueueEventWorkerActive(eventID string) bool {
	d.workerMu.Lock()
	defer d.workerMu.Unlock()
	return d.activeQueueEvs[eventID]
}

func acquireDaemonLock(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("daemon: open %s: %w", path, err)
	}
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			break
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("%s: %w", path, ErrDaemonAlreadyRunning)
		}
		return nil, fmt.Errorf("daemon: flock %s: %w", path, err)
	}
	_ = f.Truncate(0)
	_, _ = fmt.Fprintf(f, "%d\n", os.Getpid())
	return f, nil
}

func releaseDaemonLock(f *os.File) error {
	if f == nil {
		return nil
	}
	opened, err1 := f.Stat()
	current, err2 := os.Stat(f.Name())
	if err1 == nil && err2 == nil && os.SameFile(opened, current) {
		_ = os.Remove(f.Name())
	}
	return errors.Join(syscall.Flock(int(f.Fd()), syscall.LOCK_UN), f.Close())
}

func listenUnix0600(sockPath string) (net.Listener, error) {
	if err := os.Remove(sockPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	lis, err := net.Listen("unix", sockPath)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(sockPath, 0o600); err != nil {
		_ = lis.Close()
		_ = os.Remove(sockPath)
		return nil, err
	}
	return lis, nil
}
