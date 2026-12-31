package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/internal/procmanager"
)

const (
	DaemonLockFilename = "durad.lock"
	DaemonSockFilename = "durad.sock"
	ACPSockFilename    = "acp.sock"
	MemorySockFilename = "memory.sock"
	DaemonDBFilename   = "daemon.db"

	// DefaultMaxConcurrentQueueWorkers bounds concurrently active queue event
	// workers unless Config.MaxConcurrentQueueWorkers overrides it.
	DefaultMaxConcurrentQueueWorkers = 8
)

// ErrDaemonAlreadyRunning indicates another durad instance holds durad.lock.
var ErrDaemonAlreadyRunning = errors.New("daemon: durad.lock is held by another process")

// DefaultDataDir resolves DURA_DATA_DIR or the platform configuration directory.
func DefaultDataDir() (string, error) {
	if dir := strings.TrimSpace(os.Getenv("DURA_DATA_DIR")); dir != "" {
		return dir, nil
	}
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "dura"), nil
}

// DefaultDaemonSocketPath returns <dataDir>/durad.sock.
func DefaultDaemonSocketPath(dataDir string) string {
	return filepath.Join(dataDir, DaemonSockFilename)
}

// DefaultACPSocketPath returns <dataDir>/acp.sock.
func DefaultACPSocketPath(dataDir string) string {
	return filepath.Join(dataDir, ACPSockFilename)
}

// DefaultMemorySocketPath returns <dataDir>/memory.sock.
func DefaultMemorySocketPath(dataDir string) string {
	return filepath.Join(dataDir, MemorySockFilename)
}

// TestHooks provides deterministic fault-injection hooks for E2E crash tests.
type TestHooks struct {
	AfterQueueClaimBeforeDBCreate      func(ev QueueEvent) error
	AfterPromptSubmitBeforeQueueUpdate func(ev QueueEvent) error
	DisableAutoLoopTick                bool
	DisableAutoSchedulerTick           bool
	HTTPShutdownTimeout                time.Duration
	Build                              *BuildIdentity
}

// Config configures a durad Daemon instance.
type Config struct {
	DataDir              string
	HomeDir              string
	SessionDir           string
	DefaultCWD           string
	DefaultSandboxMode   string                    // --sandbox override (empty = use settings.json or workspace-write)
	DefaultNetworkAccess *bool                     // --network-access override (nil = use settings.json or false)
	DefaultSubagents     *bool                     // --subagents override (nil = use settings.json or default)
	InterruptedPolicy    InterruptedRecoveryPolicy // "fail-closed" (default) | "auto-continue"
	Model                string
	API                  string
	BaseURL              string
	APIKey               string
	OpenMemoryHost       func(ctx context.Context, dataDir string) (MemoryHost, error)
	SessionFactory       SessionFactory
	DisableMemoryLoops   bool
	TickInterval         time.Duration
	// MaxConcurrentQueueWorkers limits active queue event workers. Values <= 0
	// use DefaultMaxConcurrentQueueWorkers.
	MaxConcurrentQueueWorkers int
	GatewayAddr               string // optional TCP HTTP+WS+SSE gateway listen address (empty = disabled)
	GatewayToken              string
	GatewayAllowRemote        bool
	GatewayAllowedOrigins     []string
	Stderr                    io.Writer
	TestHooks                 TestHooks
}

// StatusResponse is the JSON payload returned by GET /daemon/status.
type StatusResponse struct {
	BuildIdentity
	ActiveCount         int                       `json:"activeCount"`
	PID                 int                       `json:"pid"`
	StartedAt           string                    `json:"startedAt"`
	DataDir             string                    `json:"dataDir"`
	DaemonSocket        string                    `json:"daemonSocket"`
	ACPSocket           string                    `json:"acpSocket"`
	MemorySocket        string                    `json:"memorySocket,omitempty"`
	GatewayAddr         string                    `json:"gatewayAddr,omitempty"`
	DaemonDB            string                    `json:"daemonDb"`
	WriterLockHeld      bool                      `json:"writerLockHeld"`
	OpenACPSessions     int                       `json:"openAcpSessions"`
	ActiveACPConns      int                       `json:"activeAcpConns"`
	InterruptedPolicy   InterruptedRecoveryPolicy `json:"interruptedPolicy,omitempty"`
	SupervisedRuns      []SupervisedRun           `json:"supervisedRuns"`
	RunCounts           map[string]int            `json:"runCounts"`
	ScheduledJobs       int                       `json:"scheduledJobs"`
	LoopsCount          int                       `json:"loopsCount"`
	QueueCounts         map[string]int            `json:"queueCounts"`
	ActiveProcesses     int                       `json:"activeProcesses"`
	BackgroundProcesses []procmanager.Info        `json:"backgroundProcesses"`
	Memory              json.RawMessage           `json:"memory,omitempty"`
}

// MemoryActiveRevisions is the revision count reported by the optional host.
func (s StatusResponse) MemoryActiveRevisions() int {
	var status struct {
		ActiveRevisions int `json:"activeRevisions"`
	}
	if err := json.Unmarshal(s.Memory, &status); err != nil {
		return 0
	}
	return status.ActiveRevisions
}

// Daemon is the durad background supervisor, scheduler, memory host,
// and multiplexed ACP v1 daemon.
type Daemon struct {
	cfg         Config
	startedAt   time.Time
	build       BuildIdentity
	workMu      sync.Mutex
	stopping    bool
	activeTurns int

	daemonLock *os.File
	memoryHost MemoryHost
	store      *Store
	processes  *procmanager.Manager
	factory    SessionFactory
	registry   *SessionRegistry

	httpServer    *http.Server
	httpGate      httpShutdownGate
	memoryServer  *http.Server
	memoryGate    httpShutdownGate
	gatewayServer *http.Server
	gatewayGate   httpShutdownGate
	gatewayAddr   string
	gatewayToken  string
	eventBus      *EventBus
	acpListener   net.Listener

	loopCtx    context.Context
	loopCancel context.CancelFunc
	wg         sync.WaitGroup

	stderrMu         sync.Mutex
	workerMu         sync.Mutex
	activeWorkers    map[string]bool
	activeQueueSlots map[string]string

	acpConnMu sync.Mutex
	acpConns  map[net.Conn]struct{}

	// gateReevaluated records parked sessions whose beforeTool gates were
	// re-evaluated once by this process, so a restart re-checks policy exactly
	// once and later ticks keep skipping them until their deadline.
	gateReevaluated sync.Map

	// terminalBgChecked caches terminal supervised runs (keyed by sessionID +
	// updatedAt) already verified to have no live background tasks in SQLite,
	// preventing periodic full-table SQLite opens while allowing startup
	// recovery of detached background tasks after daemon restarts.
	terminalBgChecked sync.Map

	// Version-gated idle fast-path for ReconcileSupervisedRuns.
	reconcileCacheMu   sync.Mutex
	reconcileIdleValid bool
	reconcileIdleVer   dbTableVersion
	terminalSweepValid bool
	terminalSweepVer   dbTableVersion

	closeOnce sync.Once
	closeErr  error
}

// Start acquires durad.lock, opens the optional memory host and daemon store,
// then binds the Unix sockets and starts the background loops.
func Start(ctx context.Context, cfg Config) (_ *Daemon, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.DataDir) == "" {
		dir, err := DefaultDataDir()
		if err != nil {
			return nil, err
		}
		cfg.DataDir = dir
	}
	var build BuildIdentity
	if cfg.TestHooks.Build != nil {
		build = *cfg.TestHooks.Build
	} else {
		build, err = CurrentBuild(ctx)
		if err != nil {
			return nil, err
		}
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
			cfg.HomeDir, err = filepath.Abs(env)
			if err != nil {
				return nil, err
			}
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
	interruptedPolicy, err := ParseInterruptedRecoveryPolicy(string(cfg.InterruptedPolicy))
	if err != nil {
		return nil, fmt.Errorf("daemon: invalid interrupted policy: %w", err)
	}
	cfg.InterruptedPolicy = interruptedPolicy
	cfg.GatewayAddr = strings.TrimSpace(cfg.GatewayAddr)
	if cfg.GatewayAddr != "" {
		if err := validateGatewayListenAddr(cfg.GatewayAddr, cfg.GatewayAllowRemote); err != nil {
			return nil, err
		}
	}

	daemonLock, err := acquireDaemonLock(filepath.Join(cfg.DataDir, DaemonLockFilename))
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, releaseDaemonLock(daemonLock))
		}
	}()

	var memoryHost MemoryHost
	if cfg.OpenMemoryHost != nil {
		memoryHost, err = cfg.OpenMemoryHost(ctx, cfg.DataDir)
		if memoryHost != nil {
			defer func() {
				if err != nil {
					err = errors.Join(err, memoryHost.Close())
				}
			}()
		}
		if err != nil {
			return nil, err
		}
	} else {
		_ = removeSocket(DefaultMemorySocketPath(cfg.DataDir))
	}

	store, err := OpenStore(ctx, filepath.Join(cfg.DataDir, DaemonDBFilename))
	if err != nil {
		return nil, fmt.Errorf("daemon: open daemon.db: %w", err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, store.Close())
		}
	}()

	if err = store.recoverProcesses(ctx); err != nil {
		return nil, fmt.Errorf("daemon: recover background process records: %w", err)
	}
	processes := procmanager.New(store)
	factory := cfg.SessionFactory
	if factory == nil {
		fCfg := StandardFactoryConfig{
			HomeDir:              cfg.HomeDir,
			DataDir:              cfg.DataDir,
			Model:                cfg.Model,
			API:                  cfg.API,
			BaseURL:              cfg.BaseURL,
			APIKey:               cfg.APIKey,
			DefaultSandboxMode:   cfg.DefaultSandboxMode,
			DefaultNetworkAccess: cfg.DefaultNetworkAccess,
			AutoRetry:            true,
			processes:            processes,
		}
		if cfg.DefaultSubagents != nil {
			fCfg.EnableSubagents = *cfg.DefaultSubagents
			fCfg.EnableSubagentsSet = true
		}
		factory = NewStandardSessionFactory(fCfg)
	} else if standard, ok := factory.(*StandardSessionFactory); ok {
		fCfg := standard.cfg
		fCfg.processes = processes
		factory = NewStandardSessionFactory(fCfg)
	}

	duradSock := DefaultDaemonSocketPath(cfg.DataDir)
	acpSock := DefaultACPSocketPath(cfg.DataDir)
	httpLis, err := listenUnix0600(ctx, duradSock)
	if err != nil {
		return nil, fmt.Errorf("daemon: listen %s: %w", duradSock, err)
	}
	acpLis, err := listenUnix0600(ctx, acpSock)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("daemon: listen %s: %w", acpSock, err), httpLis.Close(), removeSocket(duradSock))
	}
	var memLis *net.UnixListener
	memSock := ""
	if memoryHost != nil {
		memSock = DefaultMemorySocketPath(cfg.DataDir)
		memLis, err = listenUnix0600(ctx, memSock)
		if err != nil {
			return nil, errors.Join(
				fmt.Errorf("daemon: listen %s: %w", memSock, err),
				acpLis.Close(), httpLis.Close(), removeSocket(acpSock), removeSocket(duradSock),
			)
		}
	}
	cleanupListeners := func() error {
		var errs []error
		if memLis != nil {
			errs = append(errs, memLis.Close(), removeSocket(memSock))
		}
		errs = append(errs, acpLis.Close(), httpLis.Close(), removeSocket(acpSock), removeSocket(duradSock))
		return errors.Join(errs...)
	}

	var (
		gatewayLis   net.Listener
		gatewayAddr  string
		gatewayToken string
	)
	if cfg.GatewayAddr != "" {
		gatewayToken, err = resolveGatewayToken(ctx, cfg.DataDir, cfg.GatewayToken)
		if err != nil {
			return nil, errors.Join(err, cleanupListeners())
		}
		var lc net.ListenConfig
		gatewayLis, err = lc.Listen(ctx, "tcp", cfg.GatewayAddr)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("daemon: listen gateway %s: %w", cfg.GatewayAddr, err), cleanupListeners())
		}
		gatewayAddr = gatewayLis.Addr().String()
	}

	// Run owns the daemon lifetime after setup.
	loopCtx, loopCancel := context.WithCancel(context.WithoutCancel(ctx))
	eventBus := NewEventBus(defaultEventBusBuffer)
	store.SetEventObserver(eventBus.Publish)
	d := &Daemon{
		cfg:              cfg,
		build:            build,
		startedAt:        time.Now().UTC(),
		daemonLock:       daemonLock,
		memoryHost:       memoryHost,
		store:            store,
		processes:        processes,
		factory:          factory,
		eventBus:         eventBus,
		gatewayAddr:      gatewayAddr,
		gatewayToken:     gatewayToken,
		acpListener:      acpLis,
		loopCtx:          loopCtx,
		loopCancel:       loopCancel,
		activeWorkers:    make(map[string]bool),
		activeQueueSlots: make(map[string]string),
		acpConns:         make(map[net.Conn]struct{}),
	}
	d.registry = newSessionRegistry(d, factory)

	mux := http.NewServeMux()
	if memoryHost != nil {
		memoryHost.SetEventSink(func(rec MemoryEvent) {
			d.store.RecordEvent(context.WithoutCancel(loopCtx), rec.Component, rec.Kind, "", rec.Message, rec.Err, nil)
		})
		// Keep /memory/* on durad.sock for compatibility with existing clients,
		// and also serve the dedicated memory.sock used by memory CLI/hooks/MCP.
		memoryHost.RegisterHTTPHandlers(mux)
		memMux := http.NewServeMux()
		memoryHost.RegisterHTTPHandlers(memMux)
		d.memoryServer = &http.Server{
			Handler:           d.memoryGate.wrap(memMux),
			BaseContext:       func(net.Listener) context.Context { return loopCtx },
			ReadHeaderTimeout: 5 * time.Second,
			IdleTimeout:       120 * time.Second,
		}
	}
	d.registerDaemonHTTPHandlers(mux)
	d.httpServer = &http.Server{
		Handler:           d.httpGate.wrap(mux),
		BaseContext:       func(net.Listener) context.Context { return loopCtx },
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	if gatewayLis != nil {
		d.gatewayServer = &http.Server{
			Handler:           d.gatewayGate.wrap(d.newGatewayHandler()),
			BaseContext:       func(net.Listener) context.Context { return loopCtx },
			ReadHeaderTimeout: 5 * time.Second,
			IdleTimeout:       120 * time.Second,
		}
	}

	startMeta := map[string]any{
		"pid":        os.Getpid(),
		"dataDir":    cfg.DataDir,
		"duradSock":  duradSock,
		"acpSock":    acpSock,
		"memorySock": memSock,
	}
	if gatewayAddr != "" {
		startMeta["gatewayAddr"] = gatewayAddr
	}
	d.store.RecordEvent(ctx, "daemon", "started", "", "durad started", "", startMeta)

	// Launch HTTP server on durad.sock.
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		if err := d.httpServer.Serve(httpLis); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			d.store.RecordEvent(context.WithoutCancel(loopCtx), "http", "serve_error", "", "durad.sock server error", err.Error(), nil)
		}
	}()

	if d.gatewayServer != nil {
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			if err := d.gatewayServer.Serve(gatewayLis); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
				d.store.RecordEvent(context.WithoutCancel(loopCtx), "gateway", "serve_error", "", "gateway server error", err.Error(), nil)
			}
		}()
	}

	if d.memoryServer != nil {
		// Launch the dedicated memory HTTP server on memory.sock.
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			if err := d.memoryServer.Serve(memLis); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
				d.store.RecordEvent(context.WithoutCancel(loopCtx), "http", "serve_error", "", "memory.sock server error", err.Error(), nil)
			}
		}()
	}

	// Launch multiplexed ACP v1 server on acp.sock.
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		d.serveACP(acpLis)
	}()

	// The memory host stays open until the background loop has drained.
	if memoryHost != nil && !cfg.DisableMemoryLoops {
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			memoryHost.RunBackgroundLoop(loopCtx)
		}()
	}

	// Launch Supervisor and Scheduler loops.
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		d.runSupervisorLoop(loopCtx)
	}()
	if !cfg.TestHooks.DisableAutoSchedulerTick {
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			d.runSchedulerLoop(loopCtx)
		}()
	}

	return d, nil
}

// Run blocks until ctx is canceled, then cleanly shuts down the daemon.
func (d *Daemon) Run(ctx context.Context) error {
	select {
	case <-ctx.Done():
	case <-d.loopCtx.Done():
	}
	return d.Close()
}

// Store returns the underlying daemon.db Store.
func (d *Daemon) Store() *Store { return d.store }

// MemoryHost returns the optional hosted memory service.
func (d *Daemon) MemoryHost() MemoryHost { return d.memoryHost }

// Registry returns the multi-connection ACP SessionRegistry.
func (d *Daemon) Registry() *SessionRegistry { return d.registry }

// DataDir returns the daemon's canonical data directory.
func (d *Daemon) DataDir() string { return d.cfg.DataDir }

// DaemonSocketPath returns <dataDir>/durad.sock.
func (d *Daemon) DaemonSocketPath() string { return DefaultDaemonSocketPath(d.cfg.DataDir) }

// ACPSocketPath returns <dataDir>/acp.sock.
func (d *Daemon) ACPSocketPath() string { return DefaultACPSocketPath(d.cfg.DataDir) }

// MemorySocketPath returns <dataDir>/memory.sock when a memory host is
// mounted, or "" when the daemon runs with memory disabled.
func (d *Daemon) MemorySocketPath() string {
	if d.memoryHost == nil {
		return ""
	}
	return DefaultMemorySocketPath(d.cfg.DataDir)
}

// GatewayAddr returns the bound TCP address of the optional HTTP+WS+SSE
// gateway, or "" when disabled.
func (d *Daemon) GatewayAddr() string {
	if d == nil {
		return ""
	}
	return d.gatewayAddr
}

// GatewayToken returns the active bearer token for the optional gateway, or ""
// when disabled. Callers must never expose this value in logs or StatusResponse.
func (d *Daemon) GatewayToken() string {
	if d == nil {
		return ""
	}
	return d.gatewayToken
}

// EventBus returns the daemon's in-process event bus.
func (d *Daemon) EventBus() *EventBus {
	if d == nil {
		return nil
	}
	return d.eventBus
}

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
	loopsCount, err := d.store.CountLoops(ctx)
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
	var memoryStatus json.RawMessage
	var writerLockHeld bool
	if d.memoryHost != nil {
		memoryStatus, err = d.memoryHost.StatusSnapshot(ctx)
		if err != nil {
			return StatusResponse{}, fmt.Errorf("daemon: read memory status: %w", err)
		}
		writerLockHeld = d.memoryHost.WriterLockHeld()
	}
	lost, err := d.processes.Lost(ctx, "")
	if err != nil {
		return StatusResponse{}, err
	}
	background := d.processes.Snapshot("", false)
	active := 0
	for _, info := range background {
		if info.Status == procmanager.Running {
			background[active] = info
			active++
		}
	}
	return StatusResponse{
		BuildIdentity:       d.build,
		ActiveCount:         d.activeCount(),
		ActiveProcesses:     active,
		BackgroundProcesses: append(background[:active], lost...),
		PID:                 os.Getpid(),
		StartedAt:           formatTS(d.startedAt),
		DataDir:             d.cfg.DataDir,
		DaemonSocket:        d.DaemonSocketPath(),
		ACPSocket:           d.ACPSocketPath(),
		MemorySocket:        d.MemorySocketPath(),
		GatewayAddr:         d.gatewayAddr,
		DaemonDB:            d.store.Path(),
		WriterLockHeld:      writerLockHeld,
		OpenACPSessions:     openSess,
		ActiveACPConns:      activeConns,
		InterruptedPolicy:   d.cfg.InterruptedPolicy,
		SupervisedRuns:      runs,
		RunCounts:           runCounts,
		ScheduledJobs:       len(jobs),
		LoopsCount:          loopsCount,
		QueueCounts:         queueCounts,
		Memory:              memoryStatus,
	}, nil
}

// Close drains daemon work before closing the memory host and store.
func (d *Daemon) Close() error {
	if d == nil {
		return nil
	}
	d.closeOnce.Do(func() {
		cleanupCtx := context.WithoutCancel(d.loopCtx)
		d.store.RecordEvent(cleanupCtx, "daemon", "stopping", "", "durad shutting down", "", nil)

		d.httpGate.closeGate()
		d.memoryGate.closeGate()
		d.gatewayGate.closeGate()
		d.loopCancel()
		d.eventBus.Close()
		acpCloseErr := d.acpListener.Close()
		connCloseErr := d.closeActiveACPConns()
		shutTimeout := d.cfg.TestHooks.HTTPShutdownTimeout
		if shutTimeout <= 0 {
			shutTimeout = 5 * time.Second
		}
		shutdownHTTP := func(server *http.Server) error {
			if server == nil {
				return nil
			}
			shutCtx, cancel := context.WithTimeout(cleanupCtx, shutTimeout)
			err := server.Shutdown(shutCtx)
			cancel()
			if err != nil {
				err = errors.Join(err, server.Close())
			}
			return err
		}
		httpCloseErr := shutdownHTTP(d.httpServer)
		memoryCloseErr := shutdownHTTP(d.memoryServer)
		gatewayCloseErr := shutdownHTTP(d.gatewayServer)
		d.httpGate.wait()
		d.memoryGate.wait()
		d.gatewayGate.wait()
		d.wg.Wait()
		registryCloseErr := d.registry.CloseAll()

		errs := []error{acpCloseErr, connCloseErr, httpCloseErr, memoryCloseErr, gatewayCloseErr, registryCloseErr, d.processes.Stop(cleanupCtx, "", nil),
			removeSocket(d.DaemonSocketPath()), removeSocket(d.ACPSocketPath())}
		if memSock := d.MemorySocketPath(); memSock != "" {
			errs = append(errs, removeSocket(memSock))
		}
		if d.memoryHost != nil {
			errs = append(errs, d.memoryHost.Close())
		}
		d.store.SetEventObserver(nil)
		d.closeErr = errors.Join(append(errs, d.store.Close(), releaseDaemonLock(d.daemonLock))...)
	})
	return d.closeErr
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
		if !d.trackACPConn(conn) {
			if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				d.recordPersistError(d.loopCtx, "acp", "close_connection", "", err, nil)
			}
			return
		}
		d.wg.Add(1)
		go func(c net.Conn) {
			defer d.wg.Done()
			defer d.untrackACPConn(c)
			defer func() {
				if err := c.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
					d.recordPersistError(d.loopCtx, "acp", "close_connection", "", err, nil)
				}
			}()
			backend := d.registry.NewConnBackend()
			srv := acp.NewServer(backend, c, c, d.cfg.Stderr)
			if err := srv.Serve(d.loopCtx); err != nil && d.loopCtx.Err() == nil {
				d.store.RecordEvent(d.loopCtx, "acp", "serve_error", "", "acp.sock connection error", err.Error(), nil)
			}
		}(conn)
	}
}

func (d *Daemon) trackACPConn(c net.Conn) bool {
	d.acpConnMu.Lock()
	defer d.acpConnMu.Unlock()
	if d.loopCtx.Err() != nil {
		return false
	}
	d.acpConns[c] = struct{}{}
	return true
}

func (d *Daemon) untrackACPConn(c net.Conn) {
	d.acpConnMu.Lock()
	delete(d.acpConns, c)
	d.acpConnMu.Unlock()
}

func (d *Daemon) closeActiveACPConns() error {
	d.acpConnMu.Lock()
	conns := make([]net.Conn, 0, len(d.acpConns))
	for c := range d.acpConns {
		conns = append(conns, c)
	}
	d.acpConnMu.Unlock()
	var errs []error
	for _, c := range conns {
		if err := c.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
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
	d.workMu.Lock()
	defer d.workMu.Unlock()
	if d.stopping {
		return false
	}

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

func (d *Daemon) maxConcurrentQueueWorkers() int {
	if d.cfg.MaxConcurrentQueueWorkers <= 0 {
		return DefaultMaxConcurrentQueueWorkers
	}
	return d.cfg.MaxConcurrentQueueWorkers
}

func (d *Daemon) queueSlotsInUse() int {
	d.workerMu.Lock()
	defer d.workerMu.Unlock()
	return len(d.activeQueueSlots)
}

func (d *Daemon) queueWorkerSlotsExhausted() bool {
	return d.queueSlotsInUse() >= d.maxConcurrentQueueWorkers()
}

func (d *Daemon) claimQueueSlot(slotKey, sessionID string) bool {
	d.workMu.Lock()
	defer d.workMu.Unlock()
	if d.stopping {
		return false
	}

	d.workerMu.Lock()
	defer d.workerMu.Unlock()
	if d.activeQueueSlots == nil {
		d.activeQueueSlots = make(map[string]string)
	}
	if _, active := d.activeQueueSlots[slotKey]; active {
		return false
	}
	if len(d.activeQueueSlots) >= d.maxConcurrentQueueWorkers() {
		return false
	}
	d.activeQueueSlots[slotKey] = sessionID
	return true
}

func (d *Daemon) releaseQueueSlot(slotKey string) {
	d.workerMu.Lock()
	delete(d.activeQueueSlots, slotKey)
	d.workerMu.Unlock()
}

func queueEventSlotKey(eventID string) string { return "event:" + eventID }

func queueSessionSlotKey(sessionID string) string { return "session:" + sessionID }

func (d *Daemon) claimQueueEventWorker(eventID, sessionID string) bool {
	return d.claimQueueSlot(queueEventSlotKey(eventID), sessionID)
}

func (d *Daemon) releaseQueueEventWorker(eventID string) {
	d.releaseQueueSlot(queueEventSlotKey(eventID))
}

func (d *Daemon) isQueueEventWorkerActive(eventID string) bool {
	d.workerMu.Lock()
	defer d.workerMu.Unlock()
	_, active := d.activeQueueSlots[queueEventSlotKey(eventID)]
	return active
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
		closeErr := f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, errors.Join(fmt.Errorf("%s: %w", path, ErrDaemonAlreadyRunning), closeErr)
		}
		return nil, errors.Join(fmt.Errorf("daemon: flock %s: %w", path, err), closeErr)
	}
	if err := f.Truncate(0); err != nil {
		return nil, errors.Join(err, releaseDaemonLock(f))
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, errors.Join(err, releaseDaemonLock(f))
	}
	if _, err := fmt.Fprintf(f, "%d\n", os.Getpid()); err != nil {
		return nil, errors.Join(err, releaseDaemonLock(f))
	}
	return f, nil
}

// Keep durad.lock as a stable inode on disk so concurrent openers always
// contend on the same flock instead of racing across an unlink/recreate boundary.
func releaseDaemonLock(f *os.File) error {
	if f == nil {
		return nil
	}
	return errors.Join(syscall.Flock(int(f.Fd()), syscall.LOCK_UN), f.Close())
}

type httpShutdownGate struct {
	mu       sync.Mutex
	closed   bool
	inFlight sync.WaitGroup
}

func (g *httpShutdownGate) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		if g.closed {
			g.mu.Unlock()
			http.Error(w, "daemon is shutting down", http.StatusServiceUnavailable)
			return
		}
		g.inFlight.Add(1)
		g.mu.Unlock()
		defer g.inFlight.Done()
		next.ServeHTTP(w, r)
	})
}

func (g *httpShutdownGate) closeGate() {
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
}

func (g *httpShutdownGate) wait() {
	g.inFlight.Wait()
}

func removeSocket(sockPath string) error {
	err := os.Remove(sockPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func listenUnix0600(ctx context.Context, sockPath string) (*net.UnixListener, error) {
	if err := removeSocket(sockPath); err != nil {
		return nil, err
	}
	var config net.ListenConfig
	lis, err := config.Listen(ctx, "unix", sockPath)
	if err != nil {
		return nil, err
	}
	unix := lis.(*net.UnixListener)
	unix.SetUnlinkOnClose(false)
	if err := os.Chmod(sockPath, 0o600); err != nil {
		return nil, errors.Join(err, unix.Close(), removeSocket(sockPath))
	}
	return unix, nil
}
