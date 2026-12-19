package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/durable"
)

var (
	ErrSessionInUseByPeers        = errors.New("daemon: session has other attached connections")
	ErrSessionOwnedByWorkers      = errors.New("daemon: session is owned by an active supervisor or queue run")
	ErrNotActiveDriver            = errors.New("daemon: another connection is actively driving this session")
	ErrIncompatibleHostMCP        = errors.New("daemon: incompatible host MCP configuration for shared session")
	ErrIncompatibleAdditionalDirs = errors.New("daemon: incompatible additionalDirectories for shared session")
)

type connAttachment struct {
	connID     string
	mcpHash    string
	mcpServers []acp.MCPServerConfig
	onCleanup  func()
	sideCancel context.CancelFunc
	bridge     acp.ClientBridge
}

type sessionEntry struct {
	mu                 sync.Mutex
	sessionID          string
	sessionDB          string
	journalDir         string
	cwd                string
	session            ManagedSession
	mcpHash            string
	additionalDirsHash string
	ephemeralMCP       bool
	attachedConns      map[string]*connAttachment
	activeDriverConnID string
	turnCancel         context.CancelFunc
	turnDone           chan struct{}
	sideTurns          int
	interactionConnID  string

	deleting           bool
	closed             bool
	retainDetachedWork bool
	detachedDriver     string
	detachedTurnDone   <-chan struct{}
}

// SessionRegistry coordinates multi-connection ACP sessions inside durad with
// pre-mutation close/delete arbitration, single-driver enforcement, and
// cross-process durable.OwnerHandle locking.
type SessionRegistry struct {
	daemon  *Daemon
	factory SessionFactory

	mu       sync.Mutex
	sessions map[string]*sessionEntry
	idLocks  map[string]*sync.Mutex
	connSeq  atomic.Uint64
}

func newSessionRegistry(d *Daemon, factory SessionFactory) *SessionRegistry {
	return &SessionRegistry{
		daemon:   d,
		factory:  factory,
		sessions: make(map[string]*sessionEntry),
		idLocks:  make(map[string]*sync.Mutex),
	}
}

func (r *SessionRegistry) sessionLock(sessionID string) *sync.Mutex {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.idLocks[sessionID]
	if !ok {
		m = &sync.Mutex{}
		r.idLocks[sessionID] = m
	}
	return m
}

func (r *SessionRegistry) nextConnID() string {
	return fmt.Sprintf("conn-%d", r.connSeq.Add(1))
}

// NewConnBackend returns a per-connection acp.Backend (also implementing
// PreMutationSessionController and CancelSessionController) bound to a unique connID.
func (r *SessionRegistry) NewConnBackend() *connACPBackend {
	return &connACPBackend{
		registry: r,
		connID:   r.nextConnID(),
	}
}

// HasOpenSession reports whether sessionID is currently open in the ACP registry.
func (r *SessionRegistry) HasOpenSession(sessionID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.sessions[sessionID]
	if !ok {
		return false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return !e.closed && !e.deleting
}

// OpenSessionCount returns the number of currently open ACP sessions and total attached connections.
func (r *SessionRegistry) OpenSessionCount() (sessions, connections int) {
	r.mu.Lock()
	entries := make([]*sessionEntry, 0, len(r.sessions))
	for _, e := range r.sessions {
		entries = append(entries, e)
	}
	r.mu.Unlock()
	for _, e := range entries {
		e.mu.Lock()
		if !e.closed && !e.deleting {
			sessions++
			connections += len(e.attachedConns)
		}
		e.mu.Unlock()
	}
	return sessions, connections
}

// CloseAll closes all open ACP sessions during daemon shutdown.
func (r *SessionRegistry) CloseAll() error {
	r.mu.Lock()
	entries := make([]*sessionEntry, 0, len(r.sessions))
	for id, e := range r.sessions {
		entries = append(entries, e)
		delete(r.sessions, id)
	}
	r.mu.Unlock()

	var errs []error
	for _, e := range entries {
		e.mu.Lock()
		e.closed = true
		cancel := e.turnCancel
		done := e.turnDone
		sess := e.session
		for _, att := range e.attachedConns {
			if att.sideCancel != nil {
				att.sideCancel()
				att.sideCancel = nil
			}
			if att.onCleanup != nil {
				att.onCleanup()
			}
		}
		e.attachedConns = nil
		e.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		if sess != nil && done != nil {
			sess.Abort()
		}
		if done != nil {
			<-done
		}
		if sess != nil {
			if err := sess.Close(); err != nil {
				errs = append(errs, fmt.Errorf("close ACP session %s: %w", e.sessionID, err))
			}
		}
	}
	return errors.Join(errs...)
}

func (r *SessionRegistry) sessionsRootDir() string {
	if strings.TrimSpace(r.daemon.cfg.SessionDir) != "" {
		return r.daemon.cfg.SessionDir
	}
	return filepath.Join(r.daemon.cfg.HomeDir, "sessions")
}

// NormalizeSessionCWD resolves cwd to a cleaned absolute path and follows
// symlinks when possible so symlink aliases map to the same session bucket.
func NormalizeSessionCWD(cwd string) string {
	cleaned := strings.TrimSpace(cwd)
	if cleaned == "" {
		return ""
	}
	if abs, err := filepath.Abs(cleaned); err == nil {
		cleaned = abs
	}
	if resolved, err := filepath.EvalSymlinks(cleaned); err == nil {
		cleaned = resolved
	}
	return filepath.Clean(cleaned)
}

// SessionDirectory returns the canonical per-CWD session bucket directory
// under <home>/sessions/<basename>-<sha256[:5]> (10 lowercase hex chars).
func SessionDirectory(home, cwd string) string {
	norm := NormalizeSessionCWD(cwd)
	digest := sha256.Sum256([]byte(norm))
	base := filepath.Base(norm)
	if base == "" || base == "." || base == string(filepath.Separator) {
		base = "root"
	}
	return filepath.Join(home, "sessions", fmt.Sprintf("%s-%x", base, digest[:5]))
}

func (r *SessionRegistry) sessionDirForCWD(cwd string) string {
	if strings.TrimSpace(r.daemon.cfg.SessionDir) != "" {
		return r.daemon.cfg.SessionDir
	}
	return SessionDirectory(r.daemon.cfg.HomeDir, cwd)
}

func (r *SessionRegistry) journalDirForSession(sessionDB, cwd string) string {
	sum := sha256.Sum256([]byte(sessionDB + "\x00" + cwd))
	return filepath.Join(r.daemon.cfg.HomeDir, "journals", hex.EncodeToString(sum[:8]))
}

func (r *SessionRegistry) resolveCWD(raw string) (string, error) {
	target := strings.TrimSpace(raw)
	if target == "" {
		target = r.daemon.cfg.DefaultCWD
	}
	if target == "" {
		var err error
		target, err = os.Getwd()
		if err != nil {
			return "", err
		}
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

func validateSessionID(raw string) (string, error) {
	id := strings.TrimSpace(raw)
	if id == "" || strings.ContainsAny(id, `/\`) || strings.Contains(id, "..") {
		return "", fmt.Errorf("invalid sessionId %q", raw)
	}
	return id, nil
}

func (r *SessionRegistry) findSessionFile(ctx context.Context, sessionID, cwd string) (string, error) {
	if run, ok, err := r.daemon.store.GetSupervisedRun(ctx, sessionID); err == nil && ok && run.SessionDB != "" {
		if info, statErr := os.Stat(run.SessionDB); statErr == nil && info.Mode().IsRegular() {
			return run.SessionDB, nil
		}
	}
	fileName := sessionID + ".sqlite"
	if strings.TrimSpace(cwd) != "" {
		if resolved, err := r.resolveCWD(cwd); err == nil {
			cand := filepath.Join(r.sessionDirForCWD(resolved), fileName)
			if info, statErr := os.Stat(cand); statErr == nil && info.Mode().IsRegular() {
				return cand, nil
			}
		}
	}
	if strings.TrimSpace(r.daemon.cfg.SessionDir) != "" {
		cand := filepath.Join(r.daemon.cfg.SessionDir, fileName)
		if info, statErr := os.Stat(cand); statErr == nil && info.Mode().IsRegular() {
			return cand, nil
		}
		return "", acp.ErrSessionNotFound
	}
	root := r.sessionsRootDir()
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
		cand := filepath.Join(root, entry.Name(), fileName)
		if info, statErr := os.Stat(cand); statErr == nil && info.Mode().IsRegular() {
			return cand, nil
		}
	}
	return "", acp.ErrSessionNotFound
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

// acquireSessionOwnership takes the cross-process owner lock for a new session
// file, retrying when a concurrent delete removes the bucket directory.
func (r *SessionRegistry) acquireSessionOwnership(dir, sessionDB string) (*durable.OwnerHandle, error) {
	const maxAttempts = 4
	var err error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if mkErr := os.MkdirAll(dir, 0o700); mkErr != nil {
			return nil, mkErr
		}
		var owner *durable.OwnerHandle
		if owner, err = durable.AcquireOwnership(sessionDB); err == nil {
			return owner, nil
		}
		if (!errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.EINVAL)) || attempt == maxAttempts-1 {
			return nil, err
		}
	}
	return nil, err
}
