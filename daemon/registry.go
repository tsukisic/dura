package daemon

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
	"github.com/tsukisic/dura/workspace"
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

// CreateSession opens a brand new supervised session and attaches connID.
func (r *SessionRegistry) CreateSession(ctx context.Context, connID string, req acp.CreateSessionRequest) (acp.SessionHandle, error) {
	cwd, err := r.resolveCWD(req.CWD)
	if err != nil {
		return nil, err
	}
	dir := r.sessionDirForCWD(cwd)
	sessionID := time.Now().Format("20060102-150405") + "-" + rand.Text()
	sessionDB := filepath.Join(dir, sessionID+".sqlite")
	journalDir := r.journalDirForSession(sessionDB, cwd)

	additionalDirs, err := policy.NormalizeReadableRoots(cwd, req.AdditionalDirectories)
	if err != nil {
		return nil, fmt.Errorf("daemon: invalid additionalDirectories: %w", err)
	}

	opts := acp.LocalSessionOptions{}
	if req.Local != nil {
		opts = *req.Local
	}
	if opts.Sandbox != "" {
		if _, err := policy.ParseSandboxMode(opts.Sandbox); err != nil {
			return nil, err
		}
	}
	if opts.Approval != "" {
		if _, err := policy.ParseApprovalMode(opts.Approval); err != nil {
			return nil, err
		}
	}
	owner, err := r.acquireSessionOwnership(dir, sessionDB)
	if err != nil {
		return nil, err
	}

	execMode := firstNonEmpty(opts.Sandbox, r.daemon.cfg.DefaultSandboxMode)
	sess, err := r.factory.OpenSession(ctx, SessionOpenParams{
		SessionID:    sessionID,
		SessionDB:    sessionDB,
		JournalDir:   journalDir,
		CWD:          cwd,
		Source:       "acp",
		ExecMode:     execMode,
		Model:        firstNonEmpty(opts.Model, r.daemon.cfg.Model),
		approvalMode: opts.Approval, projectTrusted: opts.ProjectTrusted, networkAccess: opts.Network, subagents: opts.Subagents,
		MCPServers:            req.MCPServers,
		AdditionalDirectories: additionalDirs,
		ClientCapabilities:    req.ClientCapabilities,
		defaultApprovalMode:   policy.ApprovalExternal,
		approvalStore:         r.daemon.store,
		Owner:                 owner,
	})
	if err != nil {
		_ = owner.Close()
		return nil, err
	}

	mcpHash := canonicalMCPHash(req.MCPServers)
	additionalDirsHash := policy.CanonicalDirsHash(additionalDirs)
	ephemeralMCP := len(req.MCPServers) > 0
	entry := &sessionEntry{
		sessionID:          sessionID,
		sessionDB:          sessionDB,
		journalDir:         journalDir,
		cwd:                cwd,
		session:            sess,
		mcpHash:            mcpHash,
		additionalDirsHash: additionalDirsHash,
		ephemeralMCP:       ephemeralMCP,
		attachedConns:      map[string]*connAttachment{connID: {connID: connID, mcpHash: mcpHash, mcpServers: slices.Clone(req.MCPServers)}},
	}

	r.mu.Lock()
	r.sessions[sessionID] = entry
	r.mu.Unlock()

	snapVer, snapJSON := extractPolicySnapshot(sess)
	if err := r.daemon.store.UpsertSupervisedRun(ctx, SupervisedRun{
		SessionID:               sessionID,
		SessionDB:               sessionDB,
		JournalDir:              journalDir,
		CWD:                     cwd,
		Source:                  "acp",
		State:                   RunStateIdle,
		Model:                   sess.Model(),
		ApprovalMode:            extractApprovalMode(sess),
		ActiveExecMode:          sess.ExecMode(),
		ActiveSandboxPolicyJSON: sess.SandboxPolicyJSON(),
		PolicySnapshotVersion:   snapVer,
		ActivePolicyJSON:        snapJSON,
		EphemeralMCPBound:       ephemeralMCP,
	}); err != nil {
		r.daemon.recordPersistError(ctx, "acp", "UpsertSupervisedRun", sessionID, err, nil)
	}
	r.daemon.store.RecordEvent(ctx, "acp", "session_created", sessionID, "created ACP session", "", map[string]any{"cwd": cwd, "connId": connID})

	return &connSessionHandle{
		registry: r,
		entry:    entry,
		connID:   connID,
	}, nil
}

// forkSource is the read-only view of a session a fork branches from.
type forkSource struct {
	entries      []transcript.Entry
	head         string
	cwd          string
	model        string
	execMode     string
	approvalMode string
}

// ForkSession creates a brand new session seeded with the active branch of
// sessionID. The source session is only read: neither its transcript nor its
// ownership lock is touched.
func (r *SessionRegistry) ForkSession(ctx context.Context, connID string, req acp.ForkSessionRequest) (acp.SessionHandle, error) {
	srcID, err := validateSessionID(req.SessionID)
	if err != nil {
		return nil, err
	}
	srcMu := r.sessionLock(srcID)
	srcMu.Lock()
	src, err := r.readForkSource(ctx, srcID, req.CWD)
	srcMu.Unlock()
	if err != nil {
		return nil, err
	}
	head := src.head
	if req.EntryID != "" {
		head = req.EntryID
		if req.BeforeEntry {
			index := slices.IndexFunc(src.entries, func(entry transcript.Entry) bool { return entry.ID == req.EntryID })
			if index < 0 {
				return nil, fmt.Errorf("unknown session entry %q", req.EntryID)
			}
			head = src.entries[index].ParentID
		}
	} else if req.BeforeEntry {
		return nil, errors.New("entryId is required with beforeEntry")
	}
	branch, err := transcript.Branch(src.entries, head)
	if err != nil {
		return nil, fmt.Errorf("daemon: fork source %s: %w", srcID, err)
	}

	cwdRaw := strings.TrimSpace(req.CWD)
	if cwdRaw == "" {
		cwdRaw = src.cwd
	}
	cwd, err := r.resolveCWD(cwdRaw)
	if err != nil {
		return nil, err
	}
	additionalDirs, err := policy.NormalizeReadableRoots(cwd, req.AdditionalDirectories)
	if err != nil {
		return nil, fmt.Errorf("daemon: invalid additionalDirectories: %w", err)
	}

	dir := r.sessionDirForCWD(cwd)
	sessionID := time.Now().Format("20060102-150405") + "-" + rand.Text()
	sessionDB := filepath.Join(dir, sessionID+".sqlite")
	journalDir := r.journalDirForSession(sessionDB, cwd)

	owner, err := r.acquireSessionOwnership(dir, sessionDB)
	if err != nil {
		return nil, err
	}
	if err := seedForkedTranscript(ctx, sessionDB, branch, transcript.TranscriptMetadata{ID: sessionID, CWD: cwd, Timestamp: time.Now().UTC()}); err != nil {
		return nil, r.abandonForkedSession(sessionDB, journalDir, cwd, owner, err)
	}

	model := src.model
	if req.EntryID != "" {
		model = firstNonEmpty(transcript.BranchModel(src.entries, req.EntryID), model)
	}
	if strings.TrimSpace(model) == "" {
		model = r.daemon.cfg.Model
	}
	execMode := src.execMode
	if strings.TrimSpace(execMode) == "" {
		execMode = r.daemon.cfg.DefaultSandboxMode
	}
	approvalMode := firstNonEmpty(src.approvalMode, approvalModeAuto)
	sess, err := r.factory.OpenSession(ctx, SessionOpenParams{
		SessionID:             sessionID,
		SessionDB:             sessionDB,
		JournalDir:            journalDir,
		CWD:                   cwd,
		Source:                "acp",
		ExecMode:              execMode,
		Model:                 model,
		MCPServers:            req.MCPServers,
		AdditionalDirectories: additionalDirs,
		ClientCapabilities:    req.ClientCapabilities,
		approvalMode:          approvalMode,
		approvalStore:         r.daemon.store,
		Owner:                 owner,
	})
	if err != nil {
		return nil, r.abandonForkedSession(sessionDB, journalDir, cwd, owner, err)
	}

	mcpHash := canonicalMCPHash(req.MCPServers)
	additionalDirsHash := policy.CanonicalDirsHash(additionalDirs)
	entry := &sessionEntry{
		sessionID:          sessionID,
		sessionDB:          sessionDB,
		journalDir:         journalDir,
		cwd:                cwd,
		session:            sess,
		mcpHash:            mcpHash,
		additionalDirsHash: additionalDirsHash,
		ephemeralMCP:       len(req.MCPServers) > 0,
		attachedConns:      map[string]*connAttachment{connID: {connID: connID, mcpHash: mcpHash, mcpServers: slices.Clone(req.MCPServers)}},
	}

	r.mu.Lock()
	r.sessions[sessionID] = entry
	r.mu.Unlock()

	snapVer, snapJSON := extractPolicySnapshot(sess)
	if err := r.daemon.store.UpsertSupervisedRun(ctx, SupervisedRun{
		SessionID:               sessionID,
		SessionDB:               sessionDB,
		JournalDir:              journalDir,
		CWD:                     cwd,
		Source:                  "acp",
		State:                   RunStateIdle,
		Model:                   sess.Model(),
		ApprovalMode:            firstNonEmpty(extractApprovalMode(sess), approvalMode),
		ActiveExecMode:          sess.ExecMode(),
		ActiveSandboxPolicyJSON: sess.SandboxPolicyJSON(),
		PolicySnapshotVersion:   snapVer,
		ActivePolicyJSON:        snapJSON,
		EphemeralMCPBound:       len(req.MCPServers) > 0,
	}); err != nil {
		r.daemon.recordPersistError(ctx, "acp", "UpsertSupervisedRun", sessionID, err, nil)
	}
	r.daemon.store.RecordEvent(ctx, "acp", "session_forked", sessionID, "forked ACP session from its active branch", srcID, map[string]any{
		"sourceSessionId": srcID,
		"cwd":             cwd,
		"connId":          connID,
	})

	return &connSessionHandle{registry: r, entry: entry, connID: connID}, nil
}

// abandonForkedSession removes the artifacts of a fork that never became a live
// session so a failed fork leaves no orphaned transcript behind.
func (r *SessionRegistry) abandonForkedSession(sessionDB, journalDir, cwd string, owner *durable.OwnerHandle, cause error) error {
	cleanup := errors.Join(unlinkSessionArtifacts(sessionDB, journalDir), owner.Close())
	r.removeEmptySessionDir(sessionDB, cwd)
	return errors.Join(cause, cleanup)
}

// readForkSource reads the entries, head, cwd, model, and exec mode of a source
// session that is either open in this registry or saved on disk.
func (r *SessionRegistry) readForkSource(ctx context.Context, sessionID, cwdHint string) (forkSource, error) {
	r.mu.Lock()
	existing, isOpen := r.sessions[sessionID]
	r.mu.Unlock()
	if isOpen {
		existing.mu.Lock()
		defer existing.mu.Unlock()
		if !existing.closed && !existing.deleting {
			var entries []transcript.Entry
			var head string
			if ext, ok := existing.session.(slashCommandSession); ok {
				snap := ext.TranscriptStateSnapshot()
				entries, head = snap.Entries, snap.Head
			} else {
				entries = existing.session.Entries()
				head = existing.session.Head()
			}
			srcApproval := extractApprovalMode(existing.session)
			if srcApproval == "" {
				if run, ok, runErr := r.daemon.store.GetSupervisedRun(ctx, sessionID); runErr == nil && ok {
					srcApproval = run.ApprovalMode
				}
			}
			return forkSource{
				entries:      entries,
				head:         head,
				cwd:          existing.cwd,
				model:        existing.session.Model(),
				execMode:     existing.session.ExecMode(),
				approvalMode: firstNonEmpty(srcApproval, approvalModeAuto),
			}, nil
		}
	}

	path, err := r.findSessionFile(ctx, sessionID, cwdHint)
	if err != nil {
		return forkSource{}, err
	}
	snapshot, err := durablesession.ReadTranscriptSnapshot(ctx, path)
	if err != nil {
		return forkSource{}, fmt.Errorf("daemon: read fork source %s: %w", sessionID, err)
	}
	src := forkSource{
		entries: snapshot.Entries,
		head:    snapshot.HeadEntryID,
		cwd:     snapshot.Metadata.CWD,
		model:   transcript.BranchModel(snapshot.Entries, snapshot.HeadEntryID),
	}
	if run, ok, runErr := r.daemon.store.GetSupervisedRun(ctx, sessionID); runErr != nil {
		return forkSource{}, runErr
	} else if ok {
		src.cwd = firstNonEmpty(src.cwd, run.CWD)
		src.model = firstNonEmpty(src.model, run.Model)
		src.execMode = run.ActiveExecMode
		src.approvalMode = firstNonEmpty(run.ApprovalMode, approvalModeAuto)
	} else {
		src.approvalMode = approvalModeAuto
	}
	return src, nil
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

// seedForkedTranscript stages the branch in a temporary directory and publishes
// it with os.Link so the new session file appears complete or not at all.
func seedForkedTranscript(ctx context.Context, sessionDB string, branch []transcript.Entry, metadata transcript.TranscriptMetadata) error {
	dir, err := os.MkdirTemp(filepath.Dir(sessionDB), ".dura-fork-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	staged := filepath.Join(dir, "transcript")
	runtime, err := durable.Open(staged)
	if err != nil {
		return err
	}
	err = errors.Join(durablesession.SeedTranscriptWithMetadata(ctx, runtime, branch, metadata), runtime.Close())
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Link(staged, sessionDB); err != nil {
		return fmt.Errorf("publish forked session %s: %w", sessionDB, err)
	}
	return nil
}

// OpenSession attaches connID to an already-open session (after verifying MCP
// compatibility) or opens an existing session DB under durable.AcquireOwnership
// with post-lock os.Stat verification (preventing delete+load empty DB creation).
func (r *SessionRegistry) OpenSession(ctx context.Context, connID string, req acp.OpenSessionRequest) (acp.SessionHandle, error) {
	id, err := validateSessionID(req.SessionID)
	if err != nil {
		return nil, err
	}

	idMu := r.sessionLock(id)
	idMu.Lock()
	defer idMu.Unlock()

	// Case 1: Already open in SessionRegistry — verify host MCP compatibility and attach connID.
	r.mu.Lock()
	existing, isOpen := r.sessions[id]
	r.mu.Unlock()
	if isOpen {
		existing.mu.Lock()
		if !existing.closed && !existing.deleting {
			reqMCPHash := canonicalMCPHash(req.MCPServers)
			if reqMCPHash != existing.mcpHash {
				existing.mu.Unlock()
				return nil, fmt.Errorf("%w: session %s", ErrIncompatibleHostMCP, id)
			}
			reqAdditionalDirs, normErr := policy.NormalizeReadableRoots(existing.cwd, req.AdditionalDirectories)
			if normErr != nil {
				existing.mu.Unlock()
				return nil, fmt.Errorf("daemon: invalid additionalDirectories: %w", normErr)
			}
			reqDirsHash := policy.CanonicalDirsHash(reqAdditionalDirs)
			if reqDirsHash != existing.additionalDirsHash {
				existing.mu.Unlock()
				return nil, fmt.Errorf("%w: session %s", ErrIncompatibleAdditionalDirs, id)
			}
			existing.attachedConns[connID] = &connAttachment{
				connID:     connID,
				mcpHash:    reqMCPHash,
				mcpServers: slices.Clone(req.MCPServers),
			}
			existing.mu.Unlock()
			r.daemon.store.RecordEvent(ctx, "acp", "session_attached", id, "attached peer connection to shared session", "", map[string]any{"connId": connID})
			return &connSessionHandle{
				registry: r,
				entry:    existing,
				connID:   connID,
			}, nil
		}
		existing.mu.Unlock()
	}

	// Case 2: Not currently open — locate DB on disk, acquire exclusive OwnerHandle,
	// and IMMEDIATELY re-os.Stat(path) to prevent concurrent delete + load from recreating an empty DB.
	path, err := r.findSessionFile(ctx, id, req.CWD)
	if err != nil {
		return nil, err
	}
	owner, err := durable.AcquireOwnership(path)
	if err != nil {
		return nil, err
	}
	if _, statErr := os.Stat(path); statErr != nil {
		_ = owner.Close()
		if errors.Is(statErr, os.ErrNotExist) {
			return nil, acp.ErrSessionNotFound
		}
		return nil, statErr
	}

	raw, err := owner.InspectRaw(ctx)
	if err != nil {
		_ = owner.Close()
		return nil, err
	}
	run, hasRun, err := r.daemon.store.GetSupervisedRun(ctx, id)
	if err != nil {
		return nil, errors.Join(err, owner.Close())
	}
	cwd := req.CWD
	if cwd == "" && hasRun && run.CWD != "" {
		cwd = run.CWD
	}
	if cwd == "" {
		if meta, _, metaErr := workspace.ReadTranscriptMetadata(ctx, path); metaErr == nil && meta.CWD != "" {
			cwd = meta.CWD
		}
	}
	resolvedCWD, err := r.resolveCWD(cwd)
	if err != nil {
		_ = owner.Close()
		return nil, err
	}
	journalDir := r.journalDirForSession(path, resolvedCWD)
	if hasRun && run.JournalDir != "" {
		journalDir = run.JournalDir
	}

	var ackIntents map[string]bool
	if hasRun {
		ackIntents = run.AcknowledgedIntentSet()
	}
	model := r.daemon.cfg.Model
	if savedModel := durablesession.ReadSavedModelFromRaw(raw); savedModel != "" {
		model = savedModel
	}

	var activePol *policy.EffectivePolicy
	if hasRun && hasPendingPolicySwitch(run) {
		var verdict SafetyCheckResult
		var recErr error
		run, activePol, verdict, recErr = r.daemon.reconcilePendingPolicyForOpen(ctx, run, raw, resolvedCWD, journalDir, model)
		if recErr != nil {
			_ = owner.Close()
			return nil, recErr
		}
		if !verdict.Safe {
			_ = owner.Close()
			return nil, verdict.Err()
		}
	} else {
		verdict := CheckRecoverySafety(ctx, SafetyCheckInput{
			SessionDB:           path,
			JournalDir:          journalDir,
			Raw:                 raw,
			AcknowledgedIntents: ackIntents,
		})
		if !verdict.Safe {
			_ = owner.Close()
			return nil, verdict.Err()
		}
		if hasRun {
			activePol, _, err = decodeRunPolicies(run)
			if err != nil {
				return nil, errors.Join(err, owner.Close())
			}
		}
	}

	if hasRun {
		run, err = r.daemon.recoverACPRoot(ctx, run, raw)
		if err != nil {
			return nil, errors.Join(err, owner.Close())
		}
	}

	additionalDirs, err := policy.NormalizeReadableRoots(resolvedCWD, req.AdditionalDirectories)
	if err != nil {
		_ = owner.Close()
		return nil, fmt.Errorf("daemon: invalid additionalDirectories: %w", err)
	}

	execMode := r.daemon.cfg.DefaultSandboxMode
	if hasRun {
		if run.ActiveExecMode != "" {
			execMode = run.ActiveExecMode
		}
	}

	sess, err := r.factory.OpenSession(ctx, SessionOpenParams{
		SessionID:             id,
		SessionDB:             path,
		JournalDir:            journalDir,
		CWD:                   resolvedCWD,
		Source:                "acp",
		ExecMode:              execMode,
		Model:                 model,
		MCPServers:            req.MCPServers,
		AdditionalDirectories: additionalDirs,
		ClientCapabilities:    req.ClientCapabilities,
		approvalStore:         r.daemon.store,
		approvalMode:          firstNonEmpty(run.ApprovalMode, approvalModeAuto),
		Policy:                activePol,
		Owner:                 owner,
		AcknowledgedIntents:   ackIntents,
	})
	if err != nil {
		_ = owner.Close()
		return nil, err
	}

	mcpHash := canonicalMCPHash(req.MCPServers)
	additionalDirsHash := policy.CanonicalDirsHash(additionalDirs)
	ephemeralMCP := len(req.MCPServers) > 0
	entry := &sessionEntry{
		sessionID:          id,
		sessionDB:          path,
		journalDir:         journalDir,
		cwd:                resolvedCWD,
		session:            sess,
		mcpHash:            mcpHash,
		additionalDirsHash: additionalDirsHash,
		ephemeralMCP:       ephemeralMCP,
		attachedConns:      map[string]*connAttachment{connID: {connID: connID, mcpHash: mcpHash, mcpServers: slices.Clone(req.MCPServers)}},
	}

	r.mu.Lock()
	r.sessions[id] = entry
	r.mu.Unlock()

	snapVer, snapJSON := extractPolicySnapshot(sess)
	run.SessionID, run.SessionDB, run.JournalDir, run.CWD = id, path, journalDir, resolvedCWD
	run.Source, run.Model = "acp", sess.Model()
	run.ApprovalMode = firstNonEmpty(extractApprovalMode(sess), run.ApprovalMode, approvalModeAuto)
	run.ActiveExecMode, run.ActiveSandboxPolicyJSON = sess.ExecMode(), sess.SandboxPolicyJSON()
	run.PolicySnapshotVersion, run.ActivePolicyJSON = snapVer, snapJSON
	run.EphemeralMCPBound = ephemeralMCP
	if err := r.daemon.store.UpsertSupervisedRun(ctx, run); err != nil {
		r.daemon.recordPersistError(ctx, "acp", "UpsertSupervisedRun", id, err, nil)
	}
	return &connSessionHandle{
		registry: r,
		entry:    entry,
		connID:   connID,
	}, nil
}

// Close detaches connID from sessionID, canceling ONLY connID's active turn
// (if connID is the current active driver) and tearing down ONLY connID's host
// MCP resources. If other connections remain attached, the shared session stays open!
func (r *SessionRegistry) Close(ctx context.Context, connID, sessionID string) error {
	return r.detach(ctx, connID, sessionID, false, false, nil)
}

func (r *SessionRegistry) detach(ctx context.Context, connID, sessionID string, disconnected, keepRunning bool, turnDone <-chan struct{}) error {
	id, err := validateSessionID(sessionID)
	if err != nil {
		return err
	}
	idMu := r.sessionLock(id)
	idMu.Lock()
	defer idMu.Unlock()

	r.mu.Lock()
	entry, ok := r.sessions[id]
	r.mu.Unlock()
	if !ok {
		return nil
	}

	entry.mu.Lock()
	att, attached := entry.attachedConns[connID]
	if !attached {
		entry.mu.Unlock()
		return nil
	}
	delete(entry.attachedConns, connID)
	if keepRunning {
		entry.retainDetachedWork = true
		if turnDone != nil && (entry.activeDriverConnID == "" || entry.activeDriverConnID == connID) {
			entry.detachedDriver, entry.detachedTurnDone = connID, turnDone
		}
	}
	var cancel context.CancelFunc
	var sideCancel context.CancelFunc
	var done chan struct{}
	var sess ManagedSession
	if att.sideCancel != nil && !keepRunning {
		sideCancel = att.sideCancel
		att.sideCancel = nil
	}
	if entry.activeDriverConnID == connID && !keepRunning {
		cancel = entry.turnCancel
		done = entry.turnDone
		sess = entry.session
	}
	entry.mu.Unlock()

	// Cancel and wait ONLY for this connection's active turn (never a peer's turn!).
	if sideCancel != nil {
		sideCancel()
	}
	if cancel != nil {
		cancel()
	}
	if sess != nil {
		sess.Abort()
	}
	if done != nil {
		<-done
	}
	if att.onCleanup != nil {
		att.onCleanup()
	}

	entry.mu.Lock()
	remaining := len(entry.attachedConns)
	if remaining > 0 || entry.deleting || entry.closed {
		entry.mu.Unlock()
		r.daemon.store.RecordEvent(ctx, "acp", "session_detached", id, "detached connection while peers remain", "", map[string]any{"connId": connID, "remaining": remaining})
		return nil
	}
	if keepRunning || (disconnected && r.daemon.processes != nil && r.daemon.processes.HasRunning(id)) {
		entry.mu.Unlock()
		return nil
	}
	entry.closed = true
	entry.mu.Unlock()
	return r.retire(entry)
}

// The ACP connection has already accepted these prompts. Keep its driver
// authorization until its foreground queue drains, without retaining a viewer.
func (e *sessionEntry) detachedTurnPendingLocked() bool {
	if e.detachedTurnDone == nil {
		return false
	}
	select {
	case <-e.detachedTurnDone:
		e.detachedDriver, e.detachedTurnDone = "", nil
		return false
	default:
		return true
	}
}

// retire removes a closed entry under its per-session lock.
func (r *SessionRegistry) retire(entry *sessionEntry) error {
	id := entry.sessionID

	r.mu.Lock()
	if r.sessions[id] == entry {
		delete(r.sessions, id)
	}
	r.mu.Unlock()

	if entry.session != nil {
		return entry.session.Close()
	}
	return nil
}

// reapDetachedProcesses releases the SQLite owner once a disconnected
// session's final process has settled. Process output stays in the manager.
func (r *SessionRegistry) reapDetachedProcesses(ctx context.Context) {
	r.mu.Lock()
	entries := make([]*sessionEntry, 0, len(r.sessions))
	for _, entry := range r.sessions {
		entries = append(entries, entry)
	}
	r.mu.Unlock()
	for _, entry := range entries {
		idMu := r.sessionLock(entry.sessionID)
		idMu.Lock()
		entry.mu.Lock()
		retire := !entry.closed && !entry.deleting && len(entry.attachedConns) == 0 &&
			entry.activeDriverConnID == "" && !entry.detachedTurnPendingLocked() && entry.sideTurns == 0 && !r.daemon.processes.HasRunning(entry.sessionID)
		if retire && entry.retainDetachedWork {
			hasWork, err := entry.session.HasBackgroundWork(ctx)
			if err != nil {
				r.daemon.recordPersistError(ctx, "acp", "inspect_detached_background", entry.sessionID, err, nil)
			}
			retire = !hasWork && err == nil
		}
		if retire {
			entry.closed = true
		}
		entry.mu.Unlock()
		if retire {
			if err := r.retire(entry); err != nil {
				r.daemon.recordPersistError(ctx, "acp", "close_detached_session", entry.sessionID, err, nil)
			}
		}
		idMu.Unlock()
	}
}

// Delete arbitrates session deletion under the per-session mutex:
//   - Rejects with ZERO state mutation if any other connection is attached or
//     an active supervisor/queue worker owns the session.
//   - If open in SessionRegistry with only connID (or 0 conns) attached: cancels
//     connID's active turn (if any), calls CloseRetainingOwnership() (zero unlock gap,
//     never self-deadlocking with ErrOwnerLocked), unlinks files under that lock,
//     releases lock, and removes registry & supervised_runs entries.
//   - If NOT open in SessionRegistry: acquires durable.AcquireOwnership(sessionDB)
//     (refusing with ErrOwnerLocked if held by an external process),
//     unlinks files under lock, releases lock.
func (r *SessionRegistry) Delete(ctx context.Context, connID, sessionID string) error {
	id, err := validateSessionID(sessionID)
	if err != nil {
		return err
	}
	idMu := r.sessionLock(id)
	idMu.Lock()
	defer idMu.Unlock()

	// Reject if an active supervisor or queue worker owns this session.
	if r.daemon.isOwnedByBackgroundWorker(id) {
		return fmt.Errorf("%w: session %s", ErrSessionOwnedByWorkers, id)
	}
	if run, ok, err := r.daemon.store.GetSupervisedRun(ctx, id); err != nil {
		return err
	} else if ok && run.Source == "queue" && isSupervisedRunLive(run.State) {
		return fmt.Errorf("%w: session %s", ErrSessionOwnedByWorkers, id)
	}

	r.mu.Lock()
	entry, isOpen := r.sessions[id]
	r.mu.Unlock()

	if isOpen {
		entry.mu.Lock()
		if entry.deleting {
			entry.mu.Unlock()
			return fmt.Errorf("daemon: session %s is already being deleted", id)
		}
		// Verify NO other connection is attached (only empty or solely connID).
		for otherID := range entry.attachedConns {
			if otherID != connID {
				entry.mu.Unlock()
				return fmt.Errorf("%w: session %s has peer connection %s", ErrSessionInUseByPeers, id, otherID)
			}
		}
		if entry.activeDriverConnID != "" && entry.activeDriverConnID != connID {
			entry.mu.Unlock()
			return fmt.Errorf("%w: session %s driven by %s", ErrSessionInUseByPeers, id, entry.activeDriverConnID)
		}

		// Approved! Mark deleting BEFORE unlocking to drain sole connID's turn.
		entry.deleting = true
		var cancel context.CancelFunc
		var done chan struct{}
		sess := entry.session
		if entry.activeDriverConnID == connID {
			cancel = entry.turnCancel
			done = entry.turnDone
		}
		sessionDB := entry.sessionDB
		journalDir := entry.journalDir
		sessionCWD := entry.cwd
		entry.mu.Unlock()

		if cancel != nil {
			cancel()
		}
		if done != nil {
			if sess != nil {
				sess.Abort()
			}
			<-done
		}

		// Close SQLite while RETAINING the exact cross-process OwnerHandle FD!
		owner, closeErr := sess.CloseRetainingOwnership()
		if closeErr != nil && owner == nil {
			entry.mu.Lock()
			entry.deleting = false
			entry.mu.Unlock()
			return closeErr
		}
		unlinkErr := unlinkSessionArtifacts(sessionDB, journalDir)
		releaseErr := owner.Close()
		r.removeEmptySessionDir(sessionDB, sessionCWD)

		entry.mu.Lock()
		entry.closed = true
		entry.attachedConns = nil
		entry.mu.Unlock()
		r.mu.Lock()
		if r.sessions[id] == entry {
			delete(r.sessions, id)
		}
		r.mu.Unlock()

		if err := r.daemon.store.DeleteSupervisedRun(ctx, id); err != nil {
			r.daemon.recordPersistError(ctx, "acp", "DeleteSupervisedRun", id, err, nil)
		}
		r.daemon.store.RecordEvent(ctx, "acp", "session_deleted", id, "deleted active session via CloseRetainingOwnership", "", map[string]any{"connId": connID})
		return errors.Join(closeErr, unlinkErr, releaseErr)
	}

	// Not open in registry: find file, acquire exclusive OwnerHandle (rejects if
	// held by an external process), unlink under lock, release.
	path, err := r.findSessionFile(ctx, id, "")
	if err != nil {
		return err
	}
	var (
		journalDir string
		sessionCWD string
	)
	if run, ok, _ := r.daemon.store.GetSupervisedRun(ctx, id); ok {
		journalDir = run.JournalDir
		sessionCWD = run.CWD
	}
	owner, err := durable.AcquireOwnership(path)
	if err != nil {
		return err
	}
	unlinkErr := unlinkSessionArtifacts(path, journalDir)
	releaseErr := owner.Close()
	r.removeEmptySessionDir(path, sessionCWD)
	if err := r.daemon.store.DeleteSupervisedRun(ctx, id); err != nil {
		r.daemon.recordPersistError(ctx, "acp", "DeleteSupervisedRun", id, err, nil)
	}
	r.daemon.store.RecordEvent(ctx, "acp", "session_deleted", id, "deleted closed session under OwnerHandle", "", map[string]any{"connId": connID})
	return errors.Join(unlinkErr, releaseErr)
}

func unlinkSessionArtifacts(sessionDB, journalDir string) error {
	var errs []error
	for _, suffix := range []string{"", "-wal", "-shm", ".name"} {
		if err := os.Remove(sessionDB + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	stem := strings.TrimSuffix(sessionDB, filepath.Ext(sessionDB))
	if stem != "" {
		if err := os.RemoveAll(stem + ".subagents"); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	if strings.TrimSpace(journalDir) != "" {
		if err := os.RemoveAll(journalDir); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// removeEmptySessionDir best-effort removes an empty per-CWD managed session
// bucket directory after session artifacts and .dura-owner.lock have been
// unlinked. Explicit SessionDir layouts, external directories, root aliases,
// symlink buckets, and non-empty directories are never removed.
func (r *SessionRegistry) removeEmptySessionDir(sessionDB, sessionCWD string) {
	if strings.TrimSpace(sessionDB) == "" || strings.TrimSpace(r.daemon.cfg.SessionDir) != "" {
		return
	}
	root := strings.TrimSpace(r.sessionsRootDir())
	if root == "" {
		return
	}
	rootAbs, err := filepath.Abs(root)
	if err != nil {
		return
	}
	rootReal, err := filepath.EvalSymlinks(rootAbs)
	if err != nil {
		return
	}
	rootReal = filepath.Clean(rootReal)

	dirAbs, err := filepath.Abs(filepath.Dir(sessionDB))
	if err != nil {
		return
	}
	dirAbs = filepath.Clean(dirAbs)
	if dirAbs == "" || dirAbs == "." || dirAbs == string(filepath.Separator) || dirAbs == rootReal {
		return
	}
	// Require dirAbs to be a direct child of the real managed sessions root.
	parentReal, err := filepath.EvalSymlinks(filepath.Dir(dirAbs))
	if err != nil || filepath.Clean(parentReal) != rootReal {
		return
	}
	if strings.TrimSpace(sessionCWD) != "" {
		expectedBucket := SessionDirectory(r.daemon.cfg.HomeDir, sessionCWD)
		if filepath.Base(dirAbs) != filepath.Base(expectedBucket) {
			return
		}
	}
	// Reject symlinks explicitly and use rmdir(2) so only an empty real
	// directory can ever be removed.
	fi, err := os.Lstat(dirAbs)
	if err != nil || !fi.IsDir() {
		return
	}
	_ = syscall.Rmdir(dirAbs)
}

// Cancel allows ONLY the current activeDriverConnID to cancel an active turn.
func (r *SessionRegistry) Cancel(_ context.Context, connID, sessionID string) error {
	id, err := validateSessionID(sessionID)
	if err != nil {
		return err
	}
	r.mu.Lock()
	entry, ok := r.sessions[id]
	r.mu.Unlock()
	if !ok {
		return acp.ErrSessionNotFound
	}
	entry.mu.Lock()
	// If this connection has an in-flight connection-local side request (e.g. /btw),
	// cancel ONLY that side request without interfering with a peer's active turn.
	if att, ok := entry.attachedConns[connID]; ok && att.sideCancel != nil {
		sideCancel := att.sideCancel
		att.sideCancel = nil
		entry.mu.Unlock()
		sideCancel()
		return nil
	}
	if entry.activeDriverConnID == "" {
		entry.mu.Unlock()
		return nil
	}
	if _, ownAttached := entry.attachedConns[entry.activeDriverConnID]; entry.activeDriverConnID != connID && (ownAttached || entry.attachedConns[connID] == nil || !entry.retainDetachedWork) {
		entry.mu.Unlock()
		return fmt.Errorf("%w: cancel rejected for %s (active driver is %s)", ErrNotActiveDriver, connID, entry.activeDriverConnID)
	}
	cancel := entry.turnCancel
	sess := entry.session
	entry.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if sess != nil {
		sess.Abort()
	}
	return nil
}

// ListSessions enumerates known sessions from the sessions root (or cwd).
func (r *SessionRegistry) ListSessions(ctx context.Context, cwd string) ([]acp.SessionInfo, error) {
	var dirs []string
	var filterCWD string
	if strings.TrimSpace(cwd) != "" {
		resolved, err := r.resolveCWD(cwd)
		if err != nil {
			return nil, err
		}
		filterCWD = canonicalPath(resolved)
		dirs = []string{r.sessionDirForCWD(resolved)}
	} else if strings.TrimSpace(r.daemon.cfg.SessionDir) != "" {
		dirs = []string{r.daemon.cfg.SessionDir}
	} else {
		root := r.sessionsRootDir()
		entries, err := os.ReadDir(root)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		for _, e := range entries {
			if e.IsDir() {
				dirs = append(dirs, filepath.Join(root, e.Name()))
			}
		}
	}

	type scored struct {
		info acp.SessionInfo
		mod  time.Time
	}
	var items []scored
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".sqlite") {
				continue
			}
			full := filepath.Join(dir, e.Name())
			info, err := e.Info()
			if err != nil {
				continue
			}
			itemCWD := filterCWD
			if meta, _, err := workspace.ReadTranscriptMetadata(ctx, full); err == nil && meta.CWD != "" {
				itemCWD = meta.CWD
			}
			if filterCWD != "" && itemCWD != "" && canonicalPath(itemCWD) != filterCWD {
				continue
			}
			id := strings.TrimSuffix(e.Name(), ".sqlite")
			var title string
			if rawName, nameErr := os.ReadFile(full + ".name"); nameErr == nil {
				title = strings.TrimSpace(string(rawName))
			} else if !errors.Is(nameErr, os.ErrNotExist) {
				slog.Warn("daemon: read session name", "session_id", id, "error", nameErr)
			}
			items = append(items, scored{
				info: acp.SessionInfo{
					SessionID: id,
					Title:     title,
					CWD:       itemCWD,
					UpdatedAt: info.ModTime().UTC().Format(time.RFC3339),
				},
				mod: info.ModTime(),
			})
		}
	}
	slices.SortFunc(items, func(a, b scored) int {
		if d := b.mod.Compare(a.mod); d != 0 {
			return d
		}
		return cmp.Compare(b.info.SessionID, a.info.SessionID)
	})
	out := make([]acp.SessionInfo, len(items))
	for i, it := range items {
		out[i] = it.info
	}
	return out, nil
}

func extractPolicySnapshot(sess ManagedSession) (int, string) {
	if p, ok := sess.(policySnapshotProvider); ok {
		return p.ActivePolicySnapshot()
	}
	return 0, ""
}

func extractApprovalMode(sess ManagedSession) string {
	if p, ok := sess.(approvalModeProvider); ok {
		return p.ApprovalMode()
	}
	return ""
}

func canonicalPath(p string) string {
	return NormalizeSessionCWD(p)
}

// connACPBackend adapts SessionRegistry to acp.Backend + PreMutationSessionController + CancelSessionController for one connection.
type connACPBackend struct {
	registry *SessionRegistry
	connID   string
}

var (
	_ acp.Backend                      = (*connACPBackend)(nil)
	_ acp.PreMutationSessionController = (*connACPBackend)(nil)
	_ acp.CancelSessionController      = (*connACPBackend)(nil)
	_ acp.ForkSessionController        = (*connACPBackend)(nil)
)

func (b *connACPBackend) AgentInfo() acp.Implementation {
	return acp.Implementation{
		Name:    "durad",
		Title:   "Dura Daemon",
		Version: "1.0.0",
	}
}

func (b *connACPBackend) CreateSession(ctx context.Context, req acp.CreateSessionRequest) (acp.SessionHandle, error) {
	return b.registry.CreateSession(ctx, b.connID, req)
}

func (b *connACPBackend) OpenSession(ctx context.Context, req acp.OpenSessionRequest) (acp.SessionHandle, error) {
	return b.registry.OpenSession(ctx, b.connID, req)
}

func (b *connACPBackend) ForkSession(ctx context.Context, req acp.ForkSessionRequest) (acp.SessionHandle, error) {
	return b.registry.ForkSession(ctx, b.connID, req)
}

func (b *connACPBackend) ListSessions(ctx context.Context, cwd string) ([]acp.SessionInfo, error) {
	return b.registry.ListSessions(ctx, cwd)
}

func (b *connACPBackend) DeleteSession(ctx context.Context, sessionID string) error {
	return b.registry.Delete(ctx, b.connID, sessionID)
}

func (b *connACPBackend) DetachSessionForConn(ctx context.Context, sessionID string) error {
	return b.registry.detach(ctx, b.connID, sessionID, true, false, nil)
}

func (b *connACPBackend) DetachRunningSession(ctx context.Context, sessionID string, turnDone <-chan struct{}) error {
	return b.registry.detach(ctx, b.connID, sessionID, true, true, turnDone)
}

func (b *connACPBackend) CloseSessionForConn(ctx context.Context, sessionID string) error {
	return b.registry.Close(ctx, b.connID, sessionID)
}

func (b *connACPBackend) DeleteSessionForConn(ctx context.Context, sessionID string) error {
	return b.registry.Delete(ctx, b.connID, sessionID)
}

func (b *connACPBackend) CancelSessionForConn(ctx context.Context, sessionID string) error {
	return b.registry.Cancel(ctx, b.connID, sessionID)
}

// connSessionHandle is a connection-scoped proxy around a shared sessionEntry.
type connSessionHandle struct {
	registry *SessionRegistry
	entry    *sessionEntry
	connID   string

	// bridgeMu guards the interactive bridge of this connection. It is handed to
	// the shared session only while this connection drives a turn.
	bridgeMu sync.RWMutex
	bridge   acp.ClientBridge
}

var (
	_ acp.SlashCommandHandler = (*connSessionHandle)(nil)
	_ acp.TaskResumer         = (*connSessionHandle)(nil)
	_ acp.ClientBridgeSetter  = (*connSessionHandle)(nil)
	_ acp.ApprovalModeSetter  = (*connSessionHandle)(nil)
	_ acp.FollowUpQueuer      = (*connSessionHandle)(nil)
)

// BindClientBridge stores the bridge the server exposes for this connection.
func (h *connSessionHandle) BindClientBridge(bridge acp.ClientBridge) {
	h.bridgeMu.Lock()
	h.bridge = bridge
	h.bridgeMu.Unlock()

	h.entry.mu.Lock()
	defer h.entry.mu.Unlock()
	if att := h.entry.attachedConns[h.connID]; att != nil {
		att.bridge = bridge
	}
	if bridge == nil {
		if h.entry.interactionConnID == h.connID {
			h.bindInteractionBridgeLocked("", nil)
		}
		return
	}
	driver := h.entry.activeDriverConnID
	if driver != "" && h.entry.retainDetachedWork && h.entry.attachedConns[driver] == nil && h.entry.interactionConnID == "" {
		h.bindInteractionBridgeLocked(h.connID, bridge)
	}
}

func (h *connSessionHandle) currentBridge() acp.ClientBridge {
	h.bridgeMu.RLock()
	defer h.bridgeMu.RUnlock()
	return h.bridge
}

// bindDriverInteractionBridgeLocked publishes the driving client's bridge, or
// hands off to a reattached client when a detached driver drains queued prompts.
func (h *connSessionHandle) bindDriverInteractionBridgeLocked() {
	if bridge := h.currentBridge(); bridge != nil {
		h.bindInteractionBridgeLocked(h.connID, bridge)
		return
	}
	if h.entry.retainDetachedWork && h.entry.attachedConns[h.connID] == nil {
		var bestID string
		var bestBridge acp.ClientBridge
		for id, att := range h.entry.attachedConns {
			if att != nil && att.bridge != nil && (bestID == "" || id < bestID) {
				bestID, bestBridge = id, att.bridge
			}
		}
		if bestBridge != nil {
			h.bindInteractionBridgeLocked(bestID, bestBridge)
			return
		}
	}
	h.bindInteractionBridgeLocked("", nil)
}

// bindInteractionBridgeLocked publishes (or clears) the active interaction bridge
// on the shared session so tool approvals reach the driving client only.
func (h *connSessionHandle) bindInteractionBridgeLocked(connID string, bridge acp.ClientBridge) {
	setter, ok := h.entry.session.(acp.ClientBridgeSetter)
	if !ok {
		return
	}
	setter.BindClientBridge(bridge)
	h.entry.interactionConnID = ""
	if bridge != nil {
		h.entry.interactionConnID = connID
	}
}

// SetApprovalMode switches the session's approval policy for this connection.
func (h *connSessionHandle) SetApprovalMode(ctx context.Context, mode string) (acp.SessionSnapshot, error) {
	if err := h.requireDriverForControl(); err != nil {
		return acp.SessionSnapshot{}, err
	}
	setter, ok := h.entry.session.(acp.ApprovalModeSetter)
	if !ok {
		return acp.SessionSnapshot{}, errors.New("daemon: session does not support an approval mode")
	}
	return setter.SetApprovalMode(ctx, mode)
}

func (h *connSessionHandle) Tasks(ctx context.Context) (acp.SessionTasksResult, error) {
	if err := h.requireAttached(); err != nil {
		return acp.SessionTasksResult{}, err
	}
	list, err := h.entry.session.Tasks(ctx)
	if err != nil {
		return acp.SessionTasksResult{}, err
	}
	result := acp.SessionTasksResult{GenerationID: list.GenerationID, Tasks: make([]acp.SessionTaskInfo, 0, len(list.Tasks))}
	for _, task := range list.Tasks {
		result.Tasks = append(result.Tasks, acp.SessionTaskInfo(task))
	}
	return result, nil
}

func (h *connSessionHandle) SignalTask(ctx context.Context, taskID int64, key string, value json.RawMessage) (string, error) {
	if err := h.requireDriverForControl(); err != nil {
		return "", err
	}
	result, err := h.entry.session.SignalTask(ctx, taskID, key, value)
	return string(result), err
}

// FollowUp queues user input behind the turn this connection is driving. The
// kernel answers it in a separate generation once the running one settles, so
// the in-flight request is never retried or rewound.
func (h *connSessionHandle) FollowUp(ctx context.Context, msg agent.Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := h.requireDriverForQueue(); err != nil {
		return err
	}
	queuer, ok := h.entry.session.(followUpSession)
	if !ok {
		return errors.New("daemon: session does not accept follow-up input")
	}
	// Admission and retirement serialize in the session DB. If retirement
	// already committed, the enqueue returns ErrIdle for ACP to hand off.
	return queuer.FollowUpMessage(msg)
}

// followUpSession is the optional capability behind connSessionHandle.FollowUp:
// a ManagedSession that can queue input behind its running turn.
type followUpSession interface {
	FollowUpMessage(agent.Message) error
}

func (h *connSessionHandle) ResumeTurn(ctx context.Context) error {
	return h.withDriverTurn(ctx, func(turnCtx context.Context) error {
		daemon := h.registry.daemon
		run, ok, err := daemon.store.GetSupervisedRun(turnCtx, h.ID())
		if err != nil {
			return err
		}
		if !ok || (run.State != RunStateParked && run.State != RunStateActive) {
			return nil
		}
		driveCtx := context.WithoutCancel(turnCtx)
		stopAbort := context.AfterFunc(turnCtx, h.entry.session.Abort)
		defer stopAbort()
		return daemon.resumeACPTurn(driveCtx, h.entry.session, h.ID(), run.ActiveAttemptKey, run.EphemeralMCPBound)
	})
}

func (h *connSessionHandle) ID() string                    { return h.entry.sessionID }
func (h *connSessionHandle) CWD() string                   { return h.entry.cwd }
func (h *connSessionHandle) Snapshot() acp.SessionSnapshot { return h.entry.session.Snapshot() }
func (h *connSessionHandle) Messages() []agent.Message     { return h.entry.session.Messages() }
func (h *connSessionHandle) Entries() []transcript.Entry   { return h.entry.session.Entries() }
func (h *connSessionHandle) Head() string                  { return h.entry.session.Head() }
func (h *connSessionHandle) Fork(ctx context.Context, entryID string) error {
	return h.withDriverTurn(ctx, func(turnCtx context.Context) error {
		return h.entry.session.Fork(turnCtx, entryID)
	})
}
func (h *connSessionHandle) Subscribe(fn func(agent.Event)) func() {
	return h.entry.session.Subscribe(fn)
}

func (h *connSessionHandle) Abort() {
	_ = h.registry.Cancel(context.Background(), h.connID, h.entry.sessionID)
}

func (h *connSessionHandle) Close() error {
	return h.registry.Close(context.Background(), h.connID, h.entry.sessionID)
}

func (h *connSessionHandle) requireAttached() error {
	h.entry.mu.Lock()
	defer h.entry.mu.Unlock()
	if h.entry.closed || h.entry.deleting {
		return durable.ErrClosed
	}
	if _, ok := h.entry.attachedConns[h.connID]; !ok {
		return errors.New("daemon: connection is not attached to session")
	}
	return nil
}

func (h *connSessionHandle) requireDriverForControl() error {
	h.entry.mu.Lock()
	defer h.entry.mu.Unlock()
	if h.entry.closed || h.entry.deleting {
		return durable.ErrClosed
	}
	if _, ok := h.entry.attachedConns[h.connID]; !ok {
		return errors.New("daemon: connection is not attached to session")
	}
	if h.entry.activeDriverConnID != "" && h.entry.activeDriverConnID != h.connID {
		return fmt.Errorf("%w: session %s is driven by %s", ErrNotActiveDriver, h.entry.sessionID, h.entry.activeDriverConnID)
	}
	return nil
}

func (h *connSessionHandle) requireDriverForQueue() error {
	h.entry.mu.Lock()
	defer h.entry.mu.Unlock()
	if h.entry.closed || h.entry.deleting {
		return durable.ErrClosed
	}
	if h.entry.attachedConns[h.connID] == nil {
		return errors.New("daemon: connection is not attached to session")
	}
	driver := h.entry.activeDriverConnID
	if driver != "" && driver != h.connID && (!h.entry.retainDetachedWork || h.entry.attachedConns[driver] != nil) {
		return fmt.Errorf("%w: session %s is driven by %s", ErrNotActiveDriver, h.ID(), driver)
	}
	return nil
}

func (h *connSessionHandle) withDriverTurn(ctx context.Context, fn func(context.Context) error) error {
	end, err := h.registry.daemon.admitTurn()
	if err != nil {
		return err
	}
	defer end()

	h.entry.mu.Lock()
	if h.entry.closed || h.entry.deleting {
		h.entry.mu.Unlock()
		return durable.ErrClosed
	}
	detachedTurn := h.entry.detachedTurnPendingLocked()
	if h.entry.attachedConns[h.connID] == nil && (!detachedTurn || h.entry.detachedDriver != h.connID) {
		h.entry.mu.Unlock()
		return errors.New("daemon: connection is not attached to session")
	}
	if h.entry.activeDriverConnID != "" {
		driver := h.entry.activeDriverConnID
		h.entry.mu.Unlock()
		return fmt.Errorf("%w: session %s is currently driven by %s", ErrNotActiveDriver, h.entry.sessionID, driver)
	}
	if detachedTurn && h.entry.detachedDriver != h.connID {
		h.entry.mu.Unlock()
		return fmt.Errorf("%w: session %s has pending prompts from a detached connection", ErrNotActiveDriver, h.ID())
	}

	turnCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	h.entry.activeDriverConnID = h.connID
	h.entry.turnCancel = cancel
	h.entry.turnDone = done
	h.bindDriverInteractionBridgeLocked()
	h.entry.mu.Unlock()
	acp.MarkPromptAdmitted(turnCtx)
	defer func() {
		cancel()
		h.entry.mu.Lock()
		h.bindInteractionBridgeLocked("", nil)
		if h.entry.activeDriverConnID == h.connID {
			h.entry.activeDriverConnID = ""
			h.entry.turnCancel = nil
			h.entry.turnDone = nil
		}
		h.entry.mu.Unlock()
		close(done)
	}()

	return fn(turnCtx)
}

func (h *connSessionHandle) withSideTurn(ctx context.Context, fn func(context.Context) error) error {
	end, err := h.registry.daemon.admitTurn()
	if err != nil {
		return err
	}
	defer end()

	h.entry.mu.Lock()
	if h.entry.closed || h.entry.deleting {
		h.entry.mu.Unlock()
		return durable.ErrClosed
	}
	att, ok := h.entry.attachedConns[h.connID]
	if !ok {
		h.entry.mu.Unlock()
		return errors.New("daemon: connection is not attached to session")
	}
	sideCtx, cancel := context.WithCancel(ctx)
	att.sideCancel = cancel
	h.entry.sideTurns++
	h.entry.mu.Unlock()

	defer func() {
		cancel()
		h.entry.mu.Lock()
		h.entry.sideTurns--
		if cur, exists := h.entry.attachedConns[h.connID]; exists && cur == att {
			cur.sideCancel = nil
		}
		h.entry.mu.Unlock()
	}()

	return fn(sideCtx)
}

func (h *connSessionHandle) SetModel(ctx context.Context, modelID string) (acp.SessionSnapshot, error) {
	if err := h.requireDriverForControl(); err != nil {
		return acp.SessionSnapshot{}, err
	}
	snap, err := h.entry.session.SetModel(ctx, modelID)
	if err != nil {
		return acp.SessionSnapshot{}, err
	}
	if err := h.registry.daemon.store.UpdateModelMirror(ctx, h.entry.sessionID, h.entry.session.Model(), ""); err != nil {
		h.registry.daemon.recordPersistError(ctx, "acp", "UpdateModelMirror", h.entry.sessionID, err, nil)
	}
	return snap, nil
}

func (h *connSessionHandle) SetThinking(ctx context.Context, level string) (acp.SessionSnapshot, error) {
	if err := h.requireDriverForControl(); err != nil {
		return acp.SessionSnapshot{}, err
	}
	snap, err := h.entry.session.SetThinking(ctx, level)
	if err != nil {
		return acp.SessionSnapshot{}, err
	}
	if err := h.registry.daemon.store.UpdateModelMirror(ctx, h.entry.sessionID, h.entry.session.Model(), level); err != nil {
		h.registry.daemon.recordPersistError(ctx, "acp", "UpdateModelMirror", h.entry.sessionID, err, map[string]any{"thinkingLevel": level})
	}
	return snap, nil
}

const maxPolicySwitchCASRetries = 4

func (h *connSessionHandle) SetMode(ctx context.Context, modeID string) (acp.SessionSnapshot, error) {
	return h.runPolicySwitchWithRetry(ctx, func() (*PreparedModeSwitch, error) {
		return h.entry.session.PrepareModeSwitch(ctx, modeID)
	})
}

// UpdatePolicy hot-switches any combination of the 4 execution policy dimensions
// using the same 2-phase durability pipeline (WriteModeSwitchPending ->
// CommitModeSwitch -> CommitModeSwitchPending / RollbackModeSwitchPending).
func (h *connSessionHandle) UpdatePolicy(ctx context.Context, patch policy.PolicyPatch) (acp.SessionSnapshot, error) {
	return h.runPolicySwitchWithRetry(ctx, func() (*PreparedModeSwitch, error) {
		return h.entry.session.PreparePolicySwitch(ctx, patch)
	})
}

func (h *connSessionHandle) runPolicySwitchWithRetry(ctx context.Context, prepare func() (*PreparedModeSwitch, error)) (acp.SessionSnapshot, error) {
	var lastErr error
	for attempt := 0; attempt < maxPolicySwitchCASRetries; attempt++ {
		if err := h.requireDriverForControl(); err != nil {
			return acp.SessionSnapshot{}, err
		}
		// Phase 1: Build candidate runner/tools OUTSIDE turnAdmissionMu & WITHOUT touching daemon.db.
		prep, err := prepare()
		if err != nil {
			return acp.SessionSnapshot{}, err
		}
		snap, commitErr := h.commitPreparedPolicySwitch(ctx, prep)
		prep.Cleanup()
		if commitErr == nil {
			return snap, nil
		}
		if !errors.Is(commitErr, errPolicyVersionConflict) {
			return acp.SessionSnapshot{}, commitErr
		}
		lastErr = commitErr
	}
	return acp.SessionSnapshot{}, lastErr
}

func (h *connSessionHandle) commitPreparedPolicySwitch(ctx context.Context, prep *PreparedModeSwitch) (acp.SessionSnapshot, error) {
	// Phase 2: Under turnAdmissionMu, re-verify driver control -> write pending_*
	// -> SetExecution -> promote/rollback (failing RPC if durable promotion fails).
	store := h.registry.daemon.store
	sid := h.entry.sessionID
	snap, err := h.entry.session.CommitModeSwitch(
		ctx,
		prep,
		func() error {
			if err := h.requireDriverForControl(); err != nil {
				return err
			}
			return store.BeginModeSwitchPendingWithPolicy(ctx, sid, prep.Mode, prep.SandboxPolicyJSON, prep.PolicyJSON)
		},
		func(setErr error) error {
			if setErr != nil {
				if rbErr := store.RollbackModeSwitchPending(context.Background(), sid); rbErr != nil {
					h.registry.daemon.recordPersistError(context.Background(), "acp", "RollbackModeSwitchPending", sid, rbErr, map[string]any{"mode": prep.Mode})
				}
				return nil
			}
			if cmErr := store.CommitModeSwitchPending(context.Background(), sid); cmErr != nil {
				h.registry.daemon.recordPersistError(context.Background(), "acp", "CommitModeSwitchPending", sid, cmErr, map[string]any{"mode": prep.Mode})
				if rbErr := store.RollbackModeSwitchPending(context.Background(), sid); rbErr != nil {
					h.registry.daemon.recordPersistError(context.Background(), "acp", "RollbackModeSwitchPending", sid, rbErr, map[string]any{"mode": prep.Mode})
				}
				return fmt.Errorf("persist policy switch: %w", cmErr)
			}
			return nil
		},
	)
	if err != nil && errors.Is(err, ErrExecutionCatalogInconsistent) {
		h.registry.daemon.recordPersistError(context.Background(), "acp", "RollbackExecutionCatalog", sid, err, map[string]any{"mode": prep.Mode})
	}
	return snap, err
}

func (h *connSessionHandle) Prompt(ctx context.Context, msg agent.Message) error {
	end, err := h.registry.daemon.admitTurn()
	if err != nil {
		return err
	}
	defer end()

	h.entry.mu.Lock()
	if h.entry.closed || h.entry.deleting {
		h.entry.mu.Unlock()
		return durable.ErrClosed
	}
	detachedTurn := h.entry.detachedTurnPendingLocked()
	if h.entry.attachedConns[h.connID] == nil && (!detachedTurn || h.entry.detachedDriver != h.connID) {
		h.entry.mu.Unlock()
		return errors.New("daemon: connection is not attached to session")
	}
	if h.entry.activeDriverConnID != "" {
		driver := h.entry.activeDriverConnID
		h.entry.mu.Unlock()
		return fmt.Errorf("%w: session %s is currently driven by %s", ErrNotActiveDriver, h.entry.sessionID, driver)
	}
	if detachedTurn && h.entry.detachedDriver != h.connID {
		h.entry.mu.Unlock()
		return fmt.Errorf("%w: session %s has pending prompts from a detached connection", ErrNotActiveDriver, h.ID())
	}

	turnCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	h.entry.activeDriverConnID = h.connID
	h.entry.turnCancel = cancel
	h.entry.turnDone = done
	sess := h.entry.session
	ephMCP := h.entry.ephemeralMCP
	h.bindDriverInteractionBridgeLocked()
	h.entry.mu.Unlock()
	acp.MarkPromptAdmitted(turnCtx)
	defer func() {
		cancel()
		h.entry.mu.Lock()
		h.bindInteractionBridgeLocked("", nil)
		if h.entry.activeDriverConnID == h.connID {
			h.entry.activeDriverConnID = ""
			h.entry.turnCancel = nil
			h.entry.turnDone = nil
		}
		h.entry.mu.Unlock()
		close(done)
	}()

	// Use daemon's loopCtx as the durable operation lifetime context so that when
	// this connection cancels or disconnects (EOF), sess.Abort() can cleanly commit
	// durable cancellation and retire state.Active=0 instead of leaving a suspended
	// generation blocking peer connections!
	driveCtx := h.registry.daemon.loopCtx
	if driveCtx == nil {
		driveCtx = context.WithoutCancel(turnCtx)
	}
	stopAbort := context.AfterFunc(turnCtx, func() {
		sess.Abort()
	})
	defer stopAbort()

	// An unfinished (running or parked) generation still owns the session:
	// refuse the new prompt from the kernel's own state before touching the run
	// record, so session/resume_turn and the supervisor keep seeing it.
	if pending, err := sess.Tasks(turnCtx); err != nil {
		return err
	} else if pending.GenerationID != 0 {
		return fmt.Errorf("%w: session %s has an unfinished turn; signal or resume it first", sdk.ErrBusy, h.entry.sessionID)
	}

	// Turn keys must stay unique across daemon restarts: a reused key with a
	// different input is rejected by the kernel as a conflict.
	turnKey := fmt.Sprintf("acp:%s:%s", h.entry.sessionID, rand.Text())
	daemon := h.registry.daemon
	if err := daemon.store.MarkTurnActive(driveCtx, h.ID(), turnKey, turnKey, ephMCP); err != nil {
		daemon.recordPersistError(driveCtx, "acp", "MarkTurnActive", h.ID(), err, map[string]any{"turnKey": turnKey})
		return err
	}

	promptErr := sess.PromptMessageWithKey(driveCtx, turnKey, msg)
	if errors.Is(promptErr, sdk.ErrBusy) {
		// A refused prompt must not settle the existing generation.
		return promptErr
	}
	if promptErr != nil || turnCtx.Err() != nil {
		daemon.handleTurnResult(driveCtx, h.ID(), turnKey, promptErr)
		return promptErr
	}
	// Keep the mirror live until the inbox check completes or the next primary
	// receipt replaces it, so takeover also covers the gap between generations.
	return daemon.resumeACPTurn(driveCtx, sess, h.ID(), turnKey, ephMCP)
}
