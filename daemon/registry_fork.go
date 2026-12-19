package daemon

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/transcript"
)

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
