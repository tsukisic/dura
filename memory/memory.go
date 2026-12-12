package memory

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// The memory engine is the one writer of the human-readable Markdown memory
// and of the event journal that backs it. Scope resolution lives here too:
// every harness writes through `dura memory add`, and the scope it lands in
// must be the same string from any git worktree of the same repository, or the
// scoped head of one checkout would be invisible from another.

const (
	// memoryGlobalScope is the scope every project can read.
	memoryGlobalScope = "global"
	memoryProfileFile = "core/profile.md"
	memoryIndexFile   = "core/index.md"
	memoryProjectDir  = "core/projects"
	memoryDailyDir    = "daily"

	memoryMaxRunes     = 8000
	memoryProfileBytes = 4000
	memoryHeadBytes    = 4000
	memoryIndexBytes   = 1500
	memoryReadBytes    = 512 << 10
)

// Memory kinds describe what a daily entry says, not where it came from.
var memoryKinds = []string{"note", "decision", "fact", "preference", "pitfall", "rule", "procedure", "failure", "success", "task", "hint"}

// memorySources are the origins Dura accepts for an event row.
var memorySources = []string{"cli", "mcp", "agent", "hook", "import"}

var (
	errMemoryMissing = errors.New("记忆不存在")
)

// MemoryEngine owns the Markdown memory root, the store and the optional Jev
// classifier used to re-rank recall candidates.
type MemoryEngine struct {
	store *Store
	files *SafeFS
	root  string
	now   func() time.Time

	cfgMu          sync.RWMutex
	cfg            Config
	ActivityReader ActivitySummaryReader
	OnEvent        func(EventRecord)

	// Optional test override for background consolidation loop tick interval.
	consolidateTickOverride time.Duration

	// The Jev endpoint is optional: an unset endpoint turns the semantic re-rank
	// off and recall keeps its keyword ranking.
	JevEndpoint   string
	JevModel      string
	JevAPIKey     string
	JevHTTPClient *http.Client

	// consolidating guards overlapping background/manual passes.
	consolidating atomic.Bool

	// mu serializes appends inside one process. Another process is serialized by
	// memory-writer.lock and O_APPEND.
	mu sync.Mutex

	// topicMu serializes topic card lifecycle commits inside one process
	// alongside the cross-process flock on core/topics/.lifecycle.lock.
	topicMu sync.Mutex

	// stage1LookupActiveRev overrides activeRevisionRowTx inside
	// recordStage1Lessons for fault-injection tests; nil uses activeRevisionRowTx.
	stage1LookupActiveRev func(tx *sql.Tx, memoryID string) (MemoryRevision, bool, error)
}

func newMemoryEngine(store *Store, files *SafeFS, root string, cfg Config) *MemoryEngine {
	e := &MemoryEngine{
		store:          store,
		files:          files,
		root:           root,
		now:            time.Now,
		cfg:            cfg,
		JevEndpoint:    cfg.JevEndpoint,
		JevModel:       cfg.JevModel,
		JevAPIKey:      cfg.APIKey,
		OnEvent:        cfg.OnEvent,
		ActivityReader: cfg.ActivityReader,
	}
	if e.ActivityReader == nil && strings.TrimSpace(cfg.ActivitySummaryDir) != "" {
		e.ActivityReader = FileActivitySummaryReader{Dir: cfg.ActivitySummaryDir}
	}
	return e
}

// jevClient is the decision client for this engine, honouring a test's
// endpoint override.
func (e *MemoryEngine) jevClient() *JevClient {
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	return &JevClient{Endpoint: e.JevEndpoint, Model: e.JevModel, APIKey: e.JevAPIKey, HTTPClient: e.JevHTTPClient}
}

// MemoryScope is what a memory entry is filed under, plus the checkout
// metadata that makes it traceable later.
type MemoryScope struct {
	Scope    string `json:"scope"`
	Origin   string `json:"origin"`
	RepoRoot string `json:"repoRoot,omitempty"`
	Remote   string `json:"remote,omitempty"`
	Branch   string `json:"branch,omitempty"`
	Commit   string `json:"commit,omitempty"`
	Cwd      string `json:"cwd"`
}

// resolveMemoryScope prefers an explicit scope, then the repository's origin
// remote, then the main worktree's path, then the plain directory.
func (e *MemoryEngine) resolveMemoryScope(cwd, explicitScope string) (MemoryScope, error) {
	dir, err := resolveCwd(cwd)
	if err != nil {
		return MemoryScope{}, err
	}
	info := MemoryScope{Cwd: dir}
	if scope := strings.TrimSpace(explicitScope); scope != "" {
		info.Scope, info.Origin = scope, "explicit"
	}
	if checkout := detectGitCheckout(dir); checkout != nil {
		info.RepoRoot, info.Remote = checkout.RepoRoot, checkout.Remote
		info.Branch, info.Commit = checkout.Branch, checkout.Commit
		if info.Scope == "" {
			if scope := normalizeRemoteURL(checkout.Remote); scope != "" {
				info.Scope, info.Origin = scope, "remote"
			}
		}
	}
	if info.Scope == "" {
		root := dir
		if info.RepoRoot != "" {
			root = info.RepoRoot
		}
		if info.RepoRoot == "" && isOpenBotAgentDir(dir) {
			info.Scope, info.Origin = memoryGlobalScope, "agent-home"
		} else if info.RepoRoot == "" && isUserHomeRoot(dir) {
			info.Scope, info.Origin = memoryGlobalScope, "user-home"
		} else {
			info.Scope, info.Origin = "project:dir:"+root, "dir"
		}
	}
	return info, nil
}

// isOpenBotAgentDir identifies OpenBot's per-agent workspace folders
// (e.g. ~/OpenBot/Agents/agent-<uuid>). They are not project repositories, so
// memories written there without an explicit --scope/--cwd belong to global
// instead of an unreachable agent UUID scope.
func isOpenBotAgentDir(dir string) bool {
	clean := filepath.ToSlash(filepath.Clean(dir))
	return strings.Contains(clean, "/OpenBot/Agents/") || strings.HasSuffix(clean, "/OpenBot/Agents")
}

// isUserHomeRoot identifies the bare user home directory (~) when it is not a
// git repository so sessions started at ~ route to global instead of an
// unreachable project:dir:<HOME> scope.
func isUserHomeRoot(dir string) bool {
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return false
	}
	resolvedHome, err := resolveCwd(home)
	if err != nil {
		resolvedHome = filepath.Clean(home)
	}
	return filepath.Clean(dir) == resolvedHome
}

func resolveCwd(cwd string) (string, error) {
	dir := strings.TrimSpace(cwd)
	if dir == "" {
		wd, err := os.Getwd()
		if err != nil {
			return "", err
		}
		dir = wd
	}
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	if real, err := filepath.EvalSymlinks(absolute); err == nil {
		absolute = real
	}
	return filepath.Clean(absolute), nil
}

// resolveClientCwd expands relative paths (like ".") and empty cwd inside the
// caller process before forwarding a request over the Unix socket to the menu
// bar daemon, whose own working directory under LaunchServices is "/".
func resolveClientCwd(cwd string) string {
	resolved, err := resolveCwd(cwd)
	if err != nil {
		return strings.TrimSpace(cwd)
	}
	return resolved
}

// gitCheckout is the part of a checkout that decides scope. It is read from
// the .git entry itself, so a worktree and its main checkout resolve to the
// same repository root and remote without running git.
type gitCheckout struct {
	RepoRoot string
	Remote   string
	Branch   string
	Commit   string
}

func detectGitCheckout(dir string) *gitCheckout {
	for current := dir; ; {
		dotGit := filepath.Join(current, ".git")
		if info, err := os.Stat(dotGit); err == nil {
			if checkout := readGitCheckout(current, dotGit, info); checkout != nil {
				return checkout
			}
		}
		parent := filepath.Dir(current)
		if parent == current {
			return nil
		}
		current = parent
	}
}

func readGitCheckout(repoDir, dotGit string, info os.FileInfo) *gitCheckout {
	gitDir, repoRoot := dotGit, repoDir
	if !info.IsDir() {
		data, err := os.ReadFile(dotGit)
		if err != nil {
			return nil
		}
		target, ok := cutPrefixFold(strings.TrimSpace(string(data)), "gitdir:")
		if !ok {
			return nil
		}
		gitDir = resolveRelative(repoDir, target)
		repoRoot = repoDir
	}
	commonDir := gitDir
	if data, err := os.ReadFile(filepath.Join(gitDir, "commondir")); err == nil {
		if line := strings.TrimSpace(string(data)); line != "" {
			commonDir = resolveRelative(gitDir, line)
			// A linked worktree's .git file points at <main>/.git/worktrees/<name>;
			// the repository root is the parent of its common dir.
			repoRoot = filepath.Dir(commonDir)
		}
	}
	if real, err := filepath.EvalSymlinks(repoRoot); err == nil {
		repoRoot = real
	}
	checkout := &gitCheckout{RepoRoot: repoRoot, Remote: readOriginURL(filepath.Join(commonDir, "config"))}
	head, err := os.ReadFile(filepath.Join(gitDir, "HEAD"))
	if err != nil {
		return checkout
	}
	line := strings.TrimSpace(string(head))
	if ref, ok := cutPrefixFold(line, "ref:"); ok {
		ref = strings.TrimSpace(ref)
		checkout.Branch = strings.TrimPrefix(ref, "refs/heads/")
		if sha, ok := readGitRef(gitDir, commonDir, ref); ok {
			checkout.Commit = shortSHA(sha)
		}
		return checkout
	}
	if isHexSHA(line) {
		checkout.Commit = shortSHA(line)
	}
	return checkout
}

// readOriginURL reads the url of the origin remote out of .git/config. An
// included config is not followed: Dura needs a stable scope, not a full
// git implementation.
func readOriginURL(configPath string) string {
	data, err := os.ReadFile(configPath)
	if err != nil {
		return ""
	}
	inOrigin := false
	for _, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(raw)
		if strings.HasPrefix(line, "[") {
			section := strings.TrimSpace(strings.Trim(line, "[]"))
			inOrigin = section == `remote "origin"` || section == "remote 'origin'"
			continue
		}
		if !inOrigin {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if ok && strings.TrimSpace(key) == "url" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

// readGitRef reads a branch ref, which lives in the common dir for a linked
// worktree and may be packed.
func readGitRef(gitDir, commonDir, ref string) (string, bool) {
	for _, dir := range []string{commonDir, gitDir} {
		if data, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(ref))); err == nil {
			if sha := strings.TrimSpace(string(data)); isHexSHA(sha) {
				return sha, true
			}
		}
	}
	data, err := os.ReadFile(filepath.Join(commonDir, "packed-refs"))
	if err != nil {
		return "", false
	}
	for _, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "^") {
			continue
		}
		sha, name, ok := strings.Cut(line, " ")
		if ok && strings.TrimSpace(name) == ref && isHexSHA(sha) {
			return sha, true
		}
	}
	return "", false
}

// normalizeRemoteURL turns the SSH, scp-like and HTTPS spellings of a remote
// into one stable scope: project:host/owner/repo.
func normalizeRemoteURL(raw string) string {
	value := strings.TrimSpace(raw)
	if value == "" {
		return ""
	}
	var host, path string
	if strings.Contains(value, "://") {
		parsed, err := url.Parse(value)
		if err != nil || (parsed.Hostname() == "" && parsed.Scheme != "file") {
			return ""
		}
		host = parsed.Hostname()
		if port := parsed.Port(); port != "" && port != "22" && port != "443" {
			host += ":" + port
		}
		path = parsed.Path
	} else {
		// scp-like: [user@]host:owner/repo.git
		at := strings.LastIndex(value, "@")
		rest := value
		if at >= 0 {
			rest = value[at+1:]
		}
		colon := strings.Index(rest, ":")
		if colon <= 0 {
			return ""
		}
		host, path = rest[:colon], rest[colon+1:]
	}
	host = strings.ToLower(strings.TrimSpace(host))
	var segments []string
	for _, segment := range strings.Split(path, "/") {
		segment = strings.TrimSpace(segment)
		if segment == "" || segment == "." || segment == ".." {
			continue
		}
		segments = append(segments, segment)
	}
	if len(segments) == 0 {
		return ""
	}
	segments[len(segments)-1] = strings.TrimSuffix(segments[len(segments)-1], ".git")
	if host == "" {
		// file:// has no host; the path alone identifies the repository.
		return "project:/" + strings.Join(segments, "/")
	}
	return "project:" + host + "/" + strings.Join(segments, "/")
}

// memorySlug names a scope's generated head file. The hash suffix keeps two
// scopes that differ only by punctuation from sharing a file.
func memorySlug(scope string) string {
	mapped := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_':
			return r
		}
		return '-'
	}, scope)
	collapsed := strings.Join(strings.FieldsFunc(mapped, func(r rune) bool { return r == '-' }), "-")
	if collapsed == "" {
		collapsed = "scope"
	}
	sum := sha256.Sum256([]byte(scope))
	return collapsed + "-" + hex.EncodeToString(sum[:4])
}

// MemoryAddInput is one thing a harness wants remembered.
type MemoryAddInput struct {
	Text    string   `json:"text"`
	Title   string   `json:"title,omitempty"`
	Kind    string   `json:"kind,omitempty"`
	Scope   string   `json:"scope,omitempty"`
	Cwd     string   `json:"cwd,omitempty"`
	Source  string   `json:"source,omitempty"`
	Origin  string   `json:"origin,omitempty"`
	Session string   `json:"session,omitempty"`
	Turn    int      `json:"turn,omitempty"`
	Files   []string `json:"files,omitempty"`
}

type MemoryAddResult struct {
	ID         string    `json:"id"`
	Scope      string    `json:"scope"`
	Kind       string    `json:"kind"`
	Source     string    `json:"source"`
	Origin     string    `json:"origin"`
	TS         time.Time `json:"ts"`
	Path       string    `json:"path"`
	PayloadRef string    `json:"payloadRef"`
	Branch     string    `json:"branch,omitempty"`
	Commit     string    `json:"commit,omitempty"`
	Cwd        string    `json:"cwd"`
}

// AddMemory appends one Markdown block to the day's file and journals the
// same entry as an immutable event. The Markdown write happens first: it is
// the source of truth, and a failed journal write says the entry was kept.
func (e *MemoryEngine) AddMemory(ctx context.Context, in MemoryAddInput) (MemoryAddResult, error) {
	if err := ctx.Err(); err != nil {
		return MemoryAddResult{}, err
	}
	if e.store == nil {
		return MemoryAddResult{}, errors.New("记忆存储未打开")
	}
	text := strings.TrimSpace(strings.ReplaceAll(in.Text, "\r\n", "\n"))
	title := oneLineText(in.Title)
	switch {
	case text == "":
		return MemoryAddResult{}, errors.New("记忆正文为空")
	case utf8.RuneCountInString(text) > memoryMaxRunes:
		return MemoryAddResult{}, fmt.Errorf("记忆正文最多 %d 字", memoryMaxRunes)
	}
	scope, err := e.resolveMemoryScope(in.Cwd, in.Scope)
	if err != nil {
		return MemoryAddResult{}, err
	}
	kind := strings.ToLower(strings.TrimSpace(in.Kind))
	if kind == "" {
		kind = "note"
	}
	if !slices.Contains(memoryKinds, kind) {
		return MemoryAddResult{}, fmt.Errorf("未知记忆类型 %q", in.Kind)
	}
	source := strings.ToLower(strings.TrimSpace(in.Source))
	if source == "" {
		source = "cli"
	}
	if !slices.Contains(memorySources, source) {
		return MemoryAddResult{}, fmt.Errorf("未知记忆来源 %q", in.Source)
	}
	origin := oneLineText(in.Origin)
	if origin == "" {
		origin = "dura"
	}
	session := oneLineText(in.Session)
	files := memoryFiles(in.Files)

	now := e.now()
	id := newMemoryID()
	rel := filepath.Join(memoryDailyDir, now.Format("2006-01-02")+".md")
	payloadRef := filepath.ToSlash(rel) + "#" + id
	block := memoryDailyBlock(id, now, scope, kind, source, origin, session, in.Turn, files, title, text)

	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.appendDaily(rel, block); err != nil {
		return MemoryAddResult{}, err
	}
	// repo is the scope without its scheme: a repository name, or a path for a
	// checkout without a remote.
	repo := strings.TrimPrefix(scope.Scope, "project:")
	repo = strings.TrimPrefix(repo, "dir:")
	if repo == memoryGlobalScope {
		repo = ""
	}
	ts := now.Format(time.RFC3339)
	if _, err := e.store.db.Exec(`INSERT INTO events
		(id, source, kind, scope, repo, cwd, branch, commit_sha, session_id, turn_seq, ts, payload_ref, body, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		id, source, kind, scope.Scope, repo, scope.Cwd, scope.Branch, scope.Commit,
		session, in.Turn, ts, payloadRef, text, ts); err != nil {
		return MemoryAddResult{}, fmt.Errorf("记忆已写入 %s，但登记事件失败：%w", filepath.ToSlash(rel), err)
	}
	// Make explicit memories immediately visible in Scoped Head, SessionStart
	// injection, and the UI without waiting for a consolidation pass. A later
	// consolidation pass still sees both this active revision and the event, so
	// it can merge, deduplicate or supersede it into v2.
	revTitle := title
	if revTitle == "" {
		revTitle = firstLineOf(text)
	}
	revAction := memoryAction{
		Op:           "add",
		Scope:        scope.Scope,
		Kind:         kind,
		Title:        revTitle,
		Content:      text,
		EvidenceRefs: []string{payloadRef},
	}
	var anchors []memoryAnchorSpec
	if kind == "pitfall" || kind == "failure" {
		anchorType := "pitfall"
		if kind == "failure" {
			anchorType = "error_symptom"
		}
		sig := revTitle
		if first := firstLineOf(text); first != "" && first != revTitle {
			sig = revTitle + "：" + first
		}
		anchors = append(anchors, memoryAnchorSpec{
			AnchorType: anchorType,
			Signature:  truncateBytes(oneLineText(sig), memoryAnchorSignatureRunes),
			Files:      files,
			Weight:     anchorTypeWeight[anchorType],
		})
	}
	revisionID := newRevisionID()
	if err := e.storeActions(func(tx *sql.Tx) error {
		if err := insertRevision(tx, revisionID, id, "", scope.Scope, revAction, ts); err != nil {
			return err
		}
		if len(anchors) > 0 {
			return insertAnchors(tx, id, revisionID, scope.Scope, anchors, ts)
		}
		return nil
	}); err != nil {
		return MemoryAddResult{}, fmt.Errorf("记忆已写入 %s，但写入活跃修订失败：%w", filepath.ToSlash(rel), err)
	}
	_, _ = e.projectMemory(ctx)
	return MemoryAddResult{ID: id, Scope: scope.Scope, Kind: kind, Source: source, Origin: origin,
		TS: now, Path: filepath.ToSlash(rel), PayloadRef: payloadRef,
		Branch: scope.Branch, Commit: scope.Commit, Cwd: scope.Cwd}, nil
}

func memoryDailyBlock(id string, at time.Time, scope MemoryScope, kind, source, origin, session string, turn int, files []string, title, text string) []byte {
	var b strings.Builder
	b.WriteString("<!-- memory:" + id + " -->\n")
	b.WriteString("## " + id + " · " + at.Format(time.RFC3339) + "\n\n")
	fmt.Fprintf(&b, "- id: %s\n", id)
	fmt.Fprintf(&b, "- ts: %s\n", at.Format(time.RFC3339))
	fmt.Fprintf(&b, "- scope: %s\n", scope.Scope)
	fmt.Fprintf(&b, "- kind: %s\n", kind)
	fmt.Fprintf(&b, "- origin: %s\n", origin)
	fmt.Fprintf(&b, "- source: %s\n", source)
	fmt.Fprintf(&b, "- cwd: %s\n", scope.Cwd)
	if scope.Branch != "" {
		fmt.Fprintf(&b, "- branch: %s\n", scope.Branch)
	}
	if scope.Commit != "" {
		fmt.Fprintf(&b, "- commit: %s\n", scope.Commit)
	}
	if session != "" {
		fmt.Fprintf(&b, "- session: %s\n", session)
	}
	if turn != 0 {
		fmt.Fprintf(&b, "- turn: %d\n", turn)
	}
	if len(files) > 0 {
		fmt.Fprintf(&b, "- files: %s\n", strings.Join(files, ", "))
	}
	b.WriteString("\n")
	if title != "" {
		b.WriteString("**" + title + "**\n\n")
	}
	b.WriteString(text)
	b.WriteString("\n\n")
	return []byte(b.String())
}

// appendDaily always appends: a day file is never rewritten, so earlier
// entries cannot be lost to a bad projection. A new file gets its day heading
// before the first block.
func (e *MemoryEngine) appendDaily(rel string, block []byte) error {
	path := filepath.Join(e.root, rel)
	if e.files != nil {
		if _, err := e.files.resolve(path, false); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	switch {
	case err == nil:
		heading := "# " + strings.TrimSuffix(filepath.Base(path), ".md") + "\n\n"
		if _, err := file.WriteString(heading); err != nil {
			_ = file.Close()
			return err
		}
	case errors.Is(err, os.ErrExist):
		file, err = os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
	default:
		return err
	}
	data := block
	for len(data) > 0 {
		written, writeErr := file.Write(data)
		if writeErr != nil {
			_ = file.Close()
			return writeErr
		}
		data = data[written:]
	}
	return errors.Join(file.Sync(), file.Close())
}

func newMemoryID() string {
	var raw [8]byte
	_, _ = rand.Read(raw[:])
	return "m_" + hex.EncodeToString(raw[:])
}

func newClaimOwnerID() string {
	var raw [8]byte
	_, _ = rand.Read(raw[:])
	return "own_" + hex.EncodeToString(raw[:])
}

func memoryFiles(files []string) []string {
	var out []string
	for _, file := range files {
		file = oneLineText(file)
		if file == "" || len(out) >= 20 {
			continue
		}
		if len([]rune(file)) > 200 {
			file = limitRunes(file, 200)
		}
		if !slices.Contains(out, file) {
			out = append(out, file)
		}
	}
	return out
}

// oneLineText makes a value safe for a single Markdown metadata line.
func oneLineText(s string) string {
	return strings.TrimSpace(strings.Join(strings.Fields(s), " "))
}

func cutPrefixFold(s, prefix string) (string, bool) {
	if len(s) < len(prefix) || !strings.EqualFold(s[:len(prefix)], prefix) {
		return s, false
	}
	return s[len(prefix):], true
}

func resolveRelative(base, path string) string {
	path = strings.TrimSpace(path)
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Clean(filepath.Join(base, path))
}

func shortSHA(sha string) string {
	sha = strings.TrimSpace(sha)
	if len(sha) > 7 {
		return sha[:7]
	}
	return sha
}

func isHexSHA(s string) bool {
	if len(s) < 7 || len(s) > 64 {
		return false
	}
	for _, r := range s {
		switch {
		case r >= '0' && r <= '9', r >= 'a' && r <= 'f', r >= 'A' && r <= 'F':
		default:
			return false
		}
	}
	return true
}

// InvalidateMemory marks every active revision of one memory as invalidated so
// it leaves Scoped Head and SessionStart injection while keeping its revision
// history intact for trace lookups.
func (e *MemoryEngine) InvalidateMemory(ctx context.Context, memoryID string) error {
	if e == nil || e.store == nil {
		return errors.New("记忆存储未打开")
	}
	memoryID = strings.TrimSpace(memoryID)
	if memoryID == "" {
		return errors.New("需要 memory_id")
	}
	var scope string
	err := e.store.db.QueryRow(`SELECT scope FROM revisions
		WHERE memory_id = ? AND status = 'active' LIMIT 1`, memoryID).Scan(&scope)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w：%s", errMemoryMissing, memoryID)
	}
	if err != nil {
		return err
	}
	stamp := e.now().UTC().Format(time.RFC3339)
	if _, err := e.store.db.Exec(`UPDATE revisions SET status = 'invalidated', invalid_at = ?
		WHERE memory_id = ? AND status = 'active'`, stamp, memoryID); err != nil {
		return err
	}
	if _, err := e.projectMemory(ctx); err != nil {
		return err
	}
	return nil
}
