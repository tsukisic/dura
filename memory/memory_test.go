package memory

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// testEngine builds a memory engine on throwaway directories and points every
// path Control reads through at them, so no test can reach the real memory.
func testEngine(t *testing.T) (*MemoryEngine, *Store, string) {
	t.Helper()
	root := t.TempDir()
	memRoot := filepath.Join(root, "memory")
	dataDir := filepath.Join(root, "data")
	if err := ensureMemoryDirs(memRoot); err != nil {
		t.Fatal(err)
	}
	store, files, err := openMemory(memRoot, storePath(dataDir))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.close() })
	return newMemoryEngine(store, files, memRoot, Config{DataDir: dataDir, MemoryDir: memRoot}), store, memRoot
}

// writeGitRepo builds a checkout whose .git entry is real enough for the scope
// resolver: a config with an origin remote, a HEAD and one branch ref.
func writeGitRepo(t *testing.T, dir, remote string) string {
	t.Helper()
	const sha = "3f9c1a2b7d4e5f60819273a4b5c6d7e8f90a1b2c"
	gitDir := filepath.Join(dir, ".git")
	for _, sub := range []string{"refs/heads", "objects"} {
		if err := os.MkdirAll(filepath.Join(gitDir, sub), 0700); err != nil {
			t.Fatal(err)
		}
	}
	config := "[core]\n\trepositoryformatversion = 0\n"
	if remote != "" {
		config += "[remote \"origin\"]\n\turl = " + remote + "\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n"
	}
	if err := os.WriteFile(filepath.Join(gitDir, "config"), []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(gitDir, "HEAD"), []byte("ref: refs/heads/main\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(gitDir, "refs", "heads", "main"), []byte(sha+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	return dir
}

// addLinkedWorktree creates the .git file and per-worktree HEAD of a linked
// checkout, exactly as `git worktree add` lays it out.
func addLinkedWorktree(t *testing.T, repo, branch string) string {
	t.Helper()
	const sha = "3f9c1a2b7d4e5f60819273a4b5c6d7e8f90a1b2c"
	worktree := filepath.Join(t.TempDir(), "wt")
	if err := os.MkdirAll(worktree, 0700); err != nil {
		t.Fatal(err)
	}
	admin := filepath.Join(repo, ".git", "worktrees", "wt")
	if err := os.MkdirAll(admin, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(admin, "commondir"), []byte("../..\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(admin, "HEAD"), []byte("ref: refs/heads/"+branch+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	refPath := filepath.Join(repo, ".git", "refs", "heads", branch)
	if err := os.MkdirAll(filepath.Dir(refPath), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(refPath, []byte(sha+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(worktree, ".git"), []byte("gitdir: "+admin+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	return worktree
}

func TestMemoryScopeIsIdenticalAcrossWorktrees(t *testing.T) {
	t.Parallel()
	engine, _, _ := testEngine(t)
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "repo"), "git@github.com:tsukisic/agents.git")
	worktree := addLinkedWorktree(t, repo, "feat/memory")

	main, err := engine.resolveMemoryScope(repo, "")
	if err != nil {
		t.Fatal(err)
	}
	linked, err := engine.resolveMemoryScope(worktree, "")
	if err != nil {
		t.Fatal(err)
	}
	if main.Scope != "project:github.com/tsukisic/agents" {
		t.Fatalf("main scope: %q", main.Scope)
	}
	if linked.Scope != main.Scope {
		t.Fatalf("worktree scope %q differs from main %q", linked.Scope, main.Scope)
	}
	// The checkout metadata still differs, which is what trace needs.
	if linked.Branch != "feat/memory" || main.Branch != "main" {
		t.Fatalf("branches: %q / %q", main.Branch, linked.Branch)
	}
	if main.Commit != "3f9c1a2" || linked.Commit != main.Commit {
		t.Fatalf("commits: %q / %q", main.Commit, linked.Commit)
	}
	if linked.RepoRoot != main.RepoRoot {
		t.Fatalf("repo roots differ: %q / %q", main.RepoRoot, linked.RepoRoot)
	}
	// A nested subdirectory of a worktree is still the same project.
	nested, err := engine.resolveMemoryScope(filepath.Join(worktree, "internal", "store"), "")
	if err != nil {
		t.Fatal(err)
	}
	if nested.Scope != main.Scope {
		t.Fatalf("nested scope %q", nested.Scope)
	}
	// An explicit scope always wins.
	explicit, err := engine.resolveMemoryScope(worktree, "global")
	if err != nil || explicit.Scope != "global" || explicit.Origin != "explicit" {
		t.Fatalf("explicit scope: %+v %v", explicit, err)
	}
}

func TestMemoryScopeNormalizesRemoteSpellings(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"git@github.com:tsukisic/agents.git":           "project:github.com/tsukisic/agents",
		"https://github.com/tsukisic/agents.git":       "project:github.com/tsukisic/agents",
		"ssh://git@github.com/tsukisic/agents":         "project:github.com/tsukisic/agents",
		"ssh://git@github.com:22/tsukisic/agents.git":  "project:github.com/tsukisic/agents",
		"https://GitHub.com/tsukisic/agents/":          "project:github.com/tsukisic/agents",
		"git@gitlab.example.com:group/sub/agents.git":  "project:gitlab.example.com/group/sub/agents",
		"https://gitlab.example.com:8443/group/agents": "project:gitlab.example.com:8443/group/agents",
		"file:///Users/someone/repo.git":               "project:/Users/someone/repo",
		"git@github.com:tsukisic/.agents.git":          "project:github.com/tsukisic/.agents",
		"https://user:token@github.com/owner/repo.git": "project:github.com/owner/repo",
		"":             "",
		"not-a-remote": "",
	}
	for raw, want := range cases {
		if got := normalizeRemoteURL(raw); got != want && (raw != "file:///Users/someone/repo.git" || got != "project:/Users/someone/repo") {
			t.Errorf("normalizeRemoteURL(%q) = %q, want %q", raw, got, want)
		}
	}
}

func TestMemoryScopeFallsBackToDirectory(t *testing.T) {
	t.Parallel()
	engine, _, _ := testEngine(t)
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "repo"), "")
	worktree := addLinkedWorktree(t, repo, "feat/no-remote")
	sub := filepath.Join(worktree, "internal")
	if err := os.MkdirAll(sub, 0700); err != nil {
		t.Fatal(err)
	}
	resolvedRepo, err := filepath.EvalSymlinks(repo)
	if err != nil {
		t.Fatal(err)
	}
	scope, err := engine.resolveMemoryScope(sub, "")
	if err != nil {
		t.Fatal(err)
	}
	// Without a remote the main repository root is the stable key, not the
	// worktree, so the two checkouts still agree.
	if scope.Scope != "project:dir:"+resolvedRepo {
		t.Fatalf("dir scope %q, want project:dir:%s", scope.Scope, resolvedRepo)
	}
	plain := t.TempDir()
	dirScope, err := engine.resolveMemoryScope(plain, "")
	if err != nil {
		t.Fatal(err)
	}
	resolvedPlain, err := filepath.EvalSymlinks(plain)
	if err != nil {
		t.Fatal(err)
	}
	if dirScope.Scope != "project:dir:"+resolvedPlain || dirScope.Origin != "dir" {
		t.Fatalf("plain dir scope %+v", dirScope)
	}
}

func TestMemoryAllowsChineseTechnicalTermsInAddAndTopicCard(t *testing.T) {
	t.Parallel()
	engine, _, _ := testEngine(t)
	ctx := context.Background()

	// 1. AddMemory accepts Chinese technical descriptions mentioning 身份证 / 密码 / 密钥.
	res, err := engine.AddMemory(ctx, MemoryAddInput{
		Title: "鉴权字段与密钥轮换说明",
		Text:  "排查登录流程：密码哈希改用 argon2id，密钥从环境变量读取，身份证号校验仅在表单层脱敏展示。",
		Kind:  "decision",
		Scope: "global",
	})
	if err != nil {
		t.Fatalf("AddMemory refused technical note containing 身份证/密码/密钥: %v", err)
	}
	if res.ID == "" {
		t.Fatalf("expected memory ID, got %+v", res)
	}

	// Topic card consolidation / merge accepts cards containing 身份证 / 密码 / 密钥.
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug:  "auth-src",
		Title: "鉴权子卡",
		Body:  "# 鉴权子卡\n\n- 密码重置链路与身份证实名校验走独立接口。",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug:  "auth-dst",
		Title: "鉴权总卡",
		Body:  "# 鉴权总卡\n\n- 密钥轮换周期 90 天。",
	}); err != nil {
		t.Fatal(err)
	}
	merged, _, _, err := engine.MergeTopicCards(ctx, "auth-src", "auth-dst", "合并鉴权主题", false, false, time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("MergeTopicCards refused topic card containing 身份证/密码/密钥: %v", err)
	}
	for _, want := range []string{"密码", "身份证", "密钥"} {
		if !strings.Contains(merged.Body, want) {
			t.Fatalf("merged topic card missing %q:\n%s", want, merged.Body)
		}
	}
}

func TestAddMemoryAppendsDailyFileAndJournalsEvent(t *testing.T) {
	t.Parallel()
	engine, store, memRoot := testEngine(t)
	day := "2026-11-27"
	engine.now = func() time.Time {
		at, err := time.Parse(time.RFC3339, day+"T02:45:00Z")
		if err != nil {
			t.Fatal(err)
		}
		return at
	}
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "repo"), "https://github.com/tsukisic/agents.git")
	result, err := engine.AddMemory(context.Background(), MemoryAddInput{
		Text: "把 FTS5 索引当作可重建的派生数据", Title: "派生索引", Kind: "decision",
		Cwd: repo, Origin: "claude-code", Session: "s-1", Turn: 3, Files: []string{"store.go", "store.go"}})
	if err != nil {
		t.Fatal(err)
	}
	if result.Scope != "project:github.com/tsukisic/agents" || result.Kind != "decision" ||
		result.Path != "daily/"+day+".md" || !strings.HasPrefix(result.ID, "m_") {
		t.Fatalf("result: %+v", result)
	}
	if result.PayloadRef != "daily/"+day+".md#"+result.ID {
		t.Fatalf("payload ref %q", result.PayloadRef)
	}
	data, err := os.ReadFile(filepath.Join(memRoot, "daily", day+".md"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"# " + day, "<!-- memory:" + result.ID + " -->", "- scope: " + result.Scope,
		"- kind: decision", "- origin: claude-code", "- session: s-1", "- turn: 3",
		"- files: store.go", "把 FTS5 索引当作可重建的派生数据", "**派生索引**"} {
		if !strings.Contains(string(data), want) {
			t.Fatalf("daily file misses %q:\n%s", want, data)
		}
	}
	// A second entry appends: the first one is still there, whole.
	if _, err := engine.AddMemory(context.Background(), MemoryAddInput{Text: "第二条记忆", Cwd: repo}); err != nil {
		t.Fatal(err)
	}
	data, err = os.ReadFile(filepath.Join(memRoot, "daily", day+".md"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(data), "<!-- memory:") != 2 || !strings.Contains(string(data), "把 FTS5 索引当作可重建的派生数据") {
		t.Fatalf("append lost an entry:\n%s", data)
	}
	var source, scope, payloadRef, body, session string
	var turn int
	if err := store.db.QueryRow(`SELECT source, scope, payload_ref, body, session_id, turn_seq FROM events WHERE id = ?`, result.ID).
		Scan(&source, &scope, &payloadRef, &body, &session, &turn); err != nil {
		t.Fatal(err)
	}
	if source != "cli" || scope != result.Scope || payloadRef != result.PayloadRef ||
		body != "把 FTS5 索引当作可重建的派生数据" || session != "s-1" || turn != 3 {
		t.Fatalf("event row: %q %q %q %q %q %d", source, scope, payloadRef, body, session, turn)
	}
}

func TestAddMemoryRefusesBadInput(t *testing.T) {
	t.Parallel()
	engine, store, memRoot := testEngine(t)
	for _, in := range []MemoryAddInput{
		{Text: "   "},
		{Text: "正常内容", Kind: "nonsense"},
		{Text: "正常内容", Source: "nonsense"},
		{Text: strings.Repeat("长", memoryMaxRunes+1)},
	} {
		if _, err := engine.AddMemory(context.Background(), in); err == nil {
			t.Fatalf("accepted invalid input %+v", in)
		}
	}
	var count int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("refused entry was journaled: %d %v", count, err)
	}
	entries, err := os.ReadDir(filepath.Join(memRoot, "daily"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("refused entry was written: %v", entries)
	}
}

// The core of the design: a match on a superseded failure must answer with the
// revision that is valid now, never with the failure itself.
func mustTime(t *testing.T, value string) time.Time {
	t.Helper()
	at, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatal(err)
	}
	return at
}

func TestReadOnlyServesWhitelistedMemoryFiles(t *testing.T) {
	t.Parallel()
	engine, _, memRoot := testEngine(t)
	engine.now = func() time.Time { return mustTime(t, "2026-11-27T02:45:00Z") }
	result, err := engine.AddMemory(context.Background(), MemoryAddInput{Text: "一条记忆", Cwd: memRoot})
	if err != nil {
		t.Fatal(err)
	}
	day, err := engine.Read("daily/2026-11-27.md")
	if err != nil || !strings.Contains(day.Content, "一条记忆") {
		t.Fatalf("daily read: %+v %v", day, err)
	}
	today, err := engine.Read("")
	if err != nil || !strings.Contains(today.Content, "一条记忆") {
		t.Fatalf("default read: %+v %v", today, err)
	}
	read, err := engine.Recall(t.Context(), MemoryRecallInput{Target: result.PayloadRef})
	if err != nil || read.Content != day.Content {
		t.Fatalf("recall target with fragment: %+v err=%v", read, err)
	}
	if _, err := engine.Recall(t.Context(), MemoryRecallInput{Query: "冲突", Target: result.Path}); err == nil {
		t.Fatal("recall accepted query and target together")
	}
	for _, target := range []string{"../secret", "/etc/passwd", "daily/../../escape.md", "daily/not-a-day.md", "core/other.md"} {
		if _, err := engine.Read(target); err == nil {
			t.Fatalf("read escaped the whitelist: %q", target)
		}
	}
}

// The CLI must work with no menu bar app: the offline path opens the same
// database itself, and closes it.
func TestMemoryAccessFallsBackOfflineAndSharesState(t *testing.T) {
	engine, _, memRoot := testEngine(t)
	dataDir := filepath.Join(filepath.Dir(memRoot), "data")
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", memRoot)
	if err := os.MkdirAll(dataDir, 0700); err != nil {
		t.Fatal(err)
	}
	root, err := dataRoot()
	if err != nil {
		t.Fatal(err)
	}
	if root != dataDir {
		t.Fatalf("dataRoot() = %q, want %q", root, dataDir)
	}
	if _, running := runningSocket(); running {
		t.Fatal("a socket appeared in a temporary data directory")
	}
	// The engine above already wrote through its own handle; the CLI path must
	// see the same rows and write through the same file.
	seeded, err := engine.AddMemory(context.Background(), MemoryAddInput{
		Text:  "共享记忆条目",
		Scope: "global",
		Kind:  "fact",
	})
	if err != nil {
		t.Fatal(err)
	}
	access, err := openMemoryAccess()
	if err != nil {
		t.Fatal(err)
	}
	defer access.close()
	if access.socket != "" || access.engine == nil {
		t.Fatalf("offline access: %+v", access)
	}
	var recalled MemoryRecallResult
	if err := access.call(t.Context(), "/memory/recall", MemoryRecallInput{Target: seeded.Path}, &recalled); err != nil || recalled.Path != seeded.Path || !strings.Contains(recalled.Content, "共享记忆条目") {
		t.Fatalf("offline recall: %+v err=%v", recalled, err)
	}
	var added MemoryAddResult
	if err := access.call(context.Background(), "/memory/add",
		MemoryAddInput{Text: "离线也能记记忆", Cwd: memRoot}, &added); err != nil {
		t.Fatal(err)
	}
	if added.ID == "" {
		t.Fatalf("offline add: %+v", added)
	}
	if _, err := os.Stat(filepath.Join(memRoot, added.Path)); err != nil {
		t.Fatalf("daily file: %v", err)
	}
	readBack, err := engine.Recall(t.Context(), MemoryRecallInput{Target: added.PayloadRef})
	if err != nil || !strings.Contains(readBack.Content, added.ID) || !strings.Contains(readBack.Content, "离线也能记记忆") {
		t.Fatalf("offline add not visible to original engine.Recall: %+v err=%v", readBack, err)
	}
}

func TestMemoryDispatchRejectsUnknownPathsAndBadJSON(t *testing.T) {
	t.Parallel()
	engine, _, _ := testEngine(t)
	if _, err := engine.memoryDispatch(context.Background(), "/memory/nope", nil); err == nil {
		t.Fatal("unknown path accepted")
	}
	if _, err := engine.memoryDispatch(context.Background(), "/memory/add", []byte("{not json")); err == nil {
		t.Fatal("bad JSON accepted")
	}
	var unused *MemoryEngine
	if _, err := unused.memoryDispatch(context.Background(), "/memory/add", nil); err == nil {
		t.Fatal("nil engine accepted a request")
	}
}

// The CLI is what a harness actually runs, so the command layer is exercised
// end to end, offline, and against a real daily file.
func TestMemoryCLIAddContextRecallAndRead(t *testing.T) {
	_, _, memRoot := testEngine(t)
	dataDir := filepath.Join(filepath.Dir(memRoot), "data")
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", memRoot)
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "repo"), "git@github.com:tsukisic/agents.git")
	scope := "project:github.com/tsukisic/agents"
	var stdout, stderr strings.Builder

	run := func(args ...string) string {
		t.Helper()
		stdout.Reset()
		stderr.Reset()
		if err := runMemoryCommand(context.Background(), args, &stdout, &stderr); err != nil {
			t.Fatalf("dura memory %v: %v (%s)", args, err, stderr.String())
		}
		return stdout.String()
	}

	added := run("add", "--text", "CLI 写入的记忆", "--title", "CLI", "--kind", "fact", "--cwd", repo,
		"--files", "store.go,memory.go", "--session", "s-cli", "--turn", "2")
	var result MemoryAddResult
	if err := json.Unmarshal([]byte(added), &result); err != nil {
		t.Fatalf("add reply %q: %v", added, err)
	}
	if result.Scope != scope || result.ID == "" || result.Kind != "fact" {
		t.Fatalf("add: %+v", result)
	}
	if !strings.Contains(added, `"scope": "`+scope+`"`) {
		t.Fatalf("add reply is not indented JSON: %q", added)
	}
	// A bare positional body works too.
	positional := run("add", "位置参数写入的记忆", "--cwd", repo)
	var second MemoryAddResult
	if err := json.Unmarshal([]byte(positional), &second); err != nil || second.ID == "" {
		t.Fatalf("positional add: %q %v", positional, err)
	}

	contextReply := run("context", "--cwd", repo)
	var contextResult MemoryContextResult
	if err := json.Unmarshal([]byte(contextReply), &contextResult); err != nil || contextResult.Scope != scope {
		t.Fatalf("context: %q %v", contextReply, err)
	}

	recallReply := run("recall", "--query", "CLI 写入", "--cwd", repo)
	var recallResult MemoryRecallResult
	if err := json.Unmarshal([]byte(recallReply), &recallResult); err != nil || len(recallResult.Hits) != 1 || recallResult.Hits[0].ReadKey != result.Path {
		t.Fatalf("recall: %q %v", recallReply, err)
	}

	readReply := run("read", "--target", "daily/"+result.TS.Format("2006-01-02")+".md")
	var read MemoryReadResult
	if err := json.Unmarshal([]byte(readReply), &read); err != nil || !strings.Contains(read.Content, "CLI 写入的记忆") {
		t.Fatalf("read: %q %v", readReply, err)
	}

	// A command that needs a subcommand says so.
	if err := runMemoryCommand(context.Background(), nil, &stdout, &stderr); err == nil {
		t.Fatal("memory without a subcommand was accepted")
	}
	if err := runMemoryCommand(context.Background(), []string{"nope"}, &stdout, &stderr); err == nil {
		t.Fatal("unknown memory subcommand was accepted")
	}
}

// With the app running, the CLI must go through its socket, so the memory a
// human sees in the menu bar and the memory a harness writes are one.
func TestMemoryAccessUsesTheRunningSocket(t *testing.T) {
	engine, store, _ := testEngine(t)
	// A unix socket path is capped near 104 bytes, so this test needs a short
	// data root; the real one (~/Library/Application Support/dura) is short.
	short, err := os.MkdirTemp("/tmp", "dura-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(short) })
	t.Setenv(dataDirEnv, short)
	root, err := dataRoot()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	socket := DefaultMemorySocketPath(root)
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	registerMemoryHandlers(mux, engine)
	server := &http.Server{Handler: mux}
	go server.Serve(listener)
	t.Cleanup(func() { server.Close() })

	if _, running := runningSocket(); !running {
		t.Fatal("the running socket was not detected")
	}
	access, err := openMemoryAccess()
	if err != nil {
		t.Fatal(err)
	}
	defer access.close()
	if access.socket != socket || access.engine != nil {
		t.Fatalf("access did not pick the socket: %+v", access)
	}
	var added MemoryAddResult
	if err := access.call(context.Background(), "/memory/add",
		MemoryAddInput{Text: "通过 socket 写入", Scope: "global"}, &added); err != nil {
		t.Fatal(err)
	}
	if added.Scope != "global" || added.ID == "" {
		t.Fatalf("socket add: %+v", added)
	}
	// The row landed in the app's own store, which is the point of the socket.
	var body string
	if err := store.db.QueryRow(`SELECT body FROM events WHERE id = ?`, added.ID).Scan(&body); err != nil || body != "通过 socket 写入" {
		t.Fatalf("socket write did not reach the app store: %q %v", body, err)
	}
	// A failing request comes back as the engine's own message, not a status
	// code.
	err = access.call(context.Background(), "/memory/add", MemoryAddInput{Text: "   "}, nil)
	if err == nil || !strings.Contains(err.Error(), "记忆正文为空") {
		t.Fatalf("socket error lost: %v", err)
	}
	// A dead socket falls back rather than failing the command.
	server.Close()
	if _, running := runningSocket(); running {
		t.Fatal("closed socket still reported as running")
	}
	offline, err := openMemoryAccess()
	if err != nil || offline.engine == nil {
		t.Fatalf("offline fallback: %+v %v", offline, err)
	}
	offline.close()
}

func TestRecallV2AnchorsFiltersAndWindowing(t *testing.T) {
	t.Parallel()
	engine, _, memRoot := testEngine(t)
	engine.now = func() time.Time { return mustTime(t, "2026-12-10T09:00:00Z") }
	added, err := engine.AddMemory(t.Context(), MemoryAddInput{Text: "alpha_anchor 原始结论", Scope: "global", Origin: "codex", Session: "sess-daily-1"})
	if err != nil {
		t.Fatal(err)
	}
	for rel, content := range map[string]string{
		"core/topics/net.md":                "---\nslug: net\ntitle: \"网络\"\nupdated_at: \"2026-12-08T00:00:00Z\"\n---\n\n" + strings.Repeat("无关背景填充内容。\n", 260) + "尾部关键命中：tail_needle_kv 调优。\n",
		"summaries/2026-12-05-codex-old.md": "---\nsession_id: sess-old-42\nagent: codex\ntopic: \"旧排障\"\nupdated_at: \"2026-12-05T10:00:00Z\"\nmemory_ids: " + added.ID + "\n---\n\n仅含 capgate 关键词。\n",
		"summaries/2026-12-12-dura-new.md":  "---\nsession_id: sess-new-99\nagent: dura\ntopic: \"新排障\"\nupdated_at: \"2026-12-12T10:00:00Z\"\n---\n\n同时含 capgate 与 pgpool 调优。\n",
	} {
		p := filepath.Join(memRoot, rel)
		_ = os.MkdirAll(filepath.Dir(p), 0o700)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		in      MemoryRecallInput
		wantN   int
		wantTop string
	}{
		{MemoryRecallInput{Query: added.ID}, 2, added.Path},
		{MemoryRecallInput{Query: "session_id:sess-old-42"}, 1, "summaries/2026-12-05-codex-old.md"},
		{MemoryRecallInput{Query: "sess-daily-1"}, 1, added.Path},
		{MemoryRecallInput{Query: "capgate", Layer: "summaries", After: "2026-12-10", Before: "2026-12-15", Agent: "dura"}, 1, "summaries/2026-12-12-dura-new.md"},
		{MemoryRecallInput{Query: "capgate pgpool"}, 1, "summaries/2026-12-12-dura-new.md"},
		{MemoryRecallInput{Query: "capgate missingtoken"}, 2, ""},
		{MemoryRecallInput{Query: "今天天气怎么样"}, 0, ""},
		{MemoryRecallInput{Query: "what is the capital of france"}, 0, ""},
	} {
		if res, err := engine.Recall(t.Context(), tc.in); err != nil || len(res.Hits) != tc.wantN || (tc.wantTop != "" && res.Hits[0].ReadKey != tc.wantTop) {
			t.Fatalf("recall %+v => %+v err=%v", tc.in, res.Hits, err)
		}
	}
	if _, err := engine.Recall(t.Context(), MemoryRecallInput{Query: "capgate", Layer: "bogus"}); err == nil {
		t.Fatal("expected invalid layer error")
	}
	var jevHit string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ State map[string]string }
		_ = json.NewDecoder(r.Body).Decode(&req)
		jevHit = req.State["hit_0"]
		_, _ = w.Write([]byte(`{"model":"jev-test","answers":{"hit_0":{"type":"noul","noul":0.95}}}`))
	}))
	defer srv.Close()
	engine.JevEndpoint = srv.URL
	if res, err := engine.Recall(t.Context(), MemoryRecallInput{Query: "tail_needle_kv", UseJev: true}); err != nil || len(res.Hits) != 1 || !strings.Contains(res.Hits[0].Content, "tail_needle_kv") || !strings.Contains(jevHit, "tail_needle_kv") {
		t.Fatalf("tail window/jev: %+v jev=%q err=%v", res, jevHit, err)
	}
}
