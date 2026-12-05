package memory

import (
	"context"
	"encoding/json"
	"errors"
	"io"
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
	t.Setenv(duraMemoryEnv, memRoot)
	t.Setenv(dataDirEnv, filepath.Join(root, "data"))
	if err := ensureMemoryDirs(memRoot); err != nil {
		t.Fatal(err)
	}
	store, files, err := openMemory(memRoot, storePath(filepath.Join(root, "data")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.close() })
	return newMemoryEngine(store, files, memRoot, Config{}), store, memRoot
}

// seedRevision inserts one version of a memory and indexes its anchors.
type seedRevision struct {
	id      string
	parent  string
	scope   string
	title   string
	content string
	status  string
	from    string
}

func seedMemory(t *testing.T, store *Store, memoryID string, revisions []seedRevision, anchors []MemoryAnchor) {
	t.Helper()
	for _, revision := range revisions {
		refs, err := json.Marshal([]string{"daily/2026-11-27.md#" + revision.id})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.db.Exec(`INSERT INTO revisions
				(id, memory_id, parent_id, scope, kind, title, content, evidence_refs, status, valid_from, created_at)
			VALUES (?, ?, NULLIF(?, ''), ?, 'fact', ?, ?, ?, ?, ?, ?)`,
			revision.id, memoryID, revision.parent, revision.scope, revision.title,
			revision.content, string(refs), revision.status, revision.from, revision.from); err != nil {
			t.Fatal(err)
		}
	}
	for _, anchor := range anchors {
		files, err := json.Marshal(anchor.Files)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.db.Exec(`INSERT INTO anchors
				(id, revision_id, memory_id, scope, anchor_type, signature, files_json, weight, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			anchor.ID, anchor.RevisionID, memoryID, anchor.Scope, anchor.Type,
			anchor.Signature, string(files), anchor.Weight, "2026-11-27T01:00:00Z"); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.RebuildAnchorsFTS(); err != nil {
		t.Fatal(err)
	}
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
		if got := normalizeRemoteURL(raw); got != want && !(raw == "file:///Users/someone/repo.git" && got == "project:/Users/someone/repo") {
			t.Errorf("normalizeRemoteURL(%q) = %q, want %q", raw, got, want)
		}
	}
}

func TestMemoryScopeFallsBackToDirectory(t *testing.T) {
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

func TestSensitiveMemoryIsRefusedAndOrdinaryNumbersPass(t *testing.T) {
	refused := []struct{ text, want string }{
		{"我的密码是 hunter2", "密码"},
		{"OPENAI_API_KEY=sk-abcdefghijklmnop1234", "密钥"},
		{"token ghp_abcdefghijklmnopqrstuvwx", "密钥"},
		{"github_pat_11ABCDEFG0123456789_abcdefghijklmnop", "密钥"},
		{"AKIAIOSFODNN7EXAMPLE 是访问密钥", "密钥"},
		{"-----BEGIN OPENSSH PRIVATE KEY-----\nabc\n", "私钥"},
		{"card 4111 1111 1111 1111", "银行卡"},
		{"手机号 13800138000", "银行卡"},
		{"身份证 110101199003071234", "身份证"},
		{"验证码 839201 已发送", "验证码"},
		{"卡号 6222021234567890123", "卡号"},
		{"联系我 zhang.san+dev@example.com", "邮箱"},
		{"我住在朝阳区建国路 88 号 3 单元", "地址"},
		{"PIN 4321", "密码"},
	}
	for _, sample := range refused {
		reason := sensitiveReason(sample.text)
		if reason == "" {
			t.Errorf("not refused: %q", sample.text)
			continue
		}
		if !strings.Contains(reason, sample.want) {
			t.Errorf("reason for %q = %q, want it to mention %q", sample.text, reason, sample.want)
		}
	}
	allowed := []string{
		"Go 1.27.3 上 modernc.org/sqlite 1.62.0 编译正常",
		"服务监听 127.0.0.1:43873，只有本机可连",
		"提交 3f9c1a2 修好了 wt.execPath 的竞态",
		"2026-11-27 决定把记忆放在 ~/.agents/memory",
		"端口 8080 被占用时改用 8081",
		"版本 v2 的 head 来自 revisions 表",
		"短 sha 8d3f0aa 与长 sha 8d3f0aa1b2c3d4e5f60718293a4b5c6d7e8f90a1 都只是标识",
		"窗口 2026-11-27T02:45:00+08:00 内没有报错",
		"refresh the token before the request to avoid a 401",
		"用 tokenize = 'unicode61' 建 FTS5 表",
	}
	for _, text := range allowed {
		if reason := sensitiveReason(text); reason != "" {
			t.Errorf("refused a harmless note %q as %q", text, reason)
		}
	}
}

func TestAddMemoryAppendsDailyFileAndJournalsEvent(t *testing.T) {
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

func TestAddMemoryRefusesSensitiveTextAndBadInput(t *testing.T) {
	engine, store, memRoot := testEngine(t)
	if _, err := engine.AddMemory(context.Background(), MemoryAddInput{Text: "我的密码是 hunter2"}); !errors.Is(err, errMemorySensitive) {
		t.Fatalf("sensitive text accepted: %v", err)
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
}

// The core of the design: a match on a superseded failure must answer with the
// revision that is valid now, never with the failure itself.
func TestRecallResolvesFailedAnchorToActiveHead(t *testing.T) {
	cases := []struct {
		name    string
		query   string
		files   []string
		anchor  MemoryAnchor
		english bool
	}{
		{name: "english", english: true,
			query: "panic: assignment to entry in nil map", files: []string{"internal/store/cache.go"},
			anchor: MemoryAnchor{ID: "a_en", RevisionID: "r1", Scope: "project:github.com/tsukisic/agents",
				Type: "failed_hypothesis", Signature: "store.go panic: assignment to entry in nil map",
				Files: []string{"internal/store/cache.go"}, Weight: 1.4}},
		{name: "chinese",
			query: "重新加载后崩溃", files: []string{"store.go"},
			anchor: MemoryAnchor{ID: "a_zh", RevisionID: "r1", Scope: "project:github.com/tsukisic/agents",
				Type: "error_symptom", Signature: "重新加载后崩溃，映射表没有初始化",
				Files: []string{"store.go"}, Weight: 1.3}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			engine, store, _ := testEngine(t)
			const memoryID = "m_cache_init"
			seedMemory(t, store, memoryID, []seedRevision{
				{id: "r1", scope: tc.anchor.Scope, title: "缓存初始化", status: "superseded",
					content: "用惰性 map 写入缓存", from: "2026-11-27T01:00:00Z"},
				{id: "r2", parent: "r1", scope: tc.anchor.Scope, title: "缓存初始化", status: "active",
					content: "在构造函数里初始化 map 再写入缓存", from: "2026-11-27T02:00:00Z"},
			}, []MemoryAnchor{tc.anchor})

			result, err := engine.Recall(context.Background(), MemoryRecallInput{
				Scope: tc.anchor.Scope, Query: tc.query, Files: tc.files})
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Hits) != 1 {
				t.Fatalf("hits: %+v", result.Hits)
			}
			hit := result.Hits[0]
			if hit.MemoryID != memoryID || hit.HeadRevisionID != "r2" || hit.MatchedRevisionID != "r1" {
				t.Fatalf("resolved wrong revision: %+v", hit)
			}
			if hit.MatchedAnchor.ID != tc.anchor.ID || hit.MatchedAnchor.Signature != tc.anchor.Signature {
				t.Fatalf("matched anchor: %+v", hit.MatchedAnchor)
			}
			if !strings.Contains(hit.HeadContent, "初始化") || strings.Contains(hit.HeadContent, "惰性 map 写入缓存") {
				t.Fatalf("head content is not the active version: %q", hit.HeadContent)
			}
			if hit.PromptHint == "" || !strings.Contains(hit.PromptHint, tc.anchor.Signature) ||
				!strings.Contains(hit.PromptHint, "初始化") {
				t.Fatalf("prompt hint: %q", hit.PromptHint)
			}
			if len(hit.EvidenceRefs) == 0 {
				t.Fatalf("missing evidence refs: %+v", hit)
			}
		})
	}
}

func TestRecallPrefersScopedHeadAndFallsBackToGlobal(t *testing.T) {
	engine, store, _ := testEngine(t)
	const memoryID = "m_scope_head"
	scope := "project:github.com/tsukisic/agents"
	seedMemory(t, store, memoryID, []seedRevision{
		{id: "r1", scope: scope, title: "端口选择", status: "superseded",
			content: "固定 8080", from: "2026-11-27T01:00:00Z"},
		{id: "r2", parent: "r1", scope: memoryGlobalScope, title: "端口选择", status: "active",
			content: "先探测空闲端口再写入配置", from: "2026-11-27T02:00:00Z"},
	}, []MemoryAnchor{{ID: "a_port", RevisionID: "r1", Scope: scope, Type: "pitfall",
		Signature: "8080 端口被占用导致启动失败", Files: []string{"service.go"}, Weight: 1.2}})

	result, err := engine.Recall(context.Background(), MemoryRecallInput{Scope: scope, Query: "8080 端口被占用"})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].HeadRevisionID != "r2" || result.Hits[0].Scope != memoryGlobalScope {
		t.Fatalf("global fallback: %+v", result.Hits)
	}

	seedMemory(t, store, memoryID, []seedRevision{
		{id: "r3", parent: "r2", scope: scope, title: "端口选择", status: "active",
			content: "本仓库固定用 43999 并写进配置", from: "2026-11-27T03:00:00Z"},
	}, nil)
	result, err = engine.Recall(context.Background(), MemoryRecallInput{Scope: scope, Query: "8080 端口被占用"})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].HeadRevisionID != "r3" {
		t.Fatalf("scoped head not preferred: %+v", result.Hits)
	}
}

func TestRecallIgnoresOtherProjectsAndDeduplicatesByMemory(t *testing.T) {
	engine, store, _ := testEngine(t)
	seedMemory(t, store, "m_theirs", []seedRevision{
		{id: "o1", scope: "project:github.com/other/repo", title: "别的项目", status: "active",
			content: "别的项目的做法", from: "2026-11-27T01:00:00Z"},
	}, []MemoryAnchor{{ID: "a_other", RevisionID: "o1", Scope: "project:github.com/other/repo",
		Type: "failed_hypothesis", Signature: "cache.go panic nil map", Files: []string{"cache.go"}, Weight: 1.4}})
	result, err := engine.Recall(context.Background(), MemoryRecallInput{
		Scope: "project:github.com/tsukisic/agents", Query: "cache.go panic nil map", Files: []string{"cache.go"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 0 {
		t.Fatalf("another project's failure leaked: %+v", result.Hits)
	}

	// Two anchors on one memory yield one hit, not two injections.
	seedMemory(t, store, "m_multi", []seedRevision{
		{id: "p1", scope: "project:github.com/tsukisic/agents", title: "多锚点", status: "active",
			content: "唯一正确做法", from: "2026-11-27T01:00:00Z"},
	}, []MemoryAnchor{
		{ID: "a_m1", RevisionID: "p1", Scope: "project:github.com/tsukisic/agents", Type: "failed_hypothesis",
			Signature: "nil map panic in cache.go", Files: []string{"cache.go"}, Weight: 1.4},
		{ID: "a_m2", RevisionID: "p1", Scope: "project:github.com/tsukisic/agents", Type: "error_symptom",
			Signature: "panic cache.go nil map again", Files: []string{"cache.go"}, Weight: 1.3},
	})
	result, err = engine.Recall(context.Background(), MemoryRecallInput{
		Scope: "project:github.com/tsukisic/agents", Query: "nil map panic cache.go", Files: []string{"cache.go"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].MemoryID != "m_multi" {
		t.Fatalf("dedupe: %+v", result.Hits)
	}
}

func TestRecallDegradesWhenJevIsSlowOrBroken(t *testing.T) {
	engine, store, _ := testEngine(t)
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		_, _ = w.Write([]byte(`{"model":"typesafe/jev-latest","answers":{}}`))
	}))
	defer slow.Close()
	engine.JevEndpoint = slow.URL
	scope := "project:github.com/tsukisic/agents"
	seedMemory(t, store, "m_jev", []seedRevision{
		{id: "j1", scope: scope, title: "Jev 降级", status: "active",
			content: "慢判别不影响召回", from: "2026-11-27T01:00:00Z"},
	}, []MemoryAnchor{{ID: "a_jev", RevisionID: "j1", Scope: scope, Type: "error_symptom",
		Signature: "jev timeout blocks recall", Files: []string{"llm.go"}, Weight: 1.3}})

	start := time.Now()
	result, err := engine.Recall(context.Background(), MemoryRecallInput{
		Scope: scope, Query: "jev timeout blocks recall", UseJev: true, JevTimeoutMs: 40})
	if err != nil {
		t.Fatalf("a slow classifier must not fail recall: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("recall ignored the Jev deadline: %s", elapsed)
	}
	if result.JevUsed || result.JevDegraded == "" {
		t.Fatalf("degradation not reported: %+v", result)
	}
	if len(result.Hits) != 1 || result.Hits[0].HeadRevisionID != "j1" {
		t.Fatalf("coarse hits lost: %+v", result.Hits)
	}
}

func TestRecallUsesJevToRankCandidates(t *testing.T) {
	engine, store, _ := testEngine(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			Questions map[string]struct {
				Instructions map[string]string `json:"instructions"`
			} `json:"questions"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
		}
		answers := map[string]any{}
		for id, question := range payload.Questions {
			choice := "unrelated"
			if strings.Contains(question.Instructions["anchor"], "nil map") {
				choice = "relevant"
			}
			answers[id] = map[string]any{"type": "choice", "choice": choice,
				"probabilities": map[string]float64{"relevant": 0.1, "unrelated": 0.9}}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"model": "typesafe/jev-latest", "answers": answers})
	}))
	defer server.Close()
	engine.JevEndpoint = server.URL
	scope := "project:github.com/tsukisic/agents"
	seedMemory(t, store, "m_keep", []seedRevision{
		{id: "k1", scope: scope, title: "保留", status: "active",
			content: "初始化 map", from: "2026-11-27T01:00:00Z"},
	}, []MemoryAnchor{{ID: "a_keep", RevisionID: "k1", Scope: scope, Type: "failed_hypothesis",
		Signature: "nil map panic in cache", Files: []string{"cache.go"}, Weight: 1.4}})
	seedMemory(t, store, "m_drop", []seedRevision{
		{id: "d1", scope: scope, title: "丢弃", status: "active",
			content: "另一件事", from: "2026-11-27T01:00:00Z"},
	}, []MemoryAnchor{{ID: "a_drop", RevisionID: "d1", Scope: scope, Type: "failed_hypothesis",
		Signature: "cache invalidation design note", Files: []string{"cache.go"}, Weight: 1.4}})

	result, err := engine.Recall(context.Background(), MemoryRecallInput{
		Scope: scope, Query: "nil map cache", Files: []string{"cache.go"}, UseJev: true})
	if err != nil {
		t.Fatal(err)
	}
	if !result.JevUsed || result.Candidates < 2 {
		t.Fatalf("jev did not run over both candidates: %+v", result)
	}
	if len(result.Hits) != 1 || result.Hits[0].MemoryID != "m_keep" {
		t.Fatalf("jev ranking: %+v", result.Hits)
	}
}

func TestContextReturnsProfileHeadAndIndex(t *testing.T) {
	engine, store, memRoot := testEngine(t)
	scope := "project:github.com/tsukisic/agents"
	if err := engine.files.WriteMarkdown(filepath.Join(memRoot, memoryProfileFile),
		"# 画像\n\n- 用简体中文，称呼 akane\n", "control"); err != nil {
		t.Fatal(err)
	}
	seedMemory(t, store, "m_head", []seedRevision{
		{id: "h1", scope: scope, title: "记忆底座", status: "active",
			content: "切面 A 只给 Scoped Head 与极薄索引", from: "2026-11-27T01:00:00Z"},
	}, nil)

	result, err := engine.Context("", scope)
	if err != nil {
		t.Fatal(err)
	}
	if result.Scope != scope || !strings.Contains(result.Profile, "称呼 akane") {
		t.Fatalf("profile: %+v", result)
	}
	if result.ProjectHeadSource != "db" || !strings.Contains(result.ProjectHead, "切面 A 只给 Scoped Head") ||
		!strings.Contains(result.ProjectHead, "h1") {
		t.Fatalf("head from store: %+v", result)
	}
	if !strings.Contains(result.Index, scope) {
		t.Fatalf("index: %q", result.Index)
	}

	// A generated core file wins over the assembled one.
	rel := filepath.Join(memoryProjectDir, memorySlug(scope)+".md")
	if err := engine.files.WriteMarkdown(filepath.Join(memRoot, rel), "# 生成的项目 Head\n", "control"); err != nil {
		t.Fatal(err)
	}
	result, err = engine.Context("", scope)
	if err != nil {
		t.Fatal(err)
	}
	if result.ProjectHeadSource != "file" || !strings.Contains(result.ProjectHead, "生成的项目 Head") {
		t.Fatalf("head from file: %+v", result)
	}
	// The index file also wins.
	if err := engine.files.WriteMarkdown(filepath.Join(memRoot, memoryIndexFile), "# 索引\n\n- 手写一行\n", "control"); err != nil {
		t.Fatal(err)
	}
	result, err = engine.Context("", scope)
	if err != nil || !strings.Contains(result.Index, "手写一行") {
		t.Fatalf("index file: %+v %v", result, err)
	}
}

func TestHookCheckTriggersAtWindowAndCoolsDownOnErrors(t *testing.T) {
	engine, store, _ := testEngine(t)
	scope := "project:github.com/tsukisic/agents"
	seedMemory(t, store, "m_window", []seedRevision{
		{id: "w1", scope: scope, title: "构建失败", status: "superseded",
			content: "先跑 go build 再看日志", from: "2026-11-27T01:00:00Z"},
		{id: "w2", parent: "w1", scope: scope, title: "构建失败", status: "active",
			content: "先清了 build cache 再跑 go build ./...", from: "2026-11-27T02:00:00Z"},
	}, []MemoryAnchor{{ID: "a_build", RevisionID: "w1", Scope: scope, Type: "error_symptom",
		Signature: "store.go nil map panic after go build", Files: []string{"store.go"}, Weight: 1.3}})

	base := HookCheckInput{SessionID: "session-window", Scope: scope, ToolName: "Bash",
		ToolArgsSummary: "go build ./...", Files: []string{"store.go"}, WindowSize: 50}
	for i := 1; i < 50; i++ {
		result, err := engine.HookCheck(context.Background(), base)
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
		if i == memoryHookDefaultNudgeWindow {
			if result.ToolCount != i || !result.Triggered || result.Reason != "nudge" || !result.ShouldInject || len(result.Hits) != 0 || !strings.Contains(result.AdditionalContext, "memory_recall") {
				t.Fatalf("call %d expected lightweight nudge: %+v", i, result)
			}
			continue
		}
		if result.ToolCount != i || result.Triggered || result.ShouldInject || result.AdditionalContext != "" {
			t.Fatalf("call %d injected early: %+v", i, result)
		}
	}
	// The fast path really is the fast path: no model endpoint is configured,
	// so a recall attempt here would have to fail loudly instead of silently
	// costing a classifier call.
	result, err := engine.HookCheck(context.Background(), base)
	if err != nil {
		t.Fatalf("call 50: %v", err)
	}
	if !result.Triggered || result.Reason != "window" || !result.ShouldInject {
		t.Fatalf("call 50 did not trigger: %+v", result)
	}
	if len(result.Hits) != 1 || result.Hits[0].HeadRevisionID != "w2" {
		t.Fatalf("call 50 hits: %+v", result.Hits)
	}
	if !strings.Contains(result.AdditionalContext, "清了 build cache") ||
		!strings.Contains(result.AdditionalContext, "control-memory") {
		t.Fatalf("injected context: %q", result.AdditionalContext)
	}

	// An error triggers immediately, but the same memory is not injected twice.
	withError := base
	withError.ErrorText = "panic: assignment to entry in nil map (store.go)"
	result, err = engine.HookCheck(context.Background(), withError)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Triggered || !strings.HasPrefix(result.Reason, "error") || result.ShouldInject {
		t.Fatalf("error re-injected a cooled memory: %+v", result)
	}
	if !strings.Contains(result.Reason, "cooled") {
		t.Fatalf("cooldown not reported: %q", result.Reason)
	}
	if result.ErrorCount != 1 {
		t.Fatalf("error count: %+v", result)
	}
	// A different failure still gets through.
	seedMemory(t, store, "m_other", []seedRevision{
		{id: "x1", scope: scope, title: "迁移", status: "active",
			content: "migration 需要先锁表", from: "2026-11-27T03:00:00Z"},
	}, []MemoryAnchor{{ID: "a_migrate", RevisionID: "x1", Scope: scope, Type: "failed_hypothesis",
		Signature: "migration deadlock without table lock", Files: []string{"migrate.go"}, Weight: 1.4}})
	other := base
	other.ErrorText = "migration deadlock: table lock missing"
	other.Files = []string{"migrate.go"}
	result, err = engine.HookCheck(context.Background(), other)
	if err != nil {
		t.Fatal(err)
	}
	if !result.ShouldInject || len(result.Hits) != 1 || result.Hits[0].MemoryID != "m_other" {
		t.Fatalf("new failure not injected: %+v", result)
	}

	// The window state persists across calls.
	var toolCount, errorCount int
	var filesJSON string
	if err := store.db.QueryRow(`SELECT tool_count, error_count, recent_files_json FROM hook_windows WHERE session_id = ?`,
		"session-window").Scan(&toolCount, &errorCount, &filesJSON); err != nil {
		t.Fatal(err)
	}
	if toolCount != 52 || errorCount != 2 {
		t.Fatalf("persisted window %d/%d", toolCount, errorCount)
	}
	var files []string
	if err := json.Unmarshal([]byte(filesJSON), &files); err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 || files[len(files)-1] != "migrate.go" {
		t.Fatalf("recent files: %v", files)
	}
}

func TestHookCheckRequiresSession(t *testing.T) {
	engine, _, _ := testEngine(t)
	if _, err := engine.HookCheck(context.Background(), HookCheckInput{}); err == nil {
		t.Fatal("accepted a hook check without a session")
	}
}

func TestTraceReturnsWholeChainWithAnchorsAndSummaries(t *testing.T) {
	engine, store, _ := testEngine(t)
	scope := "project:github.com/tsukisic/agents"
	seedMemory(t, store, "m_trace", []seedRevision{
		{id: "t1", scope: scope, title: "第一版", status: "superseded",
			content: "在 handler 里 new map", from: "2026-11-27T01:00:00Z"},
		{id: "t2", parent: "t1", scope: scope, title: "第二版", status: "failed",
			content: "用 sync.Once 初始化", from: "2026-11-27T02:00:00Z"},
		{id: "t3", parent: "t2", scope: scope, title: "第三版", status: "active",
			content: "在 NewStore 里初始化 map", from: "2026-11-27T03:00:00Z"},
	}, []MemoryAnchor{{ID: "a_trace", RevisionID: "t1", Scope: scope, Type: "superseded_attempt",
		Signature: "handler 里 new map 后一直为 nil", Files: []string{"handler.go"}, Weight: 1.1}})

	// A saved activity summary in the same window is the Computer History side.
	engine.ActivityReader = sliceSummaryReader{
		{Level: intervalLevel, From: mustTime(t, "2026-11-27T00:50:00Z"), To: mustTime(t, "2026-11-27T01:10:00Z"),
			Title: "调试缓存初始化", Text: "在 IDE 里改 store.go"},
		{Level: intervalLevel, From: mustTime(t, "2026-11-25T00:00:00Z"), To: mustTime(t, "2026-11-25T01:00:00Z"),
			Title: "无关", Text: "另一天"},
	}

	trace, err := engine.Trace(context.Background(), "m_trace")
	if err != nil {
		t.Fatal(err)
	}
	if len(trace.Revisions) != 3 {
		t.Fatalf("revisions: %+v", trace.Revisions)
	}
	if trace.Revisions[0].ID != "t1" || trace.Revisions[2].ID != "t3" || trace.Revisions[2].Status != "active" {
		t.Fatalf("chain order: %+v", trace.Revisions)
	}
	if trace.Revisions[1].ParentID != "t1" || trace.Revisions[2].InvalidAt != "" {
		t.Fatalf("chain links: %+v", trace.Revisions)
	}
	if len(trace.Anchors) != 1 || trace.Anchors[0].ID != "a_trace" {
		t.Fatalf("anchors: %+v", trace.Anchors)
	}
	if len(trace.Summaries) != 1 || trace.Summaries[0].Title != "调试缓存初始化" {
		t.Fatalf("summaries: %+v", trace.Summaries)
	}
	if _, err := engine.Trace(context.Background(), "m_missing"); !errors.Is(err, errMemoryMissing) {
		t.Fatalf("unknown memory: %v", err)
	}
	if _, err := engine.Trace(context.Background(), " "); err == nil {
		t.Fatal("accepted an empty memory id")
	}
}

func mustTime(t *testing.T, value string) time.Time {
	t.Helper()
	at, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatal(err)
	}
	return at
}

func TestReadOnlyServesWhitelistedMemoryFiles(t *testing.T) {
	engine, _, memRoot := testEngine(t)
	engine.now = func() time.Time { return mustTime(t, "2026-11-27T02:45:00Z") }
	if err := engine.files.WriteMarkdown(filepath.Join(memRoot, memoryProfileFile), "# 画像\n", "control"); err != nil {
		t.Fatal(err)
	}
	result, err := engine.AddMemory(context.Background(), MemoryAddInput{Text: "一条记忆", Cwd: memRoot})
	if err != nil {
		t.Fatal(err)
	}
	result2, err := engine.Read("profile")
	if err != nil || !strings.Contains(result2.Content, "画像") || result2.Path != memoryProfileFile {
		t.Fatalf("profile read: %+v %v", result2, err)
	}
	day, err := engine.Read("daily/2026-11-27.md")
	if err != nil || !strings.Contains(day.Content, "一条记忆") {
		t.Fatalf("daily read: %+v %v", day, err)
	}
	today, err := engine.Read("")
	if err != nil || !strings.Contains(today.Content, "一条记忆") {
		t.Fatalf("default read: %+v %v", today, err)
	}
	sizeScope, err := engine.Read("project:github.com/tsukisic/agents")
	wantPath := filepath.ToSlash(filepath.Join(memoryProjectDir, memorySlug("project:github.com/tsukisic/agents")+".md"))
	if err != nil || sizeScope.Path != wantPath {
		t.Fatalf("scope head read: %+v %v (want %q)", sizeScope, err, wantPath)
	}
	// Reading through a memory id gives the day file it lives in.
	if _, err := engine.Read(result.ID); err != nil {
		t.Fatalf("read by memory id: %v", err)
	}
	for _, target := range []string{"../secret", "/etc/passwd", "daily/../../escape.md", "daily/not-a-day.md", "core/other.md"} {
		if _, err := engine.Read(target); err == nil {
			t.Fatalf("read escaped the whitelist: %q", target)
		}
	}
}

func TestWatchersAndInboxRoundTrip(t *testing.T) {
	engine, _, _ := testEngine(t)
	scope, err := engine.resolveMemoryScope("", "project:github.com/tsukisic/agents")
	if err != nil {
		t.Fatal(err)
	}
	watcher, err := engine.AddWatcher(WatcherInput{Kind: "inbox", Scope: scope.Scope,
		Condition: "项目一阶段完成后提醒复盘", Cooldown: 600})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(watcher.ID, "w_") || !watcher.Enabled || watcher.Scope != scope.Scope {
		t.Fatalf("watcher: %+v", watcher)
	}
	if _, err := engine.AddWatcher(WatcherInput{Kind: "nonsense", Condition: "x"}); err == nil {
		t.Fatal("accepted an unknown watcher kind")
	}
	if _, err := engine.AddWatcher(WatcherInput{}); err == nil {
		t.Fatal("accepted a watcher without a condition")
	}
	listed, err := engine.ListWatchers(scope.Scope)
	if err != nil || len(listed) != 1 || listed[0].ID != watcher.ID {
		t.Fatalf("list: %+v %v", listed, err)
	}
	if specs := string(watcher.Spec); !strings.Contains(specs, "项目一阶段完成后提醒复盘") {
		t.Fatalf("spec: %s", specs)
	}
	if other, err := engine.ListWatchers("project:github.com/other/repo"); err != nil || len(other) != 0 {
		t.Fatalf("scope filter: %+v %v", other, err)
	}
	if ok, err := engine.DeleteWatcher(watcher.ID); err != nil || !ok {
		t.Fatalf("delete: %v %v", ok, err)
	}
	if ok, err := engine.DeleteWatcher(watcher.ID); err != nil || ok {
		t.Fatalf("delete twice: %v %v", ok, err)
	}

	item, err := engine.PushInbox(InboxInput{Title: "复盘记忆重构", Body: "看一下阶段 3 的验收",
		Source: "watcher", Scope: scope.Scope, Payload: json.RawMessage(`{"memoryId":"m_1"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(item.ID, "i_") || item.Status != "pending" || item.Scope != scope.Scope {
		t.Fatalf("inbox item: %+v", item)
	}
	if _, err := engine.PushInbox(InboxInput{}); err == nil {
		t.Fatal("accepted an inbox item without a title")
	}
	pending, err := engine.ListInbox("", 0)
	if err != nil || len(pending) != 1 || pending[0].ID != item.ID {
		t.Fatalf("list pending: %+v %v", pending, err)
	}
	if _, err := engine.ListInbox("nonsense", 0); err == nil {
		t.Fatal("accepted an unknown inbox status")
	}
	if ok, err := engine.AckInbox(item.ID); err != nil || !ok {
		t.Fatalf("ack: %v %v", ok, err)
	}
	if pending, err := engine.ListInbox("pending", 0); err != nil || len(pending) != 0 {
		t.Fatalf("acked item still pending: %+v %v", pending, err)
	}
	if acked, err := engine.ListInbox("acked", 0); err != nil || len(acked) != 1 || acked[0].AckedAt == "" {
		t.Fatalf("acked list: %+v %v", acked, err)
	}
	if ok, err := engine.AckInbox(item.ID); err != nil || ok {
		t.Fatalf("ack twice: %v %v", ok, err)
	}
	if _, err := engine.AckInbox("i_missing"); err == nil {
		t.Fatal("acked an unknown item")
	}
	second, err := engine.PushInbox(InboxInput{Title: "第二条"})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := engine.DismissInbox(second.ID); err != nil || !ok {
		t.Fatalf("dismiss: %v %v", ok, err)
	}
	if all, err := engine.ListInbox("all", 0); err != nil || len(all) != 2 {
		t.Fatalf("all list: %+v %v", all, err)
	}
}

// The CLI must work with no menu bar app: the offline path opens the same
// database itself, and closes it.
func TestMemoryAccessFallsBackOfflineAndSharesState(t *testing.T) {
	_, store, memRoot := testEngine(t)
	root, err := dataRoot()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	if _, running := runningSocket(); running {
		t.Fatal("a socket appeared in a temporary data directory")
	}
	// The engine above already wrote through its own handle; the CLI path must
	// see the same rows and write through the same file.
	if _, err := store.db.Exec(`INSERT INTO inbox (id, title, status, created_at)
		VALUES ('i_shared', '共享条目', 'pending', '2026-11-27T02:00:00Z')`); err != nil {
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
	var items []InboxItem
	if err := access.call(context.Background(), "/inbox/list", map[string]any{"status": "pending", "limit": 10}, &items); err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 || items[0].ID != "i_shared" {
		t.Fatalf("offline list: %+v", items)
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
}

func TestMemoryDispatchRejectsUnknownPathsAndBadJSON(t *testing.T) {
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
func TestMemoryCLIAddContextRecallTraceAndRead(t *testing.T) {
	_, store, memRoot := testEngine(t)
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "repo"), "git@github.com:tsukisic/agents.git")
	scope := "project:github.com/tsukisic/agents"
	var stdout, stderr strings.Builder

	run := func(args ...string) string {
		t.Helper()
		stdout.Reset()
		stderr.Reset()
		if err := runMemoryCommand(context.Background(), args, &stdout, &stderr); err != nil {
			t.Fatalf("Control memory %v: %v (%s)", args, err, stderr.String())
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

	// A failed hypothesis under the same scope, then a recall through it.
	seedMemory(t, store, "m_cli", []seedRevision{
		{id: "cli1", scope: scope, title: "CLI 召回", status: "superseded",
			content: "旧的错误做法", from: "2026-11-27T01:00:00Z"},
		{id: "cli2", parent: "cli1", scope: scope, title: "CLI 召回", status: "active",
			content: "新的正确做法", from: "2026-11-27T02:00:00Z"},
	}, []MemoryAnchor{{ID: "a_cli", RevisionID: "cli1", Scope: scope, Type: "error_symptom",
		Signature: "CLI recall symptom", Files: []string{"store.go"}, Weight: 1.3}})
	recallReply := run("recall", "--query", "CLI recall symptom", "--cwd", repo, "--files", "store.go")
	var recallResult MemoryRecallResult
	if err := json.Unmarshal([]byte(recallReply), &recallResult); err != nil {
		t.Fatalf("recall: %q %v", recallReply, err)
	}
	if len(recallResult.Hits) != 1 || recallResult.Hits[0].HeadRevisionID != "cli2" {
		t.Fatalf("recall hits: %+v", recallResult.Hits)
	}

	hookReply := run("hook-check", "--session", "s-cli", "--cwd", repo, "--tool", "Bash",
		"--args", "go test ./...", "--window", "50")
	var hook HookCheckResult
	if err := json.Unmarshal([]byte(hookReply), &hook); err != nil {
		t.Fatalf("hook-check: %q %v", hookReply, err)
	}
	if hook.ToolCount != 1 || hook.ShouldInject || hook.Triggered {
		t.Fatalf("hook-check fast path: %+v", hook)
	}

	traceReply := run("trace", "--id", "m_cli")
	var trace MemoryTraceResult
	if err := json.Unmarshal([]byte(traceReply), &trace); err != nil || len(trace.Revisions) != 2 {
		t.Fatalf("trace: %q %v", traceReply, err)
	}

	readReply := run("read", "--target", "daily/"+result.TS.Format("2006-01-02")+".md")
	var read MemoryReadResult
	if err := json.Unmarshal([]byte(readReply), &read); err != nil || !strings.Contains(read.Content, "CLI 写入的记忆") {
		t.Fatalf("read: %q %v", readReply, err)
	}

	// The sensitive guard is reachable from the CLI, and reaches the engine.
	stdout.Reset()
	stderr.Reset()
	err := runMemoryCommand(context.Background(), []string{"add", "--text", "密码是 hunter2", "--cwd", repo}, &stdout, &stderr)
	if !errors.Is(err, errMemorySensitive) {
		t.Fatalf("sensitive add: %v", err)
	}
	// A command that needs a subcommand says so.
	if err := runMemoryCommand(context.Background(), nil, &stdout, &stderr); err == nil {
		t.Fatal("memory without a subcommand was accepted")
	}
	if err := runMemoryCommand(context.Background(), []string{"nope"}, &stdout, &stderr); err == nil {
		t.Fatal("unknown memory subcommand was accepted")
	}
	// Nothing the CLI refused reached the daily file.
	data, err := os.ReadFile(filepath.Join(memRoot, "daily", result.TS.Format("2006-01-02")+".md"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "hunter2") {
		t.Fatal("sensitive text reached the daily file")
	}
}

func TestMemoryCLIWatchAndInboxCommands(t *testing.T) {
	_, _, _ = testEngine(t)
	var stdout, stderr strings.Builder
	run := func(command func(context.Context, []string, io.Writer, io.Writer) error, args ...string) string {
		t.Helper()
		stdout.Reset()
		stderr.Reset()
		if err := command(context.Background(), args, &stdout, &stderr); err != nil {
			t.Fatalf("%v: %v (%s)", args, err, stderr.String())
		}
		return stdout.String()
	}

	addReply := run(runWatchCommand, "add", "--condition", "阶段三完成后提醒复盘",
		"--kind", "inbox", "--scope", "project:github.com/tsukisic/agents", "--cooldown", "600")
	var watcher Watcher
	if err := json.Unmarshal([]byte(addReply), &watcher); err != nil || watcher.ID == "" {
		t.Fatalf("watch add: %q %v", addReply, err)
	}
	var watchers []Watcher
	if err := json.Unmarshal([]byte(run(runWatchCommand, "list")), &watchers); err != nil || len(watchers) != 1 {
		t.Fatalf("watch list: %v %v", watchers, err)
	}
	run(runWatchCommand, "remove", watcher.ID)

	// A check with no watcher is a zero-call pass: nothing to judge, nothing
	// written, and the report says so.
	checkReply := run(runWatchCommand, "check")
	var check WatcherCheckReport
	if err := json.Unmarshal([]byte(checkReply), &check); err != nil || check.Candidates != 0 || check.Triggered != 0 {
		t.Fatalf("watch check: %q %v", checkReply, err)
	}

	pushReply := run(runInboxCommand, "push", "--title", "复盘", "--body", "看验收标准", "--source", "cli")
	var item InboxItem
	if err := json.Unmarshal([]byte(pushReply), &item); err != nil || item.ID == "" {
		t.Fatalf("inbox push: %q %v", pushReply, err)
	}
	var items []InboxItem
	if err := json.Unmarshal([]byte(run(runInboxCommand, "list")), &items); err != nil || len(items) != 1 {
		t.Fatalf("inbox list: %v %v", items, err)
	}
	run(runInboxCommand, "ack", item.ID)
	if err := json.Unmarshal([]byte(run(runInboxCommand, "list")), &items); err != nil || len(items) != 0 {
		t.Fatalf("inbox after ack: %v %v", items, err)
	}
}

// With the app running, the CLI must go through its socket, so the memory a
// human sees in the menu bar and the memory a harness writes are one.
func TestMemoryAccessUsesTheRunningSocket(t *testing.T) {
	engine, store, _ := testEngine(t)
	// A unix socket path is capped near 104 bytes, so this test needs a short
	// data root; the real one (~/Library/Application Support/Control) is short.
	short, err := os.MkdirTemp("/tmp", "control-")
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
	socket := DefaultSocketPath(root)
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
	// code. The error's identity does not cross the socket, so the CLI test
	// above checks errors.Is on the in-process path and this one checks words.
	err = access.call(context.Background(), "/memory/add", MemoryAddInput{Text: "我的密码是 hunter2"}, nil)
	if err == nil || !strings.Contains(err.Error(), "敏感信息") {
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
