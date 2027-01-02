package memory

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestNormalizeRemoteURLLowercasesOwnerRepoAndStaysStable(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"git@github.com:NanmiCoder/MediaCrawler.git": "project:github.com/nanmicoder/mediacrawler",
		"https://GitHub.com/NanmiCoder/MediaCrawler": "project:github.com/nanmicoder/mediacrawler",
		"ssh://git@github.com/Tsukisic/Dura.git":     "project:github.com/tsukisic/dura",
		"https://gitlab.example.com/Group/Sub/Repo/": "project:gitlab.example.com/group/sub/repo",
		"file:///Users/Someone/Repo.git":             "project:/Users/Someone/Repo",
	}
	for raw, want := range cases {
		if got := normalizeRemoteURL(raw); got != want {
			t.Errorf("normalizeRemoteURL(%q) = %q, want %q", raw, got, want)
		}
	}

	engine, _, _ := testEngine(t)
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "repo"), "https://github.com/NanmiCoder/MediaCrawler.git")
	worktree := addLinkedWorktree(t, repo, "feat/case")
	main, err := engine.resolveMemoryScope(repo, "")
	if err != nil {
		t.Fatal(err)
	}
	linked, err := engine.resolveMemoryScope(worktree, "")
	if err != nil {
		t.Fatal(err)
	}
	if main.Scope != "project:github.com/nanmicoder/mediacrawler" || linked.Scope != main.Scope {
		t.Fatalf("remote scope not normalized across clones/worktrees: main=%q linked=%q", main.Scope, linked.Scope)
	}
}

func TestScopeKindFrontmatterRoundTripAndEffectiveFallback(t *testing.T) {
	t.Parallel()
	engine, _, _ := testEngine(t)
	cards := []MemoryTopicCard{
		{
			Slug:      "personal-card",
			Title:     "个人事务",
			ScopeKind: "personal",
			Scopes:    []string{memoryGlobalScope},
			Body:      "# 个人事务\n\n- 私人内容",
		},
		{
			Slug:   "project-legacy",
			Title:  "项目旧卡",
			Scopes: []string{"project:github.com/example/repo"},
			Body:   "# 项目旧卡\n\n- 项目内容",
		},
	}
	for _, card := range cards {
		if _, err := engine.writeTopicCard(card); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(filepath.Join(engine.root, filepath.FromSlash(memoryTopicsDir), "personal-card.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "scope_kind: personal\n") {
		t.Fatalf("scope_kind not serialized:\n%s", raw)
	}
	reloaded, err := engine.ListTopicCards()
	if err != nil {
		t.Fatal(err)
	}
	bySlug := topicCardsBySlug(reloaded)
	if bySlug["personal-card"].ScopeKind != "personal" {
		t.Fatalf("scope_kind not parsed: %+v", bySlug["personal-card"])
	}
	if again := formatTopicCardMarkdown(parseTopicCardMarkdown(formatTopicCardMarkdown(bySlug["personal-card"]), "personal-card")); again != formatTopicCardMarkdown(bySlug["personal-card"]) {
		t.Fatalf("scope_kind round-trip drift:\n%s\n---\n%s", formatTopicCardMarkdown(bySlug["personal-card"]), again)
	}

	effectiveCases := []struct {
		name string
		card MemoryTopicCard
		want string
	}{
		{"explicit personal wins", MemoryTopicCard{ScopeKind: "personal", Scopes: []string{"project:x/y"}}, "personal"},
		{"explicit project wins", MemoryTopicCard{ScopeKind: "project", Always: true}, "project"},
		{"explicit domain wins", MemoryTopicCard{ScopeKind: "domain", Scopes: []string{"project:x/y"}}, "domain"},
		{"invalid explicit falls back to project scope", MemoryTopicCard{ScopeKind: "weird", Scopes: []string{"project:x/y"}}, "project"},
		{"project scope prefix", MemoryTopicCard{Scopes: []string{"project:dir:/workspace/demo"}}, "project"},
		{"always defaults domain", MemoryTopicCard{Always: true}, "domain"},
		{"global only domain", MemoryTopicCard{Scopes: []string{"global"}}, "domain"},
		{"empty defaults domain", MemoryTopicCard{}, "domain"},
	}
	for _, tc := range effectiveCases {
		if got := effectiveScopeKind(tc.card); got != tc.want {
			t.Errorf("%s: effectiveScopeKind() = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestSelectContextTopicsFiltersPersonalCardsInIsolatedProjectWorkspace(t *testing.T) {
	t.Parallel()
	engine, _, _ := testEngine(t)
	workspaceScope := "project:github.com/example/app"
	for _, card := range []MemoryTopicCard{
		{Slug: "personal-global", Title: "个人卡", ScopeKind: "personal", Scopes: []string{"global"}, Body: "# 个人卡\n\n- PERSONAL_BODY"},
		{Slug: "personal-always", Title: "个人常驻", ScopeKind: "personal", Always: true, Body: "# 个人常驻\n\n- PERSONAL_ALWAYS"},
		{Slug: "project-current", Title: "当前项目", Scopes: []string{workspaceScope}, Body: "# 当前项目\n\n- PROJECT_BODY"},
		{Slug: "project-other", Title: "其他项目", Scopes: []string{"project:github.com/example/other"}, Body: "# 其他项目\n\n- OTHER_BODY"},
		{Slug: "domain-shared", Title: "通用域", Scopes: []string{"global"}, Body: "# 通用域\n\n- DOMAIN_BODY"},
	} {
		if _, err := engine.writeTopicCard(card); err != nil {
			t.Fatal(err)
		}
	}
	selected, primaryCount, err := engine.SelectContextTopicsWithMeta(workspaceScope, "", 5)
	if err != nil {
		t.Fatal(err)
	}
	if primaryCount != 1 {
		t.Fatalf("primaryCount = %d, want 1", primaryCount)
	}
	slugs := make([]string, 0, len(selected))
	for _, card := range selected {
		slugs = append(slugs, card.Slug)
		if card.Slug == "personal-global" || card.Slug == "personal-always" {
			t.Fatalf("personal card leaked into isolated project workspace: %v", slugs)
		}
	}
	if !slices.Contains(slugs, "project-current") {
		t.Fatalf("current project card missing: %v", slugs)
	}

	// Deferred SessionStart also filters always:true personal cards.
	ctxRes, err := engine.ContextForSession(ContextInput{
		Scope:                workspaceScope,
		SessionID:            "sess-personal-filter",
		DeferAmbiguousTopics: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, card := range ctxRes.Topics {
		if card.Slug == "personal-always" {
			t.Fatalf("personal always card not filtered in deferred session start: %+v", ctxRes.Topics)
		}
	}

	// A personal card that explicitly matches the workspace means the
	// workspace is no longer pure coding isolation.
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug:      "personal-here",
		Title:     "本项目个人习惯",
		ScopeKind: "personal",
		Scopes:    []string{workspaceScope},
		Body:      "# 本项目个人习惯\n\n- PERSONAL_HERE",
	}); err != nil {
		t.Fatal(err)
	}
	all, err := engine.ListTopicCards()
	if err != nil {
		t.Fatal(err)
	}
	if isIsolatedProjectWorkspace(workspaceScope, "", all) {
		t.Fatal("workspace with matching personal card must not be isolated")
	}
	selected, _, err = engine.SelectContextTopicsWithMeta(workspaceScope, "", 5)
	if err != nil {
		t.Fatal(err)
	}
	foundPersonalHere := false
	for _, card := range selected {
		if card.Slug == "personal-here" {
			foundPersonalHere = true
		}
	}
	if !foundPersonalHere {
		t.Fatalf("matching personal card should be admitted: %+v", selected)
	}
}

func TestRecallDefaultIsolationAndAllProjectsOverride(t *testing.T) {
	t.Parallel()
	engine, _, _ := testEngine(t)
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "repo"), "https://github.com/Example/Current.git")
	scope := "project:github.com/example/current"
	for _, card := range []MemoryTopicCard{
		{Slug: "current-project", Title: "当前项目卡", Scopes: []string{scope}, Body: "# 当前项目卡\n\n- SHARED_NEEDLE current project"},
		{Slug: "other-project", Title: "其他项目卡", Scopes: []string{"project:github.com/example/other"}, Body: "# 其他项目卡\n\n- SHARED_NEEDLE other project"},
		{Slug: "personal-card", Title: "个人卡", ScopeKind: "personal", Scopes: []string{"global"}, Body: "# 个人卡\n\n- SHARED_NEEDLE personal"},
		{Slug: "domain-card", Title: "通用域卡", ScopeKind: "domain", Scopes: []string{"global"}, Body: "# 通用域卡\n\n- SHARED_NEEDLE domain"},
	} {
		if _, err := engine.writeTopicCard(card); err != nil {
			t.Fatal(err)
		}
	}

	keys := func(res MemoryRecallResult) []string {
		out := make([]string, 0, len(res.Hits))
		for _, hit := range res.Hits {
			out = append(out, hit.ReadKey)
		}
		return out
	}

	res, err := engine.Recall(context.Background(), MemoryRecallInput{
		Cwd:   repo,
		Query: "SHARED_NEEDLE",
		Layer: "topics",
		Limit: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	got := keys(res)
	if !slices.Contains(got, "topics/current-project.md") || !slices.Contains(got, "topics/domain-card.md") {
		t.Fatalf("current/domain topic missing from default recall: %v", got)
	}
	if slices.Contains(got, "topics/other-project.md") || slices.Contains(got, "topics/personal-card.md") {
		t.Fatalf("other project or unmatched personal topic leaked into default recall: %v", got)
	}

	allRes, err := engine.Recall(context.Background(), MemoryRecallInput{
		Cwd:         repo,
		Query:       "SHARED_NEEDLE",
		Layer:       "topics",
		Limit:       10,
		AllProjects: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	allGot := keys(allRes)
	for _, key := range []string{"topics/current-project.md", "topics/other-project.md", "topics/personal-card.md", "topics/domain-card.md"} {
		if !slices.Contains(allGot, key) {
			t.Fatalf("allProjects recall missing %s: %v", key, allGot)
		}
	}

	explicitRes, err := engine.Recall(context.Background(), MemoryRecallInput{
		Cwd:   repo,
		Scope: "global",
		Query: "SHARED_NEEDLE",
		Layer: "topics",
		Limit: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	explicitGot := keys(explicitRes)
	if !slices.Contains(explicitGot, "topics/other-project.md") || !slices.Contains(explicitGot, "topics/personal-card.md") {
		t.Fatalf("explicit scope recall should open cross-project search: %v", explicitGot)
	}

	// A matching personal card is kept while other unmatched project/personal
	// cards remain filtered in a project workspace.
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug:      "personal-here",
		Title:     "本项目个人卡",
		ScopeKind: "personal",
		Scopes:    []string{scope},
		Body:      "# 本项目个人卡\n\n- SHARED_NEEDLE personal here",
	}); err != nil {
		t.Fatal(err)
	}
	matchedRes, err := engine.Recall(context.Background(), MemoryRecallInput{
		Cwd:   repo,
		Query: "SHARED_NEEDLE",
		Layer: "topics",
		Limit: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	matchedGot := keys(matchedRes)
	if !slices.Contains(matchedGot, "topics/personal-here.md") {
		t.Fatalf("matching personal card should be kept: %v", matchedGot)
	}
	if slices.Contains(matchedGot, "topics/other-project.md") || slices.Contains(matchedGot, "topics/personal-card.md") {
		t.Fatalf("unmatched project/personal cards leaked with matching personal present: %v", matchedGot)
	}
}

func TestMCPMemoryRecallSchemaExposesAllProjects(t *testing.T) {
	t.Parallel()
	for _, tool := range memoryTools() {
		if tool.Name != "memory_recall" {
			continue
		}
		var schema struct {
			Properties map[string]struct {
				Type string `json:"type"`
			} `json:"properties"`
		}
		if err := json.Unmarshal(tool.InputSchema, &schema); err != nil {
			t.Fatal(err)
		}
		prop, ok := schema.Properties["allProjects"]
		if !ok || prop.Type != "boolean" {
			t.Fatalf("memory_recall schema missing boolean allProjects: %s", tool.InputSchema)
		}
		in, err := decodeMCPArgs[MemoryRecallInput](json.RawMessage(`{"query":"x","allProjects":true}`), "memory_recall")
		if err != nil || !in.AllProjects {
			t.Fatalf("allProjects arg not decoded: %+v err=%v", in, err)
		}
		return
	}
	t.Fatal("memory_recall tool not found")
}

func TestStoreRouteStateSkippedMigrationIsIdempotent(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	path := filepath.Join(home, "memory.db")
	ctx := t.Context()
	raw, err := sqlOpenLegacyRouteStateDB(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		store, err := openStore(path)
		if err != nil {
			t.Fatal(err)
		}
		var exists bool
		if err := store.db.QueryRowContext(ctx, `SELECT EXISTS (
			SELECT 1 FROM pragma_table_info('route_state') WHERE name = 'skipped'
		)`).Scan(&exists); err != nil || !exists {
			t.Fatalf("skipped column missing after migration: exists=%v err=%v", exists, err)
		}
		var names []string
		rows, err := store.db.QueryContext(ctx, `SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name`)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				t.Fatal(err)
			}
			names = append(names, name)
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(names, ","); got != "events,file_ownership,route_events,route_state,watermarks" {
			t.Fatalf("table allowlist changed: %s", got)
		}
		var skipped int
		if err := store.db.QueryRowContext(ctx, `SELECT skipped FROM route_state WHERE session_id = 'legacy'`).Scan(&skipped); err != nil || skipped != 0 {
			t.Fatalf("legacy skipped default = %d err=%v", skipped, err)
		}
		if err := store.close(); err != nil {
			t.Fatal(err)
		}
	}
}

func sqlOpenLegacyRouteStateDB(path string) (*sql.DB, error) {
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	if _, err := raw.ExecContext(context.Background(), `
		CREATE TABLE route_state (
			session_id TEXT NOT NULL PRIMARY KEY,
			scope TEXT NOT NULL,
			injected_json TEXT NOT NULL,
			last_prompt_hash TEXT NOT NULL,
			degraded_noticed INTEGER NOT NULL,
			updated_at TEXT NOT NULL
		);
		INSERT INTO route_state VALUES ('legacy', 'global', '[]', '', 0, '2026-11-27T00:00:00Z');
	`); err != nil {
		_ = raw.Close()
		return nil, err
	}
	return raw, nil
}
