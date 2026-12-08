package memory

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The consolidator tests drive one whole end-to-end pass against a fixture
// model: two sessions that first try hypothesis A, fail, then overturn it for
// plan B, one activity summary as background, and one delete proposal. The
// assertions are on the state the pass leaves behind, not on the model's prose.

const consolidateScope = "project:github.com/owner/repo"

// consolidateFixture is the OpenAI-compatible server that answers the one
// consolidation turn. It records what the prompt carried so the test can check
// the three evidence streams reached the model.
type consolidateFixture struct {
	server   *httptest.Server
	prompts  []string
	reply    string
	status   int
	calls    int
	messages []ChatMessage
}

func newConsolidateFixture(t *testing.T, reply string) *consolidateFixture {
	t.Helper()
	fixture := &consolidateFixture{reply: reply, status: http.StatusOK}
	fixture.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Stream   bool          `json:"stream"`
			Messages []ChatMessage `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		fixture.calls++
		fixture.messages = request.Messages
		for _, message := range request.Messages {
			if message.Role == "user" {
				fixture.prompts = append(fixture.prompts, message.Content)
			}
		}
		if fixture.status != http.StatusOK {
			w.WriteHeader(fixture.status)
			_, _ = w.Write([]byte(`{"error":{"message":"fixture failure"}}`))
			return
		}
		if !request.Stream {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []any{map[string]any{"message": map[string]any{"role": "assistant", "content": fixture.reply}}},
			})
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, chunk := range chunkText(fixture.reply) {
			fmtSSE(w, `{"choices":[{"index":0,"delta":{"content":`+strconvQuote(chunk)+`}}]}`)
		}
		fmtSSE(w, `{"choices":[{"index":0,"finish_reason":"stop"}]}`)
	}))
	t.Cleanup(fixture.server.Close)
	return fixture
}

func (f *consolidateFixture) client() *ChatClient {
	client := newChatClient(f.server.URL+"/v1", "", "fixture/ds-flash")
	client.HTTPClient = f.server.Client()
	return client
}

func strconvQuote(value string) string {
	data, err := json.Marshal(value)
	if err != nil {
		return `""`
	}
	return string(data)
}

// chunkText splits a reply so the streaming path sees the same content in
// pieces, the way a real gateway sends it.
func chunkText(text string) []string {
	const size = 37
	var out []string
	runes := []rune(text)
	for start := 0; start < len(runes); start += size {
		end := min(start+size, len(runes))
		out = append(out, string(runes[start:end]))
	}
	if len(out) == 0 {
		out = []string{""}
	}
	return out
}

// seedConsolidationState writes the state a first real pass would start from:
// one active memory with a failed hypothesis as its anchor, the explicit and
// session evidence of the two attempts, and one activity summary.
func seedConsolidationState(t *testing.T, engine *MemoryEngine, store *Store, memRoot string) {
	t.Helper()
	now := mustTime(t, "2026-11-27T12:00:00Z")
	engine.now = func() time.Time { return now }

	// The session evidence: two quiet session files, one per attempt. Both
	// sessions run in the same checkout, so they land in the same scope.
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "repo"), "git@github.com:owner/repo.git")
	sessions := t.TempDir()
	writeSessionFile(t, sessions, "pi/first/2026-11-27T09-00-00-000Z_01a2aaaaaaaa-bbbb-cccc-dddd-eeeeffff0001.jsonl",
		`{"type":"session","version":3,"id":"01a2aaaaaaaa-bbbb-cccc-dddd-eeeeffff0001","timestamp":"2026-11-27T09:00:00Z","cwd":"`+repo+`"}`,
		`{"type":"message","id":"u1","timestamp":"2026-11-27T09:00:01Z","message":{"role":"user","content":[{"type":"text","text":"缓存偶发崩溃，先按假设 A 试试惰性初始化"}]}}`,
		`{"type":"message","id":"a1","timestamp":"2026-11-27T09:00:05Z","message":{"role":"assistant","content":[{"type":"text","text":"按假设 A 改：在第一次写入时惰性建 map"},{"type":"toolCall","id":"c1","name":"bash","arguments":{"command":"go test ./..."}}]}}`,
		`{"type":"message","id":"t1","timestamp":"2026-11-27T09:00:09Z","message":{"role":"toolResult","toolCallId":"c1","toolName":"bash","isError":true,"content":[{"type":"text","text":"panic: assignment to entry in nil map"}]}}`,
	)
	writeSessionFile(t, sessions, "pi/second/2026-11-27T10-00-00-000Z_01a2aaaaaaaa-bbbb-cccc-dddd-eeeeffff0002.jsonl",
		`{"type":"session","version":3,"id":"01a2aaaaaaaa-bbbb-cccc-dddd-eeeeffff0002","timestamp":"2026-11-27T10:00:00Z","cwd":"`+repo+`"}`,
		`{"type":"message","id":"u1","timestamp":"2026-11-27T10:00:01Z","message":{"role":"user","content":[{"type":"text","text":"假设 A 还是 panic，换成方案 B：在 NewStore 里初始化 map"}]}}`,
		`{"type":"message","id":"a1","timestamp":"2026-11-27T10:00:05Z","message":{"role":"assistant","content":[{"type":"text","text":"方案 B 生效，测试全绿"}]}}`,
	)
	if _, err := engine.ScanSessions(context.Background(), SessionScanOptions{QuietPeriod: 0, Roots: fixtureRoots(sessions)}); err != nil {
		t.Fatal(err)
	}

	// The explicit evidence: the person wrote the conclusion down by hand.
	for _, text := range []string{
		"缓存偶发崩溃的根因是 map 没在构造函数里初始化",
		"重启后缓存丢失，原因是初始化顺序",
	} {
		if _, err := engine.AddMemory(context.Background(), MemoryAddInput{
			Text: text, Scope: consolidateScope, Kind: "fact"}); err != nil {
			t.Fatal(err)
		}
	}

	// The activity background: one interval summary.
	engine.ActivityReader = sliceSummaryReader{{
		Level: intervalLevel, From: mustTime(t, "2026-11-27T09:30:00Z"),
		To: mustTime(t, "2026-11-27T10:00:00Z"), Title: "调试缓存",
		Text: "在编辑器和终端之间来回切换"}}

	// The state before the pass: one active revision with the failed hypothesis
	// as its anchor, which the revise must supersede while keeping the anchor.
	seedMemory(t, store, "m_cache_old", []seedRevision{
		{id: "v1", scope: consolidateScope, title: "缓存初始化（假设 A）", status: "active",
			content: "在第一次写入时惰性建 map", from: "2026-11-27T09:10:00Z"},
	}, []MemoryAnchor{{ID: "a_old", RevisionID: "v1", Scope: consolidateScope,
		Type: "failed_hypothesis", Signature: "惰性初始化后 panic: assignment to entry in nil map",
		Files: []string{"cache.go"}, Weight: 1.4}})
}

const consolidateReply = "好的，下面是整理结果。\n```json\n" + `{
  "actions": [
    {
      "op": "revise",
      "memory_id": "m_cache_old",
      "scope": "` + consolidateScope + `",
      "kind": "pitfall",
      "title": "缓存初始化必须在构造函数里",
      "content": "在 NewStore 构造函数里初始化 map 再写入缓存。假设 A（第一次写入时惰性建 map）在并发写入时仍会 panic，已废弃。",
      "evidence_refs": ["daily/2026-11-27.md#m_x", "session:pi/01a2aaaaaaaa-bbbb-cccc-dddd-eeeeffff0001#0"],
      "anchors": [
        {
          "anchor_type": "failed_hypothesis",
          "signature": "假设 A 惰性建 map 后 panic: assignment to entry in nil map",
          "files": ["cache.go"],
          "weight": 1.4
        }
      ],
      "reason": "两次会话的证据都推翻了假设 A"
    },
    {
      "op": "add",
      "scope": "` + consolidateScope + `",
      "kind": "decision",
      "title": "缓存重建顺序",
      "content": "缓存重建走 NewStore 一次完成，避免两处初始化顺序不一致。",
      "evidence_refs": ["session:pi/01a2aaaaaaaa-bbbb-cccc-dddd-eeeeffff0002#0"],
      "anchors": [],
      "reason": "会话里第二次尝试得出的顺序结论"
    },
    {
      "op": "propose_delete",
      "memory_id": "m_cache_old",
      "scope": "` + consolidateScope + `",
      "title": "建议归档旧缓存假设",
      "content": "旧记忆已被修订取代，可以考虑归档。",
      "evidence_refs": ["session:pi/01a2aaaaaaaa-bbbb-cccc-dddd-eeeeffff0002#0"],
      "anchors": [],
      "reason": "旧结论已被 v2 取代"
    }
  ]
}
` + "```\n以上为本次整理。"

func TestConsolidateEndToEndSupersedesAnchorAndProjects(t *testing.T) {
	engine, store, memRoot := sessionEngine(t)
	seedConsolidationState(t, engine, store, memRoot)
	fixture := newConsolidateFixture(t, consolidateReply)

	var signals [][]string
	report, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now:          mustTime(t, "2026-11-27T12:00:00Z"),
		Chat:         fixture.client(),
		ScanSessions: true,
		// An empty root set: the pass must not walk this machine's real
		// sessions, and the evidence it folds is the fixture's.
		SessionRoots:   fixtureRoots(filepath.Join(t.TempDir(), "nowhere")),
		OnConsolidated: func(_ context.Context, scopes []string) { signals = append(signals, scopes) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if fixture.calls == 0 {
		t.Fatal("the model was never called")
	}
	if report.Added != 1 || report.Revised != 1 || len(report.Proposals) != 1 {
		t.Fatalf("report: %+v", report)
	}
	// The prompt carried all three streams, with activity explicitly marked as
	// background.
	prompt := fixture.prompts[0]
	for _, want := range []string{"显式记忆", "会话轨迹", "[activity]", "现有活跃修订", "m_cache_old"} {
		if !strings.Contains(prompt, want) {
			t.Fatalf("prompt missing %q:\n%s", want, truncateBytes(prompt, 2000))
		}
	}
	// The tools the model got are the two read-only lookups and nothing else.
	names := toolNames(fixture.messages)
	if len(names) != 0 {
		// Two tools are offered on the request, not in the messages; read them
		// from the engine instead.
		t.Fatalf("unexpected tool messages: %+v", names)
	}
	offered := engine.consolidateTools()
	if len(offered) != 2 || offered[0].Name != "grep_daily" || offered[1].Name != "read_daily" {
		t.Fatalf("consolidator tools: %+v", offered)
	}

	// v1 is superseded with invalid_at; v2 is active with parent_id = v1.
	var v1Status, v1Invalid, v2Status, v2Parent, v2ID string
	if err := store.db.QueryRow(`SELECT status, COALESCE(invalid_at, '') FROM revisions WHERE id = 'v1'`).
		Scan(&v1Status, &v1Invalid); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`SELECT status, COALESCE(parent_id, ''), id FROM revisions
		WHERE memory_id = 'm_cache_old' AND status = 'active'`).Scan(&v2Status, &v2Parent, &v2ID); err != nil {
		t.Fatal(err)
	}
	if v1Status != "superseded" || v1Invalid == "" || v2Status != "active" || v2Parent != "v1" || v2ID == "v1" {
		t.Fatalf("revision chain: v1=%s/%s v2=%s parent=%s id=%s", v1Status, v1Invalid, v2Status, v2Parent, v2ID)
	}

	// The anchors keep the failed hypothesis of v1, attached to the superseded
	// revision, and the new anchor the model asked for.
	var anchorCount int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM anchors WHERE memory_id = 'm_cache_old'`).Scan(&anchorCount); err != nil {
		t.Fatal(err)
	}
	if anchorCount < 2 {
		t.Fatalf("anchors did not keep the old failure: %d", anchorCount)
	}
	var oldAnchorRevision string
	if err := store.db.QueryRow(`SELECT revision_id FROM anchors WHERE id = 'a_old'`).Scan(&oldAnchorRevision); err != nil {
		t.Fatal(err)
	}
	if oldAnchorRevision != "v1" {
		t.Fatalf("old anchor moved: %s", oldAnchorRevision)
	}
	var ftsCount int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM anchors_fts WHERE memory_id = 'm_cache_old'`).Scan(&ftsCount); err != nil {
		t.Fatal(err)
	}
	if ftsCount < anchorCount {
		t.Fatalf("anchors_fts not updated in the same transaction: %d < %d", ftsCount, anchorCount)
	}

	// Recall with the old failure symptom answers with the new active revision.
	recall, err := engine.Recall(context.Background(), MemoryRecallInput{
		Scope: consolidateScope, Query: "假设 A 惰性建 map 后 panic nil map", Mode: "anchor"})
	if err != nil {
		t.Fatal(err)
	}
	if len(recall.Hits) == 0 {
		t.Fatalf("recall found nothing: %+v", recall)
	}
	hit := recall.Hits[0]
	if hit.MemoryID != "m_cache_old" || hit.HeadRevisionID != v2ID || hit.HeadStatus != "active" {
		t.Fatalf("recall did not resolve to v2: %+v", hit)
	}
	if !strings.Contains(hit.HeadContent, "NewStore") {
		t.Fatalf("recall head is not the corrected content: %q", hit.HeadContent)
	}
	if hit.MatchedRevisionID != "v1" {
		t.Fatalf("recall did not match the v1 failure: %+v", hit.MatchedAnchor)
	}

	// The Markdown projection exists and carries the evolution note.
	projectRel := filepath.Join(memoryProjectDir, memorySlug(consolidateScope)+".md")
	projection, err := os.ReadFile(filepath.Join(memRoot, projectRel))
	if err != nil {
		t.Fatalf("projection: %v", err)
	}
	if !strings.Contains(string(projection), "缓存初始化必须在构造函数里") ||
		!strings.Contains(string(projection), "修订自 v1") {
		t.Fatalf("projection content:\n%s", projection)
	}
	index, err := os.ReadFile(filepath.Join(memRoot, memoryIndexFile))
	if err != nil {
		t.Fatalf("index: %v", err)
	}
	if !strings.Contains(string(index), consolidateScope) {
		t.Fatalf("index:\n%s", index)
	}
	profile, err := os.ReadFile(filepath.Join(memRoot, memoryProfileFile))
	if err != nil {
		t.Fatalf("profile: %v", err)
	}
	if strings.Contains(string(profile), "缓存初始化必须在构造函数里") {
		t.Fatalf("a project memory leaked into the global profile:\n%s", profile)
	}

	// The delete proposal exists, the memory was not deleted, and applying or
	// rejecting it works.
	proposals, err := engine.ListProposals(proposalStatusPending)
	if err != nil || len(proposals) != 1 {
		t.Fatalf("proposals: %+v %v", proposals, err)
	}
	proposal := proposals[0]
	if proposal.Op != "propose_delete" || proposal.MemoryID != "m_cache_old" || proposal.Status != proposalStatusPending {
		t.Fatalf("proposal: %+v", proposal)
	}
	proposalPath := filepath.Join(memRoot, proposal.Path)
	raw, err := os.ReadFile(proposalPath)
	if err != nil {
		t.Fatalf("proposal file: %v", err)
	}
	for _, want := range []string{"id: " + proposal.ID, "op: propose_delete", "status: pending",
		"memory_id: m_cache_old", "scope: " + consolidateScope, "created_at:", "reason:"} {
		if !strings.Contains(string(raw), want) {
			t.Fatalf("proposal frontmatter missing %q:\n%s", want, raw)
		}
	}
	if v2Status != "active" || countActiveRevisions(t, store, "m_cache_old") != 1 {
		t.Fatal("a proposal silently deleted the memory")
	}

	rejected, err := engine.RejectProposal(proposal.ID)
	if err != nil || rejected.Status != proposalStatusRejected {
		t.Fatalf("reject: %+v %v", rejected, err)
	}
	if countActiveRevisions(t, store, "m_cache_old") != 1 {
		t.Fatal("reject changed the memory")
	}
	if _, err := engine.ApplyProposal(proposal.ID); err == nil {
		t.Fatal("a rejected proposal was applied")
	}

	// A second delete proposal can be applied: it supersedes the active revision
	// and leaves the revision chain readable.
	second, err := engine.writeProposal(context.Background(), memoryAction{
		Op: "propose_delete", MemoryID: "m_cache_old", Title: "归档旧缓存结论",
		Reason: "已被修订链完整记录", Content: "归档", Scope: consolidateScope,
	}, consolidateScope, consolidateScope, mustTime(t, "2026-11-27T12:30:00Z"))
	if err != nil {
		t.Fatal(err)
	}
	applied, err := engine.ApplyProposal(second.ID)
	if err != nil || applied.Status != proposalStatusApplied {
		t.Fatalf("apply: %+v %v", applied, err)
	}
	if countActiveRevisions(t, store, "m_cache_old") != 0 {
		t.Fatal("apply did not supersede the active revision")
	}
	var revisionCount int
	store.db.QueryRow(`SELECT COUNT(*) FROM revisions WHERE memory_id = 'm_cache_old'`).Scan(&revisionCount)
	if revisionCount < 2 {
		t.Fatalf("apply destroyed the chain: %d", revisionCount)
	}

	// The watermarks advanced, so a second pass reads nothing new.
	if len(signals) != 1 || len(signals[0]) != 1 || signals[0][0] != consolidateScope {
		t.Fatalf("OnConsolidated signal: %+v", signals)
	}
	second_report, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now: mustTime(t, "2026-11-27T13:00:00Z"), Chat: fixture.client()})
	if err != nil {
		t.Fatal(err)
	}
	if second_report.ModelCalls != 0 {
		t.Fatalf("a pass with no new evidence called the model: %+v", second_report)
	}
}

func countActiveRevisions(t *testing.T, store *Store, memoryID string) int {
	t.Helper()
	var count int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM revisions WHERE memory_id = ? AND status = 'active'`,
		memoryID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func toolNames(messages []ChatMessage) []string {
	var names []string
	for _, message := range messages {
		for _, call := range message.ToolCalls {
			names = append(names, call.Function.Name)
		}
	}
	return names
}

// TestConsolidateDryRunAndModelFailure checks the two boundaries that must not
// write: a dry run and a failed model call. Neither may advance the
// watermarks, or the evidence would be lost.
func TestConsolidateDryRunAndModelFailure(t *testing.T) {
	engine, store, memRoot := sessionEngine(t)
	seedConsolidationState(t, engine, store, memRoot)
	fixture := newConsolidateFixture(t, consolidateReply)

	dry, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now: mustTime(t, "2026-11-27T12:00:00Z"), Chat: fixture.client(), DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	if dry.DryRun != true || len(dry.Scopes) != 1 || fixture.calls != 0 {
		t.Fatalf("dry run called the model or skipped a scope: %+v calls=%d", dry, fixture.calls)
	}
	if row, ok, _ := loadWatermark(store, consolidateJob, consolidateExplicit); ok && row.CursorTS != "" {
		t.Fatalf("dry run advanced the watermark: %+v", row)
	}
	if countActiveRevisions(t, store, "m_cache_old") != 1 {
		t.Fatal("dry run changed the revision chain")
	}

	broken := newConsolidateFixture(t, "")
	broken.status = http.StatusInternalServerError
	if _, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now: mustTime(t, "2026-11-27T12:00:00Z"), Chat: broken.client()}); err == nil {
		t.Fatal("a failed model call was reported as success")
	}
	if row, ok, _ := loadWatermark(store, consolidateJob, consolidateExplicit); ok && row.CursorTS != "" {
		t.Fatalf("failed pass advanced the watermark: %+v", row)
	}
	// The evidence survives: a later good pass still sees it.
	report, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now: mustTime(t, "2026-11-27T12:10:00Z"), Chat: fixture.client()})
	if err != nil {
		t.Fatal(err)
	}
	if report.Revised != 1 || report.Added != 1 {
		t.Fatalf("retry lost the evidence: %+v", report)
	}
}

// TestConsolidateRejectsBadOutput keeps a malformed or unsafe reply from
// writing anything: no JSON, a sensitive value, and an action list that mixes
// one good action with one bad one.
func TestConsolidateRejectsBadOutput(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	seedConsolidationState(t, engine, store, "")
	for _, reply := range []string{
		"我建议你检查一下代码，没有别的了。",
		`{"actions":[{"op":"explode","memory_id":"m_cache_old"}]}`,
		`{"actions":[{"op":"add","kind":"fact","title":"密钥","content":"api key sk-abcdefghijklmnopqrstuvwxyz"}]}`,
	} {
		fixture := newConsolidateFixture(t, reply)
		report, err := engine.Consolidate(context.Background(), ConsolidateOptions{
			Now: mustTime(t, "2026-11-27T12:00:00Z"), Chat: fixture.client()})
		if err == nil && (report.Added != 0 || report.Revised != 0 || len(report.Proposals) != 0) {
			t.Fatalf("bad reply wrote something: %q -> %+v", reply, report)
		}
		if err == nil {
			continue
		}
		if !strings.Contains(err.Error(), "JSON") {
			t.Fatalf("unexpected error for %q: %v", reply, err)
		}
	}
	if countActiveRevisions(t, store, "m_cache_old") != 1 {
		t.Fatal("a rejected reply changed the chain")
	}

	// A mixed batch keeps the valid action and drops the invalid one. New
	// evidence is written first, because the earlier replies advanced the
	// watermarks even though they changed nothing.
	freshEngine, freshStore, freshRoot := sessionEngine(t)
	seedConsolidationState(t, freshEngine, freshStore, freshRoot)
	engine = freshEngine
	store = freshStore
	mixed := `{"actions":[
		{"op":"add","scope":"` + consolidateScope + `","kind":"fact","title":"保留的结论","content":"这个动作是合法的。"},
		{"op":"revise"}
	]}`
	fixture := newConsolidateFixture(t, mixed)
	report, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now: mustTime(t, "2026-11-27T12:00:00Z"), Chat: fixture.client()})
	if err != nil {
		t.Fatal(err)
	}
	if report.Added != 1 {
		t.Fatalf("valid action in a mixed batch dropped: %+v", report)
	}
	var title string
	if err := store.db.QueryRow(`SELECT title FROM revisions WHERE status = 'active' AND title = '保留的结论'`).Scan(&title); err != nil {
		t.Fatalf("valid action not written: %v", err)
	}
}

// TestConsolidateProposalCRUD covers the confirmation surface the CLI and the
// settings page share.
func TestConsolidateProposalCRUD(t *testing.T) {
	engine, _, memRoot := sessionEngine(t)
	if list, err := engine.ListProposals(""); err != nil || len(list) != 0 {
		t.Fatalf("empty list: %+v %v", list, err)
	}
	proposal, err := engine.writeProposal(context.Background(), memoryAction{
		Op: "propose_skill", Scope: memoryGlobalScope, Title: "提交前跑 vet",
		Content: "每次提交前运行 go vet ./... 再提交。", Reason: "多次漏跑", Kind: "rule",
	}, memoryGlobalScope, consolidateScope, mustTime(t, "2026-11-27T12:00:00Z"))
	if err != nil {
		t.Fatal(err)
	}
	read, err := engine.ReadProposal(proposal.ID)
	if err != nil || read.Op != "propose_skill" || read.Content == "" {
		t.Fatalf("read: %+v %v", read, err)
	}
	if _, err := engine.ReadProposal("p_missing"); !errors.Is(err, errProposalMissing) {
		t.Fatalf("missing proposal: %v", err)
	}
	if _, err := os.Stat(filepath.Join(memRoot, proposal.Path)); err != nil {
		t.Fatalf("proposal file: %v", err)
	}
	// Applying a skill proposal writes an active revision; it never edits the
	// configuration on its own.
	applied, err := engine.ApplyProposal(proposal.ID)
	if err != nil || applied.Status != proposalStatusApplied {
		t.Fatalf("apply: %+v %v", applied, err)
	}
	var content string
	if err := engine.store.db.QueryRow(`SELECT content FROM revisions WHERE status = 'active' AND kind = 'rule'`).Scan(&content); err != nil {
		t.Fatalf("applied rule: %v", err)
	}
	if !strings.Contains(content, "go vet") {
		t.Fatalf("applied rule content: %q", content)
	}
	// The proposal file survives, marked applied: the decision stays readable.
	status, err := engine.ListProposals(proposalStatusApplied)
	if err != nil || len(status) != 1 || status[0].ID != proposal.ID {
		t.Fatalf("applied list: %+v %v", status, err)
	}
	if _, err := engine.proposals(context.Background(), ProposalsInput{Action: "nope"}); err == nil {
		t.Fatal("unknown proposal action accepted")
	}
}

// TestConsolidateEmptyScopeSkipsModel is the cheapness guarantee: a scope with
// no new evidence costs no model call at all.
func TestConsolidateEmptyScopeSkipsModel(t *testing.T) {
	engine, store, memRoot := sessionEngine(t)
	engine.now = func() time.Time { return mustTime(t, "2026-11-27T12:00:00Z") }
	seedMemory(t, store, "m_quiet", []seedRevision{
		{id: "q1", scope: consolidateScope, title: "旧结论", status: "active",
			content: "没有新证据时不该再调模型", from: "2026-11-01T00:00:00Z"},
	}, nil)
	// A watermark ahead of everything means the scope is unchanged.
	if err := saveWatermark(store, watermark{JobID: consolidateJob, Key: consolidateExplicit,
		CursorTS: "2026-11-27T00:00:00Z", Status: sessionStatusOK}); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = memRoot }()
	fixture := newConsolidateFixture(t, `{"actions":[]}`)
	report, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now: mustTime(t, "2026-11-27T12:00:00Z"), Chat: fixture.client()})
	if err != nil {
		t.Fatal(err)
	}
	if report.ModelCalls != 0 || fixture.calls != 0 || len(report.Scopes) != 0 {
		t.Fatalf("empty pass called the model: %+v", report)
	}
}

// TestConsolidateCLIAndPreferences covers the command surface and the
// background switch: the loop is off unless a preference turns it on.
func TestConsolidateCLIAndPreferences(t *testing.T) {
	engine, store, memRoot := sessionEngine(t)
	seedConsolidationState(t, engine, store, memRoot)
	fixture := newConsolidateFixture(t, `{"actions":[]}`)
	_ = fixture

	// The CLI dispatch path goes through memoryDispatch, so the JSON shape the
	// CLI sends is the one the engine receives.
	body, err := json.Marshal(ConsolidateInput{DryRun: true, Scopes: []string{consolidateScope}})
	if err != nil {
		t.Fatal(err)
	}
	value, err := engine.memoryDispatch(context.Background(), "/memory/consolidate", body)
	if err != nil {
		t.Fatal(err)
	}
	report, ok := value.(ConsolidateReport)
	if !ok || !report.DryRun || len(report.Scopes) != 1 {
		t.Fatalf("dispatch: %#v", value)
	}
	proposalValue, err := engine.memoryDispatch(context.Background(), "/memory/proposals",
		[]byte(`{"action":"list","status":"all"}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := proposalValue.([]Proposal); !ok {
		t.Fatalf("proposals dispatch: %#v", proposalValue)
	}

	// The command layer parses its flags and reaches the same code.
	var stdout, stderr strings.Builder
	if err := runMemoryCommand(context.Background(), []string{"consolidate", "--dry-run", "--scope", consolidateScope}, &stdout, &stderr); err != nil {
		t.Fatalf("consolidate CLI: %v (%s)", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), `"dryRun": true`) {
		t.Fatalf("consolidate CLI reply: %s", stdout.String())
	}
	// --quiet-minutes 0 must mean "read now", not "use the default".
	stdout.Reset()
	if err := runMemoryCommand(context.Background(), []string{"consolidate", "--dry-run", "--quiet-minutes", "0"}, &stdout, &stderr); err != nil {
		t.Fatalf("consolidate CLI with quiet 0: %v (%s)", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), `"dryRun": true`) {
		t.Fatalf("quiet 0 reply: %s", stdout.String())
	}
	stdout.Reset()
	if err := runMemoryCommand(context.Background(), []string{"proposals", "list"}, &stdout, &stderr); err != nil {
		t.Fatalf("proposals CLI: %v (%s)", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), "[]") {
		t.Fatalf("proposals CLI reply: %s", stdout.String())
	}
	if err := runMemoryCommand(context.Background(), []string{"proposals", "apply"}, &stdout, &stderr); err == nil {
		t.Fatal("apply without an id accepted")
	}
	// Asking for help must not start a pass that could call a model.
	stdout.Reset()
	stderr.Reset()
	if err := runMemoryCommand(context.Background(), []string{"consolidate", "-h"}, &stdout, &stderr); err != nil {
		t.Fatalf("consolidate help: %v", err)
	}
	if strings.Contains(stdout.String(), "modelCalls") {
		t.Fatalf("help ran a pass: %s", stdout.String())
	}
	if !strings.Contains(stderr.String(), "consolidate") {
		t.Fatalf("help text: %s", stderr.String())
	}

	// The background loop is off at 0 and has a floor otherwise.
	if consolidateInterval(0) != 0 {
		t.Fatal("consolidation on by default")
	}
	if consolidateInterval(1) != time.Hour {
		t.Fatalf("one hour: %v", consolidateInterval(1))
	}

	// A scheduled pass runs the same engine method.
	engine.UpdateConfig(Config{ConsolidateHours: 1})
	_, _ = engine.runScheduledConsolidate(context.Background(), ConsolidateInput{DryRun: true, Scopes: []string{consolidateScope}})
	// With the schedule off, a scheduled pass does nothing.
	engine.UpdateConfig(Config{ConsolidateHours: 0})
	before := fixture.calls
	_, _ = engine.runScheduledConsolidate(context.Background(), ConsolidateInput{})
	if fixture.calls != before {
		t.Fatal("a disabled scheduled pass called the model")
	}
}

// TestConsolidateScopedRunHoldsWatermark keeps a single-scope run from
// consuming another scope's evidence: the watermarks are shared, so a scoped
// pass reports that it left them alone.
func TestConsolidateScopedRunHoldsWatermark(t *testing.T) {
	engine, store, memRoot := sessionEngine(t)
	seedConsolidationState(t, engine, store, memRoot)
	fixture := newConsolidateFixture(t, `{"actions":[]}`)
	report, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now: mustTime(t, "2026-11-27T12:00:00Z"), Chat: fixture.client(), Scopes: []string{consolidateScope}})
	if err != nil {
		t.Fatal(err)
	}
	if !report.WatermarkHeld || len(report.Scopes) != 1 {
		t.Fatalf("scoped run: %+v", report)
	}
	if row, ok, _ := loadWatermark(store, consolidateJob, consolidateExplicit); ok && row.CursorTS != "" {
		t.Fatalf("scoped run advanced the shared watermark: %+v", row)
	}
	// A full run still advances it.
	full, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now: mustTime(t, "2026-11-27T12:10:00Z"), Chat: fixture.client()})
	if err != nil {
		t.Fatal(err)
	}
	if full.WatermarkHeld || len(full.Scopes) != 1 {
		t.Fatalf("full run: %+v", full)
	}
	row, _, _ := loadWatermark(store, consolidateJob, consolidateExplicit)
	if row.CursorTS == "" {
		t.Fatal("a full run did not advance the watermark")
	}
}

// TestConsolidateModelUsesReadToolFollowThrough checks the one round trip the
// model is allowed: it asks grep_daily, sees the daily archive, then answers.
// The answer is still applied by Go, not by the tool.
func TestConsolidateModelUsesReadToolFollowThrough(t *testing.T) {
	engine, store, memRoot := sessionEngine(t)
	seedConsolidationState(t, engine, store, memRoot)
	steps := 0
	var sawToolAnswer string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Stream   bool          `json:"stream"`
			Messages []ChatMessage `json:"messages"`
			Tools    []struct {
				Function struct{ Name string } `json:"function"`
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if !request.Stream {
			_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{
				"message": map[string]any{"role": "assistant", "content": `{"actions":[]}`}}}})
			return
		}
		steps++
		if steps > 1 {
			sawToolAnswer = request.Messages[len(request.Messages)-1].Content
		}
		w.Header().Set("Content-Type", "text/event-stream")
		switch steps {
		case 1:
			// Ask only for a read-only lookup.
			var offered []string
			for _, tool := range request.Tools {
				offered = append(offered, tool.Function.Name)
			}
			if len(offered) != 2 || offered[0] != "grep_daily" || offered[1] != "read_daily" {
				t.Errorf("offered tools: %v", offered)
			}
			fmtSSE(w, `{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"grep_daily","arguments":"{\"query\":\"缓存\"}"}}]}}]}`)
			fmtSSE(w, `{"choices":[{"index":0,"finish_reason":"tool_calls"}]}`)
		default:
			fmtSSE(w, `{"choices":[{"index":0,"delta":{"content":`+strconvQuote(`{"actions":[{"op":"add","scope":"`+consolidateScope+`","kind":"pitfall","title":"缓存初始化顺序","content":"在 NewStore 里初始化 map。"}]}`)+`}}]}`)
			fmtSSE(w, `{"choices":[{"index":0,"finish_reason":"stop"}]}`)
		}
	}))
	defer server.Close()
	client := newChatClient(server.URL+"/v1", "", "fixture/ds-flash")
	client.HTTPClient = server.Client()
	report, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now: mustTime(t, "2026-11-27T12:00:00Z"), Chat: client})
	if err != nil {
		t.Fatal(err)
	}
	if steps < 2 {
		t.Fatalf("the tool call was not followed through: %d steps", steps)
	}
	if !strings.Contains(sawToolAnswer, "缓存") {
		t.Fatalf("tool answer text: %q", sawToolAnswer)
	}
	if report.Added != 1 {
		t.Fatalf("the answer after the tool call was not applied: %+v", report)
	}
}

// ---- background hosts -------------------------------------------------------
// The background hosts share one engine method, so these tests check the
// wiring around it: the switch that turns the loop on, the timeout and the
// pause, without ever reaching a real model.

// TestConsolidatorLoopOffUnlessEnabled covers the preference gate. The loop
// ticks every five minutes, which a test cannot wait for, so the scheduling
// decision itself is exercised: the interval helper and the guard the run path
// uses before it calls a model.
func TestConsolidatorLoopOffUnlessEnabled(t *testing.T) {
	if consolidateInterval(0) != 0 {
		t.Fatal("the loop is on with no preference")
	}
	for hours, want := range map[int]time.Duration{
		1:  1 * time.Hour,
		3:  3 * time.Hour,
		6:  6 * time.Hour,
		12: 12 * time.Hour,
		0:  0,
	} {
		if got := consolidateInterval(hours); got != want {
			t.Fatalf("%d hours: got %v want %v", hours, got, want)
		}
	}
	if consolidateInterval(1) < consolidateMinPeriod {
		t.Fatal("the period is below the floor")
	}
	dataDir := t.TempDir()
	if err := SaveConfig(dataDir, Config{ConsolidateHours: 6}); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadConfig(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.ConsolidateHours != 6 {
		t.Fatalf("period not persisted: %+v", loaded)
	}
}

// TestConsolidateOnceRespectsSchedule covers the two rules for scheduled
// consolidation: ConsolidateHours == 0 turns the loop off, while an enabled
// schedule runs cleanly and leaves watermarks untouched on failure.
func TestConsolidateOnceRespectsSchedule(t *testing.T) {
	engine, store, memRoot := sessionEngine(t)
	seedConsolidationState(t, engine, store, memRoot)
	engine.UpdateConfig(Config{APIBaseURL: "http://127.0.0.1:1/v1", AgentModel: "fixture/unreachable", ConsolidateHours: 0})

	// ConsolidateHours == 0 keeps the scheduled loop off.
	ran, err := engine.runScheduledConsolidate(context.Background(), ConsolidateInput{})
	if ran || err != nil {
		t.Fatalf("disabled engine should not run: ran=%v err=%v", ran, err)
	}
	if countActiveRevisions(t, store, "m_cache_old") != 1 {
		t.Fatal("a disabled engine changed the memory")
	}

	// Enabled schedule runs using the configured model.
	var pauseCalls int
	pauseServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Stream   bool          `json:"stream"`
			Messages []ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		pauseCalls++
		reply := `{"actions":[]}`
		if len(req.Messages) > 0 {
			switch {
			case strings.Contains(req.Messages[0].Content, "Stage 1"):
				reply = `{"skip":true}`
			case strings.Contains(req.Messages[0].Content, "Stage 2A"):
				reply = `{"update_summary":true,"summary_notes":"初始化总览","topic_updates":[]}`
			case strings.Contains(req.Messages[0].Content, "Stage 2C"):
				writeBoardToolCallsSSE(w,
					testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Profile", "body": "- ok"}},
					testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Preferences", "body": "- ok"}},
					testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "General Tips", "body": "- ok"}},
					testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "Topic Map", "body": ""}},
					testToolCallSpec{Name: "finish"},
				)
				return
			}
		}
		if !req.Stream {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": reply}}},
			})
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmtSSE(w, `{"choices":[{"index":0,"delta":{"content":`+strconvQuote(reply)+`}}]}`)
		fmtSSE(w, `{"choices":[{"index":0,"finish_reason":"stop"}]}`)
	}))
	defer pauseServer.Close()
	engine.UpdateConfig(Config{
		ConsolidateHours: 6,
		APIBaseURL:       pauseServer.URL + "/v1",
		AgentModel:       "fixture/model",
	})
	ran, err = engine.runScheduledConsolidate(context.Background(), ConsolidateInput{})
	if !ran || err != nil {
		t.Fatalf("scheduled consolidate should run when enabled: ran=%v err=%v", ran, err)
	}
	if pauseCalls == 0 {
		t.Fatal("scheduled consolidate made no model call")
	}

	// Unreachable model reports the failure without corrupting memory or
	// advancing watermarks.
	engine2, store2, memRoot2 := sessionEngine(t)
	seedConsolidationState(t, engine2, store2, memRoot2)
	engine2.UpdateConfig(Config{ConsolidateHours: 6, APIBaseURL: "http://127.0.0.1:1/v1"})
	_, _ = engine2.runScheduledConsolidate(context.Background(), ConsolidateInput{})
	if countActiveRevisions(t, store2, "m_cache_old") != 1 {
		t.Fatal("a failed pass changed the memory")
	}
	if row, ok, _ := loadWatermark(store2, consolidateJob, consolidateExplicit); ok && row.CursorTS != "" {
		t.Fatalf("a failed pass advanced the watermark: %+v", row)
	}
}

// TestConsolidateEngineHasNoPauseGate records that an explicit Consolidate call
// runs even when ConsolidateHours == 0.
func TestConsolidateEngineHasNoPauseGate(t *testing.T) {
	engine, store, memRoot := sessionEngine(t)
	seedConsolidationState(t, engine, store, memRoot)
	fixture := newConsolidateFixture(t, `{"actions":[]}`)
	engine.UpdateConfig(Config{ConsolidateHours: 0})
	if _, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now: mustTime(t, "2026-11-27T12:00:00Z"), Chat: fixture.client()}); err != nil {
		t.Fatal(err)
	}
	if fixture.calls == 0 {
		t.Fatal("an explicit pass was blocked by ConsolidateHours=0")
	}
}

// TestProjectMemoryWritesOnlyInsideRoot checks the projection writer against
// the SafeFS allowlist: every generated file stays under the memory root.
func TestProjectMemoryWritesOnlyInsideRoot(t *testing.T) {
	engine, store, memRoot := sessionEngine(t)
	seedMemory(t, store, "m_proj", []seedRevision{
		{id: "p1", scope: consolidateScope, title: "项目结论", status: "active", content: "内容", from: "2026-11-27T00:00:00Z"},
		{id: "p2", scope: memoryGlobalScope, title: "通用偏好", status: "active", content: "偏好", from: "2026-11-27T00:00:00Z"},
	}, nil)
	written, err := engine.projectMemory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(written) != 3 {
		t.Fatalf("projection set: %v", written)
	}
	for _, rel := range written {
		path := filepath.Join(memRoot, rel)
		if !strings.HasPrefix(path, memRoot+string(filepath.Separator)) {
			t.Fatalf("projection escaped the root: %s", path)
		}
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("%s: %v", rel, err)
		}
	}
	// The profile carries only the global scope.
	profile, err := os.ReadFile(filepath.Join(memRoot, memoryProfileFile))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(profile), "通用偏好") || strings.Contains(string(profile), "项目结论") {
		t.Fatalf("profile scope: %s", profile)
	}
	// Running it twice is idempotent.
	if _, err := engine.projectMemory(context.Background()); err != nil {
		t.Fatal(err)
	}
	again, err := os.ReadFile(filepath.Join(memRoot, memoryProfileFile))
	if err != nil {
		t.Fatal(err)
	}
	if string(again) != string(profile) {
		t.Fatal("the projection is not idempotent")
	}
}

// TestConsolidateActivityAloneNeverCallsModel keeps the lowest-weight stream
// from spending a model call by itself: a desktop summary is background for
// real evidence, and on its own it is skipped.
func TestConsolidateActivityAloneNeverCallsModel(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	engine.now = func() time.Time { return mustTime(t, "2026-11-27T12:00:00Z") }
	engine.ActivityReader = sliceSummaryReader{{
		Level: intervalLevel, From: mustTime(t, "2026-11-27T11:30:00Z"),
		To: mustTime(t, "2026-11-27T12:00:00Z"), Title: "浏览", Text: "只是在看文档"}}
	fixture := newConsolidateFixture(t, `{"actions":[{"op":"add","kind":"preference","scope":"global","content":"用户偏好用深色主题"}]}`)
	report, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now: mustTime(t, "2026-11-27T12:00:00Z"), Chat: fixture.client()})
	if err != nil {
		t.Fatal(err)
	}
	if report.ModelCalls != 0 || fixture.calls != 0 {
		t.Fatalf("activity alone called the model: %+v", report)
	}
	if report.Evidence.Activity != 1 {
		t.Fatalf("activity not collected: %+v", report.Evidence)
	}
	var revisions int
	store.db.QueryRow(`SELECT COUNT(*) FROM revisions`).Scan(&revisions)
	if revisions != 0 {
		t.Fatal("activity alone wrote a memory")
	}
}
