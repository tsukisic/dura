package memory

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
)

func buildLargeRecallCorpus(tb testing.TB, numTopics, numSummaries, numDaily int) (*MemoryEngine, string) {
	tb.Helper()
	root := tb.TempDir()
	memDir := filepath.Join(root, "memory")
	eng, err := Open(Config{DataDir: root, MemoryDir: memDir})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = eng.Close() })

	summaryBody := "# Memory Summary\n\n" + strings.Repeat("- 核心架构结论：Dura 负责持久化执行与跨会话记忆，CapGate 负责网关流式计费与配额路由。\n", 40)
	if err := os.WriteFile(filepath.Join(memDir, "core", "memory_summary.md"), []byte(summaryBody), 0o600); err != nil {
		tb.Fatal(err)
	}

	for i := 0; i < numTopics; i++ {
		slug := fmt.Sprintf("topic-%02d", i)
		scope := fmt.Sprintf("project:github.com/tsukisic/repo-%02d", i)
		if i == 0 {
			scope = "project:github.com/tsukisic/dura"
		}
		var sb strings.Builder
		fmt.Fprintf(&sb, "---\ntopic: %s\ntitle: Topic %02d Architecture & Decisions\nscopes:\n  - %s\nrelated:\n  - topic-%02d\nupdated_at: \"2026-12-%02dT10:00:00Z\"\n---\n\n# Topic %02d\n\n",
			slug, i, scope, (i+1)%numTopics, (i%20)+1, i)
		for j := 0; j < 45; j++ {
			fmt.Fprintf(&sb, "- 记录 %d：关于分布式状态机、WAL 持久化、流式转发与内存优化的工程决定 [daily/2026-12-01.md#m_%04d%02d]。\n", j, i, j)
		}
		if i == 3 {
			sb.WriteString("- 特殊锚点：CapGate 流式首包 P99 延迟优化与预留额结算一致性验证完成。\n")
		}
		if err := os.WriteFile(filepath.Join(memDir, "core", "topics", slug+".md"), []byte(sb.String()), 0o600); err != nil {
			tb.Fatal(err)
		}
	}

	agents := []string{"codex", "antigravity", "dura", "pi"}
	for i := 0; i < numSummaries; i++ {
		day := (i % 27) + 1
		month := 11 + (i / 250)
		if month > 12 {
			month = 12
		}
		ag := agents[i%len(agents)]
		sid := fmt.Sprintf("sess-%04d", i)
		fname := fmt.Sprintf("2026-%02d-%02d-%s-%s.md", month, day, ag, sid)
		var sb strings.Builder
		fmt.Fprintf(&sb, "---\ntopic: Session %04d debug and refactor\nagent: %s\nsession_id: %s\nupdated_at: \"2026-%02d-%02dT12:00:00Z\"\nmemory_ids: m_%04d01, m_%04d02\n---\n\n# Session %04d\n\n",
			i, ag, sid, month, day, i, i, i)
		for j := 0; j < 28; j++ {
			fmt.Fprintf(&sb, "- 步骤 %d：排查 internal/proxy/proxy.go 与 memory/memory_recall.go 的吞吐、锁竞争及 SQLite WAL 写入行为，验证回归测试。\n", j)
		}
		if i == numSummaries-17 {
			sb.WriteString("- 关键发现：流式首包延迟暴涨源于同步日志刷盘与多余内存拷贝，改为零拷贝缓冲池后下降 12 倍。\n")
		}
		if err := os.WriteFile(filepath.Join(memDir, "summaries", fname), []byte(sb.String()), 0o600); err != nil {
			tb.Fatal(err)
		}
	}

	for i := 0; i < numDaily; i++ {
		day := (i % 27) + 1
		month := 11 + (i / 28)
		if month > 12 {
			month = 12
		}
		fname := fmt.Sprintf("2026-%02d-%02d.md", month, day)
		var sb strings.Builder
		fmt.Fprintf(&sb, "# %s\n\n", strings.TrimSuffix(fname, ".md"))
		for j := 0; j < 40; j++ {
			fmt.Fprintf(&sb, "<!-- memory:m_%02d%02d%02d -->\n- id: m_%02d%02d%02d\n- origin: %s\n- session: sess-%04d\n- body: 排查数据库查询计划与缓存失效策略，确认并发安全。\n\n",
				month, day, j, month, day, j, agents[j%len(agents)], i*10+j)
		}
		if err := os.WriteFile(filepath.Join(memDir, "daily", fname), []byte(sb.String()), 0o600); err != nil {
			tb.Fatal(err)
		}
	}
	return eng, memDir
}

func BenchmarkRecallWarm500Summaries(b *testing.B) {
	eng, _ := buildLargeRecallCorpus(b, 12, 500, 30)
	ctx := context.Background()
	in := MemoryRecallInput{
		Scope: "project:github.com/tsukisic/dura",
		Query: "流式首包 延迟 内存拷贝 零拷贝",
		Files: []string{"internal/proxy/proxy.go"},
		Limit: 5,
	}
	res, err := eng.Recall(ctx, in)
	if err != nil || len(res.Hits) == 0 {
		b.Fatalf("warmup failed: hits=%d err=%v", len(res.Hits), err)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		res, err := eng.Recall(ctx, in)
		if err != nil || len(res.Hits) == 0 {
			b.Fatalf("recall failed: hits=%d err=%v", len(res.Hits), err)
		}
	}
}

func BenchmarkRecallDateAndAgentFilter(b *testing.B) {
	eng, _ := buildLargeRecallCorpus(b, 12, 500, 30)
	ctx := context.Background()
	in := MemoryRecallInput{
		Scope: "project:github.com/tsukisic/dura",
		Query: "排查 锁竞争 WAL",
		Layer: "summaries",
		Agent: "dura",
		After: "2026-12-20",
		Limit: 5,
	}
	res, err := eng.Recall(ctx, in)
	if err != nil || len(res.Hits) == 0 {
		b.Fatalf("warmup failed: hits=%d err=%v", len(res.Hits), err)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		res, err := eng.Recall(ctx, in)
		if err != nil || len(res.Hits) == 0 {
			b.Fatalf("recall failed: hits=%d err=%v", len(res.Hits), err)
		}
	}
}

func BenchmarkContextSessionStart(b *testing.B) {
	eng, _ := buildLargeRecallCorpus(b, 12, 50, 10)
	ctx := context.Background()
	in := ContextInput{
		Scope:     "project:github.com/tsukisic/dura",
		SessionID: "bench-session-1",
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		res, err := eng.ContextForSessionWithContext(ctx, in)
		if err != nil || len(res.Topics) == 0 {
			b.Fatalf("context failed: topics=%d err=%v", len(res.Topics), err)
		}
	}
}

func BenchmarkScanDuraSessionsUnchanged(b *testing.B) {
	root := b.TempDir()
	eng, err := Open(Config{DataDir: root, MemoryDir: filepath.Join(root, "memory")})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = eng.Close() })

	sessRoot := filepath.Join(root, "dura-sessions")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(sessRoot, 0o700); err != nil {
		b.Fatal(err)
	}
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	payload := strings.Repeat("这是一个包含工具调用与代码分析的真实会话回复内容，用来模拟中等长度的 Dura 历史会话。", 8)
	for i := 0; i < 20; i++ {
		dbPath := filepath.Join(sessRoot, fmt.Sprintf("sess-%03d.sqlite", i))
		s, err := durablesession.Open(ctx, dbPath, sdk.Config{
			Provider: duraTestProvider{reply: func(req agent.Request) agent.Reply {
				return agent.Reply{Content: []agent.Block{{Type: "text", Text: payload}}}
			}},
			Model: "mock-dura",
			CWD:   workDir,
		})
		if err != nil {
			b.Fatal(err)
		}
		for t := 0; t < 20; t++ {
			if _, err := s.PromptWithKey(ctx, fmt.Sprintf("turn-%d", t), fmt.Sprintf("请分析第 %d 轮的架构设计与性能瓶颈", t)); err != nil {
				b.Fatal(err)
			}
		}
		if err := s.Close(); err != nil {
			b.Fatal(err)
		}
	}

	roots := &SessionSourceRoots{Dura: []string{sessRoot}}
	rep, err := eng.ScanSessions(ctx, SessionScanOptions{Roots: roots, QuietPeriod: 0})
	if err != nil || rep.Scanned != 20 {
		b.Fatalf("initial scan failed: rep=%+v err=%v", rep, err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		rep, err := eng.ScanSessions(ctx, SessionScanOptions{Roots: roots, QuietPeriod: 0})
		if err != nil || rep.SkippedUnchanged != 20 {
			b.Fatalf("unchanged scan failed: rep=%+v err=%v", rep, err)
		}
	}
}

func BenchmarkScanAntigravitySessionsNew(b *testing.B) {
	root := b.TempDir()
	brainRoot := filepath.Join(root, "ag", "brain")
	cacheDir := filepath.Join(root, "ag", "cache")
	workDir := filepath.Join(root, "repo")
	for _, d := range []string{brainRoot, cacheDir, workDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			b.Fatal(err)
		}
	}
	type metaEntry struct {
		Summary struct {
			WorkspaceURIs []string `json:"WorkspaceURIs"`
			Title         string   `json:"title"`
		} `json:"summary"`
	}
	meta := struct {
		Conversations map[string]metaEntry `json:"conversations"`
	}{Conversations: make(map[string]metaEntry, 300)}
	for i := 0; i < 300; i++ {
		id := fmt.Sprintf("conv-%04d", i)
		var e metaEntry
		e.Summary.WorkspaceURIs = []string{"file://" + workDir}
		e.Summary.Title = "Conversation " + id + " " + strings.Repeat("padding ", 40)
		meta.Conversations[id] = e
	}
	metaBytes, _ := json.Marshal(meta)
	if err := os.WriteFile(filepath.Join(cacheDir, "conversation_metadata.json"), metaBytes, 0o600); err != nil {
		b.Fatal(err)
	}
	for i := 0; i < 40; i++ {
		id := fmt.Sprintf("conv-%04d", i)
		logDir := filepath.Join(brainRoot, id, ".system_generated", "logs")
		if err := os.MkdirAll(logDir, 0o700); err != nil {
			b.Fatal(err)
		}
		var sb strings.Builder
		for t := 0; t < 15; t++ {
			fmt.Fprintf(&sb, `{"type":"user","timestamp":"2026-12-20T10:%02d:00Z","content":"问题 %d：排查性能瓶颈"}`+"\n", t, t)
			fmt.Fprintf(&sb, `{"type":"assistant","timestamp":"2026-12-20T10:%02d:30Z","content":"回答 %d：已分析根因并给出修复方案"}`+"\n", t, t)
		}
		if err := os.WriteFile(filepath.Join(logDir, "transcript_full.jsonl"), []byte(sb.String()), 0o600); err != nil {
			b.Fatal(err)
		}
	}

	ctx := context.Background()
	roots := &SessionSourceRoots{Antigravity: []string{brainRoot}}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		dataDir := filepath.Join(b.TempDir(), "data")
		eng, err := Open(Config{DataDir: dataDir, MemoryDir: filepath.Join(dataDir, "mem")})
		if err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		rep, err := eng.ScanSessions(ctx, SessionScanOptions{Roots: roots, QuietPeriod: 0, Now: time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC)})
		b.StopTimer()
		_ = eng.Close()
		if err != nil || rep.Scanned != 40 {
			b.Fatalf("scan failed: rep=%+v err=%v", rep, err)
		}
	}
}

func BenchmarkWriteDuraEvents200Turns(b *testing.B) {
	ctx := context.Background()
	turns := make([]duraTurn, 200)
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	for i := range turns {
		turns[i] = duraTurn{
			EntryID: fmt.Sprintf("entry-%04d", i),
			Turn: SessionTurn{
				TurnSeq: i + 1,
				Role:    "assistant",
				Text:    fmt.Sprintf("第 %d 轮总结：完成 SQLite WAL 与内存索引优化验证。", i),
				At:      now.Add(time.Duration(i) * time.Second),
			},
		}
	}
	snap := durablesession.TranscriptSnapshot{WatermarkSeq: 1000, ActiveBranchID: "main"}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		dataDir := b.TempDir()
		eng, err := Open(Config{DataDir: dataDir, MemoryDir: filepath.Join(dataDir, "mem")})
		if err != nil {
			b.Fatal(err)
		}
		sc := sessionScanner{engine: eng, now: now}
		b.StartTimer()
		n, err := sc.writeDuraEvents(ctx, "sess-big", "/tmp/work", "project:github.com/tsukisic/dura", snap, turns)
		b.StopTimer()
		_ = eng.Close()
		if err != nil || n != 200 {
			b.Fatalf("writeDuraEvents: n=%d err=%v", n, err)
		}
	}
}

// Harsh-condition stress tests: concurrent bursts, external edits, deletions,
// cache cap bounding, WAL-only growth, and abrupt ctx cancellation.
func Test10WH_RecallCacheCoherencyAndConcurrencyBurst(t *testing.T) {
	eng, memDir := buildLargeRecallCorpus(t, 12, 120, 15)
	ctx := context.Background()

	// 1. Warm cache and verify initial query
	res, err := eng.Recall(ctx, MemoryRecallInput{Query: "零拷贝 缓冲池", Limit: 5})
	if err != nil || len(res.Hits) == 0 {
		t.Fatalf("initial recall failed: hits=%d err=%v", len(res.Hits), err)
	}

	// 2. External atomic replacement & in-place edit MUST bust cache immediately
	targetPath := filepath.Join(memDir, "summaries", "2026-12-27-codex-liveedit.md")
	if err := os.WriteFile(targetPath, []byte("---\ntopic: Live Edit Test\nagent: codex\nupdated_at: \"2026-12-27T01:00:00Z\"\n---\n\nalpha-marker-111\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	res1, err := eng.Recall(ctx, MemoryRecallInput{Query: "alpha-marker-111", Limit: 5})
	if err != nil || len(res1.Hits) != 1 {
		t.Fatalf("expected 1 hit for alpha-marker-111, got %d err=%v", len(res1.Hits), err)
	}
	// Replace via atomicWrite (new inode, even if same length!)
	if err := atomicWrite(targetPath, []byte("---\ntopic: Live Edit Test\nagent: codex\nupdated_at: \"2026-12-27T01:00:00Z\"\n---\n\nbetaa-marker-222\n")); err != nil {
		t.Fatal(err)
	}
	res2, err := eng.Recall(ctx, MemoryRecallInput{Query: "betaa-marker-222", Limit: 5})
	if err != nil || len(res2.Hits) != 1 {
		t.Fatalf("cache failed to bust after atomic same-size write: hits=%d err=%v", len(res2.Hits), err)
	}
	resOld, err := eng.Recall(ctx, MemoryRecallInput{Query: "alpha-marker-111", Limit: 5})
	if err != nil || len(resOld.Hits) != 0 {
		t.Fatalf("stale hit survived after overwrite: hits=%d err=%v", len(resOld.Hits), err)
	}

	// 3. Delete file -> pruned from cache & no longer returned
	if err := os.Remove(targetPath); err != nil {
		t.Fatal(err)
	}
	resDel, err := eng.Recall(ctx, MemoryRecallInput{Query: "betaa-marker-222", Limit: 5})
	if err != nil || len(resDel.Hits) != 0 {
		t.Fatalf("deleted file still returned from cache: hits=%d err=%v", len(resDel.Hits), err)
	}

	// 4. High concurrency burst: 16 readers + 2 writers simultaneously under -race
	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 15; iter++ {
				if _, err := eng.Recall(ctx, MemoryRecallInput{Query: "流式首包 延迟 WAL", Limit: 5}); err != nil {
					errCh <- err
					return
				}
				cards, err := eng.ListTopicCards()
				if err != nil {
					errCh <- err
					return
				}
				// Mutate returned slices to verify cache isolation!
				if len(cards) > 0 && len(cards[0].Scopes) > 0 {
					cards[0].Scopes[0] = "mutated-by-caller"
				}
			}
		}(g)
	}
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 10; iter++ {
				p := filepath.Join(memDir, "summaries", fmt.Sprintf("2026-12-27-dura-burst-%d-%d.md", id, iter))
				_ = atomicWrite(p, []byte("---\ntopic: Burst\nagent: dura\nupdated_at: \"2026-12-27T02:00:00Z\"\n---\n\n流式首包 延迟 WAL\n"))
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent burst error: %v", e)
	}
	// Verify caller mutation did NOT corrupt cached topic cards
	cards, err := eng.ListTopicCards()
	if err != nil || len(cards) == 0 || cards[0].Scopes[0] == "mutated-by-caller" {
		t.Fatalf("topic card cache corrupted by caller mutation: %+v err=%v", cards, err)
	}
}

func Test10WH_RecallAndWriteEventsContextCancel(t *testing.T) {
	eng, _ := buildLargeRecallCorpus(t, 4, 40, 5)
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := eng.Recall(canceledCtx, MemoryRecallInput{Query: "WAL"}); err == nil {
		t.Fatalf("expected error on canceled Recall ctx")
	}

	sc := sessionScanner{engine: eng, now: time.Now()}
	turns := []duraTurn{{EntryID: "e1", Turn: SessionTurn{TurnSeq: 1, Role: "user", Text: "hello"}}}
	n, err := sc.writeDuraEvents(canceledCtx, "sess-cancel", "/tmp", "global", durablesession.TranscriptSnapshot{WatermarkSeq: 1}, turns)
	if err == nil || n != 0 {
		t.Fatalf("expected rollback and 0 written on canceled writeDuraEvents, got n=%d err=%v", n, err)
	}
	var count int
	if err := eng.store.db.QueryRow(`SELECT COUNT(*) FROM events WHERE session_id = 'sess-cancel'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("canceled batch tx committed %d partial events", count)
	}
}
