package memory

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestFrontmatterGoldenTopicCardRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		slug string
		raw  string
	}{
		{
			name: "active_full_card_with_special_chars",
			slug: "control-memory",
			raw: "---\n" +
				"topic: control-memory\n" +
				"title: \"Control 记忆系统: 双阶段归并\"\n" +
				"scopes:\n" +
				"  - \"project:github.com/tsukisic/control\"\n" +
				"  - global\n" +
				"related:\n" +
				"  - toolchain-ops\n" +
				"  - job-dsa\n" +
				"always: true\n" +
				"updated_at: \"2026-12-03T10:49:46Z\"\n" +
				"---\n\n" +
				"# Control 记忆系统: 双阶段归并\n\n" +
				"## 当前状态\n" +
				"- 主线稳定，双阶段归并已上线 [m_abc123]。\n\n" +
				"## 指针\n" +
				"- `summaries/2026-12-03-codex-12345678-test.md`\n",
		},
		{
			name: "minimal_empty_lists",
			slug: "plain-topic",
			raw: "---\n" +
				"topic: plain-topic\n" +
				"title: 普通主题\n" +
				"scopes: []\n" +
				"related: []\n" +
				"updated_at: \"2026-12-01T00:00:00Z\"\n" +
				"---\n\n" +
				"# 普通主题\n\n" +
				"正文第一段。\n",
		},
		{
			name: "archived_merged_card",
			slug: "legacy-topic",
			raw: "---\n" +
				"topic: legacy-topic\n" +
				"title: 旧主题\n" +
				"scopes:\n" +
				"  - \"project:dir:/Users/akane/work\"\n" +
				"related: []\n" +
				"updated_at: \"2026-11-30T12:00:00Z\"\n" +
				"archived_at: \"2026-12-02T08:30:00Z\"\n" +
				"archived_reason: \"已并入主主题: control-memory\"\n" +
				"merged_into: control-memory\n" +
				"---\n\n" +
				"# 旧主题\n\n" +
				"历史归档内容。\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			card := parseTopicCardMarkdown(tc.raw, tc.slug)
			got := formatTopicCardMarkdown(card)
			if got != tc.raw {
				t.Fatalf("topic card round-trip byte mismatch:\n--- want ---\n%q\n--- got ---\n%q", tc.raw, got)
			}
		})
	}

	t.Run("historical_inline_list_and_slug_key", func(t *testing.T) {
		legacy := "---\n" +
			"slug: old-card\n" +
			"title: 历史卡片\n" +
			"scopes: [\"project:github.com/tsukisic/control\", \"global\"]\n" +
			"related: [toolchain-ops, old-card]\n" +
			"always: yes\n" +
			"updated_at: 2026-11-28T00:00:00Z\n" +
			"---\n\n" +
			"# 历史卡片\n\n" +
			"第一行摘要。\n"
		card := parseTopicCardMarkdown(legacy, "fallback")
		if card.Slug != "old-card" || card.Title != "历史卡片" || !card.Always {
			t.Fatalf("unexpected parsed legacy card: %+v", card)
		}
		if !slices.Equal(card.Scopes, []string{"project:github.com/tsukisic/control", "global"}) {
			t.Fatalf("unexpected scopes: %v", card.Scopes)
		}
		if !slices.Equal(card.Related, []string{"toolchain-ops"}) {
			t.Fatalf("unexpected related (self slug should be filtered): %v", card.Related)
		}
		canonical := formatTopicCardMarkdown(card)
		if again := formatTopicCardMarkdown(parseTopicCardMarkdown(canonical, "old-card")); again != canonical {
			t.Fatalf("canonical re-serialization mismatch:\nwant=%q\ngot=%q", canonical, again)
		}
	})
}

func TestFrontmatterGoldenSummaryMarkdownRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{
			name: "interval_with_sources_and_nanos",
			raw: "---\n" +
				"level: interval\n" +
				"from: \"2026-12-03T09:00:00.123456789+08:00\"\n" +
				"to: \"2026-12-03T09:30:00+08:00\"\n" +
				"created_at: \"2026-12-03T09:31:02Z\"\n" +
				"model: \"luna-v1\"\n" +
				"title: \"整理 Control: frontmatter \\\"黄金\\\" 夹具\"\n" +
				"sources:\n" +
				"  - id: \"com.t3tools.t3code\"\n" +
				"    name: \"T3 Code\"\n" +
				"    detail: \"control — summary_format.go\"\n" +
				"  - id: \"tab:p:1\"\n" +
				"    name: \"GitHub PR #6\"\n" +
				"    detail: \"github.com\"\n" +
				"    path: \"/tsukisic/control/pull/6\"\n" +
				"---\n\n" +
				"在 T3 Code 核对摘要序列化格式，并查看 PR #6 审查记录。\n",
		},
		{
			name: "period_without_sources",
			raw: "---\n" +
				"level: period\n" +
				"from: \"2026-12-03T08:00:00Z\"\n" +
				"to: \"2026-12-03T12:00:00Z\"\n" +
				"created_at: \"2026-12-03T12:01:00Z\"\n" +
				"title: \"上午主线回顾\"\n" +
				"---\n\n" +
				"上午完成重构契约审阅与黄金测试搭建。\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := parseSummaryMarkdown([]byte(tc.raw))
			if err != nil {
				t.Fatalf("parseSummaryMarkdown failed: %v", err)
			}
			got := formatSummaryMarkdown(parsed)
			if !bytes.Equal(got, []byte(tc.raw)) {
				t.Fatalf("summary markdown round-trip byte mismatch:\n--- want ---\n%q\n--- got ---\n%q", tc.raw, string(got))
			}
		})
	}

	t.Run("stage1_session_summary_frontmatter_parse", func(t *testing.T) {
		engine, _, memRoot := testEngine(t)
		raw := "---\n" +
			"session_id: sess-golden-1\n" +
			"agent: codex\n" +
			"domain: project\n" +
			"scope: project:github.com/tsukisic/control\n" +
			"cwd: /tmp/work/control\n" +
			"topic: \"Control 重构: 阶段 1\"\n" +
			"topic_slug: control-refactor\n" +
			"updated_at: \"2026-12-03T11:00:00Z\"\n" +
			"memory_ids: m_1111111111111111, m_2222222222222222\n" +
			"---\n\n" +
			"# Control 重构: 阶段 1\n\n" +
			"完成会话摘要与教训归档。\n\n" +
			"## 踩坑与教训\n\n" +
			"- [m_1111111111111111] 严禁改写 frontmatter 序列化字节。\n"
		path := filepath.Join(memRoot, memorySummariesDir, "2026-12-03-codex-sess-gol-control.md")
		if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		meta, err := engine.readSummaryMeta(path)
		if err != nil {
			t.Fatal(err)
		}
		if meta.SessionID != "sess-golden-1" || meta.Agent != "codex" || meta.Domain != "project" ||
			meta.Scope != "project:github.com/tsukisic/control" || meta.Topic != "Control 重构: 阶段 1" ||
			meta.TopicSlug != "control-refactor" || meta.UpdatedAt != "2026-12-03T11:00:00Z" {
			t.Fatalf("unexpected session summary meta: %+v", meta)
		}
		existing, ok := engine.findExistingSessionSummary("codex", "sess-golden-1")
		if !ok || !slices.Equal(existing.MemoryIDs, []string{"m_1111111111111111", "m_2222222222222222"}) ||
			len(existing.LessonLines) != 1 {
			t.Fatalf("unexpected existing session summary: ok=%v %+v", ok, existing)
		}
	})
}

func TestFrontmatterGoldenProposalRoundTrip(t *testing.T) {
	engine, _, memRoot := testEngine(t)
	cases := []struct {
		name string
		id   string
		raw  string
	}{
		{
			name: "propose_delete_with_colon_reason",
			id:   "p_golden_del",
			raw: "---\n" +
				"id: p_golden_del\n" +
				"op: propose_delete\n" +
				"status: pending\n" +
				"memory_id: m_watch\n" +
				"scope: global\n" +
				"kind: pitfall\n" +
				"created_at: \"2026-12-03T08:00:00Z\"\n" +
				"reason: \"已被新版本覆盖: v2 更完整\"\n" +
				"---\n\n" +
				"# 哨兵阈值\n\n" +
				"- 操作：propose_delete\n" +
				"- 记忆：m_watch\n" +
				"- 理由：已被新版本覆盖: v2 更完整\n\n" +
				"## 内容\n\n" +
				"二态判别会逼模型在证据稀薄时二选一。\n",
		},
		{
			name: "propose_rule_empty_reason",
			id:   "p_golden_rule",
			raw: "---\n" +
				"id: p_golden_rule\n" +
				"op: propose_rule\n" +
				"status: pending\n" +
				"scope: project:github.com/tsukisic/control\n" +
				"created_at: \"2026-12-03T09:15:00Z\"\n" +
				"reason: \"\"\n" +
				"---\n\n" +
				"# 隔离测试目录\n\n" +
				"- 操作：propose_rule\n\n" +
				"## 内容\n\n" +
				"所有测试必须在 /tmp 隔离目录内运行。\n" +
				"第二行说明。\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(memRoot, proposalDir, tc.id+".md")
			if err := os.WriteFile(path, []byte(tc.raw), 0o600); err != nil {
				t.Fatal(err)
			}
			parsed, err := engine.readProposal(path)
			if err != nil {
				t.Fatalf("readProposal failed: %v", err)
			}
			got := renderProposal(parsed, parsed.Scope)
			if got != tc.raw {
				t.Fatalf("proposal round-trip byte mismatch:\n--- want ---\n%q\n--- got ---\n%q", tc.raw, got)
			}
		})
	}
}
