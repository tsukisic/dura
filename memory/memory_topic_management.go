package memory

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// TopicManageInput drives explicit topic lifecycle actions via CLI or HTTP.
type TopicManageInput struct {
	Action string `json:"action"` // list | retire | merge | restore
	Slug   string `json:"slug,omitempty"`
	From   string `json:"from,omitempty"`
	Into   string `json:"into,omitempty"`
	Reason string `json:"reason,omitempty"`
	Force  bool   `json:"force,omitempty"`
	NoLLM  bool   `json:"noLlm,omitempty"`
}

type TopicManageResult struct {
	Action   string            `json:"action"`
	Active   []MemoryTopicCard `json:"active,omitempty"`
	Archived []MemoryTopicCard `json:"archived,omitempty"`
	Card     *MemoryTopicCard  `json:"card,omitempty"`
	Source   *MemoryTopicCard  `json:"source,omitempty"`
	Calls    int               `json:"calls,omitempty"`
}

// ManageTopic executes explicit topic card list/retire/merge/restore operations.
// All archive/merge operations preserve the source card under core/topics/archive/
// and never delete append-only memories (summaries/, daily/, SQLite).
func (e *MemoryEngine) ManageTopic(ctx context.Context, in TopicManageInput) (TopicManageResult, error) {
	action := strings.ToLower(strings.TrimSpace(in.Action))
	if action == "" {
		action = "list"
	}
	now := e.now()
	switch action {
	case "list":
		active, err := e.ListTopicCards()
		if err != nil {
			return TopicManageResult{}, err
		}
		archived, err := e.ListArchivedTopicCards()
		if err != nil {
			return TopicManageResult{}, err
		}
		return TopicManageResult{Action: "list", Active: active, Archived: archived}, nil
	case "retire", "archive":
		slug := in.Slug
		if slug == "" {
			slug = in.From
		}
		unlock, err := e.acquireTopicLifecycleLock(ctx)
		if err != nil {
			return TopicManageResult{}, err
		}
		defer unlock()
		card, err := e.ArchiveTopicCard(slug, in.Reason, "", in.Force, now)
		if err != nil {
			return TopicManageResult{}, err
		}
		if err := e.rewriteTopicRelatedLinks(map[string]string{card.Slug: ""}); err != nil {
			return TopicManageResult{}, err
		}
		if err := e.syncSummaryFileTopicMap(ctx); err != nil {
			return TopicManageResult{}, err
		}
		return TopicManageResult{Action: "retire", Card: &card}, nil
	case "restore":
		unlock, err := e.acquireTopicLifecycleLock(ctx)
		if err != nil {
			return TopicManageResult{}, err
		}
		defer unlock()
		card, err := e.RestoreTopicCard(in.Slug, now)
		if err != nil {
			return TopicManageResult{}, err
		}
		if err := e.syncSummaryFileTopicMap(ctx); err != nil {
			return TopicManageResult{}, err
		}
		return TopicManageResult{Action: "restore", Card: &card}, nil
	case "merge":
		merged, archived, calls, err := e.MergeTopicCards(ctx, in.From, in.Into, in.Reason, in.Force, !in.NoLLM, now)
		if err != nil {
			return TopicManageResult{}, err
		}
		return TopicManageResult{Action: "merge", Card: &merged, Source: &archived, Calls: calls}, nil
	default:
		return TopicManageResult{}, fmt.Errorf("未知的 topic 操作 %q（支持 list、retire、merge、restore）", in.Action)
	}
}

// MergeTopicCards merges active source card `from` into active target card `into`.
// It snapshots both cards before compilation and acquires the topic lifecycle
// lock before committing, rejecting concurrent modifications rather than
// silently overwriting another merge. The source card is archived to
// core/topics/archive/ only after the updated target card is validated and written.
func (e *MemoryEngine) MergeTopicCards(ctx context.Context, fromSlug, intoSlug, reason string, force, useLLM bool, now time.Time) (MemoryTopicCard, MemoryTopicCard, int, error) {
	fromSlug = normalizeTopicSlug(fromSlug)
	intoSlug = normalizeTopicSlug(intoSlug)
	if fromSlug == "" || intoSlug == "" {
		return MemoryTopicCard{}, MemoryTopicCard{}, 0, errors.New("合并主题卡需要合法的 --from 与 --into slug")
	}
	if fromSlug == intoSlug {
		return MemoryTopicCard{}, MemoryTopicCard{}, 0, errors.New("不能将主题卡合并到自身")
	}
	unlockRead, err := e.acquireTopicLifecycleLock(ctx)
	if err != nil {
		return MemoryTopicCard{}, MemoryTopicCard{}, 0, err
	}
	active, hashes, listErr := e.listActiveTopicCardsWithHashes(ctx)
	unlockRead()
	if listErr != nil {
		return MemoryTopicCard{}, MemoryTopicCard{}, 0, listErr
	}
	bySlug := topicCardsBySlug(active)
	src, okSrc := bySlug[fromSlug]
	if !okSrc {
		return MemoryTopicCard{}, MemoryTopicCard{}, 0, fmt.Errorf("%w：来源主题卡 %s", errMemoryMissing, fromSlug)
	}
	dst, okDst := bySlug[intoSlug]
	if !okDst {
		return MemoryTopicCard{}, MemoryTopicCard{}, 0, fmt.Errorf("%w：目标主题卡 %s", errMemoryMissing, intoSlug)
	}
	if src.Always && !force {
		return MemoryTopicCard{}, MemoryTopicCard{}, 0, fmt.Errorf("来源主题卡 %s 标记为 always: true，禁止合并归档（需显式 --force）", fromSlug)
	}
	snaps := map[string]string{
		fromSlug: hashes[fromSlug],
		intoSlug: hashes[intoSlug],
	}
	if now.IsZero() {
		now = e.now()
	}

	var mergedBody string
	calls := 0
	if useLLM {
		client := e.consolidateClient()
		upd := stage2TopicUpdate{
			Slug:   dst.Slug,
			Title:  dst.Title,
			Scopes: cleanTopicScopes(append(append([]string(nil), dst.Scopes...), src.Scopes...)),
			Notes:  oneLineText(reason),
		}
		mergedBody, calls, err = e.compileTopicCard(ctx, client, upd, dst, true, "", []MemoryTopicCard{src}, nil, nil, nil, now)
		if err != nil {
			return MemoryTopicCard{}, MemoryTopicCard{}, calls, err
		}
	} else {
		mergedBody = strings.TrimSpace(dst.Body) + "\n\n## 并入自 " + src.Title + "（" + src.Slug + "）\n\n" + strings.TrimSpace(src.Body)
		if len(strings.TrimSpace(mergedBody)) > memoryTopicHardBytes {
			return MemoryTopicCard{}, MemoryTopicCard{}, calls, fmt.Errorf(
				"无模型合并后的主题卡 %s 为 %d UTF-8 字节，超出硬上限 %d 字节（请去掉 --no-llm 以通过模型压缩融合）",
				dst.Slug, len(strings.TrimSpace(mergedBody)), memoryTopicHardBytes,
			)
		}
	}

	unlock, err := e.acquireTopicLifecycleLock(ctx)
	if err != nil {
		return MemoryTopicCard{}, MemoryTopicCard{}, calls, err
	}
	defer unlock()

	if err := e.verifyActiveTopicSnapshots(snaps); err != nil {
		return MemoryTopicCard{}, MemoryTopicCard{}, calls, err
	}
	currentActive, err := e.ListTopicCards()
	if err != nil {
		return MemoryTopicCard{}, MemoryTopicCard{}, calls, err
	}
	allowed := make(map[string]bool, len(currentActive))
	for _, c := range currentActive {
		if c.Slug != fromSlug {
			allowed[c.Slug] = true
		}
	}
	updated := MemoryTopicCard{
		Slug:      dst.Slug,
		Title:     dst.Title,
		ScopeKind: dst.ScopeKind,
		Scopes:    cleanTopicScopes(append(append([]string(nil), dst.Scopes...), src.Scopes...)),
		Related:   cleanTopicRelated(dst.Slug, append(append([]string(nil), dst.Related...), src.Related...), allowed),
		Always:    dst.Always,
		UpdatedAt: now.UTC().Format(time.RFC3339),
		Body:      mergedBody,
	}
	rel, err := e.writeTopicCard(updated)
	if err != nil {
		return MemoryTopicCard{}, MemoryTopicCard{}, calls, err
	}
	updated.Path = rel
	updated.ReadKey = "topics/" + dst.Slug + ".md"

	archReason := strings.TrimSpace(reason)
	if archReason == "" {
		archReason = "合并入 " + dst.Slug
	}
	archived, err := e.ArchiveTopicCard(fromSlug, archReason, dst.Slug, force, now)
	if err != nil {
		return updated, MemoryTopicCard{}, calls, err
	}
	if err := e.rewriteTopicRelatedLinks(map[string]string{fromSlug: dst.Slug}); err != nil {
		return updated, archived, calls, err
	}
	if err := e.syncSummaryFileTopicMap(ctx); err != nil {
		return updated, archived, calls, err
	}
	return updated, archived, calls, nil
}

// syncMemorySummaryTopicMap reconciles the ## Topic Map (or ## What's in Memory)
// section of memory_summary.md with the exact active topic card set using the
// shared fence-aware section parser. Every active slug appears once, retired
// or merged slugs are removed (and when zero active cards remain, stale links
// in the directory section are cleared), and every line is bounded to
// stage2TopicMapLineHardBytes (180 UTF-8 bytes).
func syncMemorySummaryTopicMap(md string, activeCards []MemoryTopicCard) string {
	trimmed := strings.TrimSpace(md)
	if trimmed == "" && len(activeCards) == 0 {
		return ""
	}
	topicMapAliases := []string{"topic map", "what's in memory"}
	doc := parseSectionDoc(trimmed, "Memory Summary")
	secIdx := doc.findSection("Topic Map", topicMapAliases)

	if len(activeCards) == 0 {
		if secIdx < 0 {
			return trimmed
		}
		// Preserve non-bullet notes? Clear stale topic links so archiving the last card leaves no dead pointers.
		var kept []string
		var fence *markdownFence
		for _, raw := range strings.Split(doc.Sections[secIdx].Body, "\n") {
			if fence != nil {
				kept = append(kept, raw)
				fence = stepFence(fence, raw)
				continue
			}
			if next := stepFence(nil, raw); next != nil {
				fence = next
				kept = append(kept, raw)
				continue
			}
			line := strings.TrimSpace(raw)
			if strings.HasPrefix(line, "- ") {
				if slug, _ := parseTopicMapBullet(line); slug != "" {
					continue
				}
			}
			kept = append(kept, raw)
		}
		doc.Sections[secIdx].Body = strings.TrimSpace(strings.Join(kept, "\n"))
		return doc.Render()
	}

	existingDesc := make(map[string]string, len(activeCards))
	if secIdx >= 0 {
		var fence *markdownFence
		for _, raw := range strings.Split(doc.Sections[secIdx].Body, "\n") {
			if fence != nil {
				fence = stepFence(fence, raw)
				continue
			}
			if next := stepFence(nil, raw); next != nil {
				fence = next
				continue
			}
			line := strings.TrimSpace(raw)
			if !strings.HasPrefix(line, "- ") {
				continue
			}
			slug, desc := parseTopicMapBullet(line)
			if slug != "" && desc != "" {
				existingDesc[slug] = desc
			}
		}
	}

	sorted := append([]MemoryTopicCard(nil), activeCards...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Slug < sorted[j].Slug })

	rendered := make([]string, 0, len(sorted))
	for _, card := range sorted {
		desc := existingDesc[card.Slug]
		if desc == "" {
			desc = oneLineText(card.Preview)
		}
		if desc == "" && len(card.Scopes) > 0 {
			desc = "scopes: " + strings.Join(card.Scopes, ", ")
		}
		if desc == "" {
			desc = oneLineText(card.Title)
		}
		rendered = append(rendered, formatBoundedTopicMapLine(card, desc, stage2TopicMapLineHardBytes))
	}

	body := strings.Join(rendered, "\n")
	if secIdx < 0 {
		doc.Sections = append(doc.Sections, docSection{Heading: "Topic Map", Body: body})
	} else {
		doc.Sections[secIdx].Body = body
	}
	return doc.Render()
}

func parseTopicMapBullet(trimmed string) (slug, desc string) {
	body := strings.TrimSpace(strings.TrimPrefix(trimmed, "- "))
	// Extract slug from [topics/<slug>.md] or `topics/<slug>.md` first.
	for _, marker := range []string{"topics/", "core/topics/"} {
		if idx := strings.Index(body, marker); idx >= 0 {
			rest := body[idx+len(marker):]
			if end := strings.Index(rest, ".md"); end > 0 {
				candidate := normalizeTopicSlug(rest[:end])
				if candidate != "" {
					slug = candidate
					break
				}
			}
		}
	}
	// Fallback to bold **slug** label.
	if slug == "" {
		if idx := strings.Index(body, "**"); idx >= 0 {
			rest := body[idx+2:]
			if end := strings.Index(rest, "**"); end > 0 {
				slug = normalizeTopicSlug(rest[:end])
			}
		}
	}
	if slug == "" {
		return "", ""
	}
	// Strip trailing [topics/<slug>.md] or (`topics/<slug>.md`) pointer before isolating description.
	cleaned := body
	for _, token := range []string{
		"[topics/" + slug + ".md]",
		"[core/topics/" + slug + ".md]",
		"(`topics/" + slug + ".md`)",
		"(`core/topics/" + slug + ".md`)",
		"`topics/" + slug + ".md`",
		"`core/topics/" + slug + ".md`",
	} {
		cleaned = strings.ReplaceAll(cleaned, token, "")
	}
	cleaned = strings.TrimSpace(cleaned)
	// Strip leading **...** (optional parenthesized title) and separator.
	if strings.HasPrefix(cleaned, "**") {
		if end := strings.Index(cleaned[2:], "**"); end >= 0 {
			cleaned = strings.TrimSpace(cleaned[2+end+2:])
		}
	}
	cleaned = stripLeadingPairedParens(cleaned)
	// Heal legacy corrupted prefixes (e.g. "：）：）：desc" or "）：）：desc") produced
	// before nested parentheses were depth-matched.
	for {
		next := strings.TrimLeft(strings.TrimSpace(cleaned), "：:—-· \t")
		trimmed := next
		for _, bad := range []string{"）：", "):", "）:", ")：", "）", ")"} {
			if strings.HasPrefix(trimmed, bad) {
				trimmed = strings.TrimSpace(strings.TrimPrefix(trimmed, bad))
				break
			}
		}
		if trimmed == next {
			cleaned = next
			break
		}
		cleaned = trimmed
	}
	cleaned = strings.TrimLeft(cleaned, "：:—-· \t")
	cleaned = strings.TrimSpace(cleaned)
	return slug, oneLineText(cleaned)
}

// stripLeadingPairedParens removes one leading parenthesized title segment
// using nesting depth matching so titles like "（CapGate 网关（功能已冻结））"
// do not stop at the inner closing parenthesis and leave stray "）：" behind.
func stripLeadingPairedParens(s string) string {
	s = strings.TrimSpace(s)
	var openCh, closeCh rune
	switch {
	case strings.HasPrefix(s, "（"):
		openCh, closeCh = '（', '）'
	case strings.HasPrefix(s, "("):
		openCh, closeCh = '(', ')'
	default:
		return s
	}
	depth := 0
	for i, r := range s {
		switch r {
		case openCh:
			depth++
		case closeCh:
			depth--
			if depth == 0 {
				return strings.TrimSpace(s[i+len(string(r)):])
			}
		}
	}
	return s
}

func formatBoundedTopicMapLine(card MemoryTopicCard, desc string, maxBytes int) string {
	slug := normalizeTopicSlug(card.Slug)
	title := oneLineText(card.Title)
	pointer := fmt.Sprintf(" [topics/%s.md]", slug)
	prefix := fmt.Sprintf("- **%s**", slug)
	if title != "" && !strings.EqualFold(title, slug) {
		titlePart := "（" + title + "）"
		if len(prefix)+len(titlePart)+len("：")+len(pointer)+12 <= maxBytes {
			prefix += titlePart
		} else {
			availTitle := maxBytes - len(prefix) - len("（）：") - len(pointer) - 18
			if availTitle >= 12 {
				prefix += "（" + truncateBytes(title, availTitle) + "）"
			}
		}
	}
	desc = oneLineText(desc)
	if desc == "" {
		return truncateBytes(prefix+pointer, maxBytes)
	}
	sep := "："
	availDesc := maxBytes - len(prefix) - len(sep) - len(pointer)
	if availDesc <= 6 {
		return truncateBytes(prefix+pointer, maxBytes)
	}
	if len(desc) > availDesc {
		desc = truncateBytes(desc, availDesc)
	}
	return prefix + sep + desc + pointer
}

func validateMemorySummaryTopicMap(md string, activeCards []MemoryTopicCard) error {
	doc := parseSectionDoc(strings.TrimSpace(md), "Memory Summary")
	secIdx := doc.findSection("Topic Map", []string{"topic map", "what's in memory"})
	if len(activeCards) == 0 {
		if secIdx < 0 {
			return nil
		}
		var fence *markdownFence
		for _, raw := range strings.Split(doc.Sections[secIdx].Body, "\n") {
			if fence != nil {
				fence = stepFence(fence, raw)
				continue
			}
			if next := stepFence(nil, raw); next != nil {
				fence = next
				continue
			}
			line := strings.TrimSpace(raw)
			if !strings.HasPrefix(line, "- ") {
				continue
			}
			if slug, _ := parseTopicMapBullet(line); slug != "" {
				return fmt.Errorf("topic map 包含已清空的非活跃主题卡条目 %q", slug)
			}
		}
		return nil
	}
	if secIdx < 0 {
		return errors.New("topic map 板块缺失")
	}

	expected := make(map[string]bool, len(activeCards))
	for _, c := range activeCards {
		expected[c.Slug] = true
	}
	seen := make(map[string]int, len(activeCards))
	var fence *markdownFence
	for _, raw := range strings.Split(doc.Sections[secIdx].Body, "\n") {
		if fence != nil {
			fence = stepFence(fence, raw)
			continue
		}
		if next := stepFence(nil, raw); next != nil {
			fence = next
			continue
		}
		trimmed := strings.TrimSpace(raw)
		if !strings.HasPrefix(trimmed, "- ") {
			continue
		}
		if len(trimmed) > stage2TopicMapLineHardBytes {
			return fmt.Errorf("topic map 条目超出 %d UTF-8 字节上限（实际 %d 字节）", stage2TopicMapLineHardBytes, len(trimmed))
		}
		slug, _ := parseTopicMapBullet(trimmed)
		if slug == "" || !expected[slug] {
			return fmt.Errorf("topic map 包含非活跃主题卡条目 %q", slug)
		}
		seen[slug]++
		if seen[slug] > 1 {
			return fmt.Errorf("topic map 重复列出主题卡 %q", slug)
		}
	}
	for slug := range expected {
		if seen[slug] == 0 {
			return fmt.Errorf("topic map 缺少活跃主题卡 %q", slug)
		}
	}
	return nil
}

// syncSummaryFileTopicMap updates core/memory_summary.md's ## Topic Map section
// to match the current active topic cards on disk (used by CLI retire/merge/restore).
func (e *MemoryEngine) syncSummaryFileTopicMap(ctx context.Context) error {
	ctx = contextOrBackground(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	abs := filepath.Join(e.root, filepath.FromSlash(memorySummaryFile))
	readPath := abs
	if e.files != nil {
		resolved, err := e.files.resolve(abs, false)
		if err != nil {
			return err
		}
		readPath = resolved
	}
	data, err := os.ReadFile(readPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	active, err := e.ListTopicCards()
	if err != nil {
		return err
	}
	updated := syncMemorySummaryTopicMap(string(data), active)
	if vErr := validateMemorySummaryTopicMap(updated, active); vErr != nil {
		return vErr
	}
	finalCore := strings.TrimSpace(updated) + "\n"
	if finalCore == string(data) {
		return nil
	}
	if len(finalCore) > memorySummaryHardBytes {
		return fmt.Errorf("同步主题目录后 memory_summary.md 达到 %d 字节，超出硬上限 %d 字节", len(finalCore), memorySummaryHardBytes)
	}
	if e.files != nil {
		_, err := e.files.WriteMarkdownIfChanged(ctx, abs, finalCore, "dura")
		return err
	}
	if err := os.MkdirAll(filepath.Dir(abs), 0o700); err != nil {
		return err
	}
	return atomicWrite(abs, []byte(finalCore))
}
