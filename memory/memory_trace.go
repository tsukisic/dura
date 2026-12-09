package memory

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Trace and Read answer "why does Dura believe this?": Trace returns the
// whole chain of revisions, the anchors that record what went wrong on the way
// and the activity summaries from the same window, so a conclusion can be
// checked against what actually happened on the machine. Read opens one
// whitelisted file of the memory root.

// MemoryTraceResult is the whole evolution of one memory.
type MemoryTraceResult struct {
	MemoryID  string           `json:"memoryId"`
	Scope     string           `json:"scope"`
	Revisions []MemoryRevision `json:"revisions"`
	Anchors   []MemoryAnchor   `json:"anchors"`
	Summaries []TraceSummary   `json:"summaries"`
}

// TraceSummary is one Control activity summary overlapping the memory's life,
// the Computer History side of an anchor.
type TraceSummary struct {
	From  string `json:"from"`
	To    string `json:"to"`
	Level string `json:"level"`
	Title string `json:"title"`
	Text  string `json:"text"`
}

// Trace returns the revision chain oldest first, every anchor on it, and the
// activity summaries from the same window.
func (e *MemoryEngine) Trace(ctx context.Context, memoryID string) (MemoryTraceResult, error) {
	memoryID = strings.TrimSpace(memoryID)
	if memoryID == "" {
		return MemoryTraceResult{}, errors.New("trace 需要 memory_id")
	}
	if err := ctx.Err(); err != nil {
		return MemoryTraceResult{}, err
	}
	revisions, err := e.revisions().loadChainContext(ctx, memoryID)
	if err != nil {
		return MemoryTraceResult{}, err
	}
	if len(revisions) == 0 {
		return MemoryTraceResult{}, fmt.Errorf("%w：%s", errMemoryMissing, memoryID)
	}
	if err := ctx.Err(); err != nil {
		return MemoryTraceResult{}, err
	}
	anchors, err := e.revisions().anchorsByMemoryContext(ctx, memoryID)
	if err != nil {
		return MemoryTraceResult{}, err
	}
	if anchors == nil {
		anchors = []MemoryAnchor{}
	}
	if err := ctx.Err(); err != nil {
		return MemoryTraceResult{}, err
	}
	result := MemoryTraceResult{
		MemoryID:  memoryID,
		Scope:     revisions[len(revisions)-1].Scope,
		Revisions: revisions,
		Anchors:   anchors,
		Summaries: e.traceSummaries(ctx, revisions),
	}
	if err := ctx.Err(); err != nil {
		return MemoryTraceResult{}, err
	}
	return result, nil
}

// traceSummaries finds the saved activity summaries that overlap the chain's
// time span, widened a little on both sides.
func (e *MemoryEngine) traceSummaries(ctx context.Context, revisions []MemoryRevision) []TraceSummary {
	if e == nil || len(revisions) == 0 || ctx.Err() != nil {
		return []TraceSummary{}
	}
	saved, err := e.readActivitySummaries(ctx)
	if err != nil || len(saved) == 0 {
		return []TraceSummary{}
	}
	var from, to time.Time
	for _, revision := range revisions {
		for _, value := range []string{revision.ValidFrom, revision.CreatedAt} {
			at, err := time.Parse(time.RFC3339, value)
			if err != nil {
				continue
			}
			if from.IsZero() || at.Before(from) {
				from = at
			}
			if at.After(to) {
				to = at
			}
		}
	}
	if from.IsZero() {
		return []TraceSummary{}
	}
	from, to = from.Add(-30*time.Minute), to.Add(30*time.Minute)
	out := []TraceSummary{}
	for _, summary := range saved {
		if summary.To.Before(from) || summary.From.After(to) {
			continue
		}
		title := summary.Title
		if title == "" {
			title = firstLineOf(summary.Text)
		}
		out = append(out, TraceSummary{From: summary.From.Format(time.RFC3339),
			To: summary.To.Format(time.RFC3339), Level: summaryLevel(summary),
			Title: title, Text: truncateBytes(summary.Text, 800)})
		if len(out) >= 5 {
			break
		}
	}
	return out
}

// MemoryReadResult is one whitelisted file read.
type MemoryReadResult struct {
	Target    string `json:"target"`
	Path      string `json:"path"`
	Content   string `json:"content"`
	Truncated bool   `json:"truncated"`
}

// ReadWithContext respects ctx cancellation across underlying database and file reads.
func (e *MemoryEngine) ReadWithContext(ctx context.Context, target string) (MemoryReadResult, error) {
	if err := ctx.Err(); err != nil {
		return MemoryReadResult{}, err
	}
	res, err := e.readWithContext(ctx, target)
	if err != nil {
		return MemoryReadResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return MemoryReadResult{}, err
	}
	return res, nil
}

// Read returns a memory file by name, never by arbitrary path: the target is
// one of profile, index, head, daily or a memory id.
func (e *MemoryEngine) Read(target string) (MemoryReadResult, error) {
	return e.readWithContext(context.Background(), target)
}

func (e *MemoryEngine) readWithContext(ctx context.Context, target string) (MemoryReadResult, error) {
	value := strings.TrimSpace(target)
	if value == "" {
		// A bare read shows the entries of the day: the file a person is most
		// likely to want after `dura memory read`.
		value = "today"
	}
	if cleaned := filepath.ToSlash(filepath.Clean(strings.TrimPrefix(value, "./"))); cleaned == "topics" || cleaned == memoryTopicsDir {
		cards, err := e.ListTopicCards()
		if err != nil {
			return MemoryReadResult{}, err
		}
		archived, _ := e.ListArchivedTopicCards()
		return MemoryReadResult{Target: value, Path: memoryTopicsDir, Content: formatTopicsIndexWithArchive(cards, archived)}, nil
	}
	if scopeTarget, ok := explicitScopeReadTarget(value); ok {
		head, _, _, err := e.projectHead(ctx, scopeTarget)
		if err != nil {
			return MemoryReadResult{}, err
		}
		return MemoryReadResult{
			Target:  value,
			Path:    filepath.ToSlash(filepath.Join(memoryProjectDir, memorySlug(scopeTarget)+".md")),
			Content: head,
		}, nil
	}
	rel, err := e.readRelPath(value)
	if err != nil {
		return MemoryReadResult{}, err
	}
	path := filepath.Join(e.root, rel)
	if e.files != nil {
		resolved, err := e.files.resolve(path, false)
		if err != nil {
			return MemoryReadResult{}, err
		}
		path = resolved
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			// If an active topic card was archived, transparently fall back to
			// core/topics/archive/ so old pointers in memory_summary or sessions
			// stay readable without broken links, while enforcing the exact same
			// SafeFS boundary checks as normal reads.
			fallbackRel, ok, fbLookupErr := e.archivedTopicFallbackRel(rel)
			if fbLookupErr != nil {
				return MemoryReadResult{}, fbLookupErr
			}
			if ok {
				fbPath := filepath.Join(e.root, fallbackRel)
				if e.files != nil {
					resolved, rErr := e.files.resolve(fbPath, false)
					if rErr != nil {
						return MemoryReadResult{}, rErr
					}
					fbPath = resolved
				}
				fbData, fbErr := os.ReadFile(fbPath)
				if fbErr != nil {
					if !errors.Is(fbErr, os.ErrNotExist) {
						return MemoryReadResult{}, fbErr
					}
					return MemoryReadResult{Target: value, Path: rel, Content: ""}, nil
				}
				result := MemoryReadResult{Target: value, Path: filepath.ToSlash(fallbackRel), Content: string(fbData)}
				if len(fbData) > memoryReadBytes {
					result.Content, result.Truncated = truncateBytes(string(fbData), memoryReadBytes), true
				}
				return result, nil
			}
			return MemoryReadResult{Target: value, Path: rel, Content: ""}, nil
		}
		return MemoryReadResult{}, err
	}
	result := MemoryReadResult{Target: value, Path: rel, Content: string(data)}
	if len(data) > memoryReadBytes {
		result.Content, result.Truncated = truncateBytes(string(data), memoryReadBytes), true
	}
	return result, nil
}

func explicitScopeReadTarget(target string) (string, bool) {
	trimmed := strings.TrimSpace(target)
	if strings.HasPrefix(trimmed, "project:") {
		if trimmed == "project:" {
			return "", false
		}
		return trimmed, true
	}
	if strings.HasPrefix(trimmed, "scope:") {
		scope := strings.TrimSpace(strings.TrimPrefix(trimmed, "scope:"))
		if scope == "" {
			return "", false
		}
		return scope, true
	}
	return "", false
}

// readRelPath maps a read target onto a path inside the memory root.
func (e *MemoryEngine) readRelPath(target string) (string, error) {
	// Strip optional #fragment anchor (e.g. daily/2026-11-27.md#m_...) so
	// pointers copied straight from memory_summary or topic cards resolve cleanly.
	if base, _, hasFrag := strings.Cut(target, "#"); hasFrag {
		target = strings.TrimSpace(base)
	}
	rawSlash := filepath.ToSlash(strings.TrimSpace(target))
	for _, seg := range strings.Split(rawSlash, "/") {
		if seg == ".." {
			return "", fmt.Errorf("拒绝包含上级目录跳转的目标 %q", target)
		}
	}
	cleaned := filepath.ToSlash(filepath.Clean(strings.TrimPrefix(rawSlash, "./")))
	switch {
	case cleaned == "summary" || cleaned == memorySummaryFile:
		return memorySummaryFile, nil
	case (strings.HasPrefix(cleaned, "topics/archive/") || strings.HasPrefix(cleaned, memoryTopicsArchiveDir+"/")) && strings.HasSuffix(cleaned, ".md"):
		trimmed := strings.TrimPrefix(strings.TrimPrefix(cleaned, memoryTopicsArchiveDir+"/"), "topics/archive/")
		base := filepath.Base(trimmed)
		if base == "" || base == "." || base == ".." || strings.Contains(trimmed, "/") || !validArchiveTopicFileName(base) {
			return "", fmt.Errorf("未知的归档主题卡 %q", target)
		}
		return filepath.Join(filepath.FromSlash(memoryTopicsArchiveDir), base), nil
	case (strings.HasPrefix(cleaned, "topics/") || strings.HasPrefix(cleaned, memoryTopicsDir+"/")) && strings.HasSuffix(cleaned, ".md"):
		trimmed := strings.TrimPrefix(strings.TrimPrefix(cleaned, memoryTopicsDir+"/"), "topics/")
		base := filepath.Base(trimmed)
		slug := normalizeTopicSlug(strings.TrimSuffix(base, ".md"))
		if base == "" || base == "." || base == ".." || strings.Contains(trimmed, "/") || slug == "" || base != slug+".md" {
			return "", fmt.Errorf("未知的主题卡 %q", target)
		}
		return filepath.Join(filepath.FromSlash(memoryTopicsDir), base), nil
	case strings.HasPrefix(cleaned, memorySummariesDir+"/") && strings.HasSuffix(cleaned, ".md"):
		base := filepath.Base(strings.TrimPrefix(cleaned, memorySummariesDir+"/"))
		if base == "" || base == "." || base == ".." || strings.Contains(base, "/") {
			return "", fmt.Errorf("未知的会话档案 %q", target)
		}
		return filepath.Join(memorySummariesDir, base), nil
	case cleaned == "profile" || cleaned == memoryProfileFile:
		return memoryProfileFile, nil
	case cleaned == "index" || cleaned == memoryIndexFile:
		return memoryIndexFile, nil
	case cleaned == "head" || cleaned == "project":
		scope, err := e.resolveMemoryScope("", "")
		if err != nil {
			return "", err
		}
		return filepath.Join(memoryProjectDir, memorySlug(scope.Scope)+".md"), nil
	case cleaned == "daily" || cleaned == "today":
		return filepath.Join(memoryDailyDir, e.now().Format("2006-01-02")+".md"), nil
	case strings.HasPrefix(cleaned, "daily/") && strings.HasSuffix(cleaned, ".md"):
		name := strings.TrimSuffix(strings.TrimPrefix(cleaned, "daily/"), ".md")
		if _, err := time.Parse("2006-01-02", name); err != nil {
			return "", fmt.Errorf("未知的日记文件 %q", target)
		}
		return filepath.Join(memoryDailyDir, name+".md"), nil
	case strings.HasPrefix(cleaned, "project:") || strings.HasPrefix(cleaned, "scope:"):
		// An explicit scope keeps its prefix when it is turned into a slug, so
		// `project:x` and the scope `project:x` name the same file.
		scope := cleaned
		if !strings.HasPrefix(scope, "project:") {
			scope = strings.TrimPrefix(scope, "scope:")
		}
		if scope == "" || scope == "project:" {
			return "", errors.New("读取项目 Head 需要 scope")
		}
		return filepath.Join(memoryProjectDir, memorySlug(scope)+".md"), nil
	case strings.HasPrefix(cleaned, "m_"):
		day, err := e.memoryDay(cleaned)
		if err != nil {
			return "", err
		}
		return filepath.Join(memoryDailyDir, day+".md"), nil
	}
	return "", fmt.Errorf("只能读取 summary、topics、topics/<slug>.md、topics/archive/<slug>.md、summaries/<文件名>.md、profile、index、head、daily/YYYY-MM-DD.md 或某条记忆，收到 %q", target)
}

func validArchiveTopicFileName(base string) bool {
	if !strings.HasSuffix(base, ".md") {
		return false
	}
	stem := strings.TrimSuffix(base, ".md")
	if len(stem) == 0 || len(stem) > 64 {
		return false
	}
	for _, r := range stem {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			continue
		}
		return false
	}
	return stem[0] != '-' && stem[len(stem)-1] != '-'
}

func (e *MemoryEngine) archivedTopicFallbackRel(rel string) (string, bool, error) {
	slashRel := filepath.ToSlash(rel)
	prefix := memoryTopicsDir + "/"
	if !strings.HasPrefix(slashRel, prefix) || strings.HasPrefix(slashRel, memoryTopicsArchiveDir+"/") {
		return "", false, nil
	}
	name := strings.TrimPrefix(slashRel, prefix)
	if strings.Contains(name, "/") || !strings.HasSuffix(name, ".md") {
		return "", false, nil
	}
	slug := normalizeTopicSlug(strings.TrimSuffix(name, ".md"))
	if slug == "" {
		return "", false, nil
	}
	archiveDir := filepath.Join(e.root, filepath.FromSlash(memoryTopicsArchiveDir))
	if e.files != nil {
		resolvedDir, err := e.files.resolve(archiveDir, false)
		if err != nil {
			return "", false, err
		}
		archiveDir = resolvedDir
	}
	entries, err := os.ReadDir(archiveDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", false, nil
		}
		return "", false, err
	}
	var matches []MemoryTopicCard
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".md") {
			continue
		}
		base := entry.Name()
		if base != slug+".md" && !strings.HasPrefix(base, slug+"-") {
			continue
		}
		if !validArchiveTopicFileName(base) {
			continue
		}
		candidate := filepath.Join(archiveDir, base)
		if e.files != nil {
			if _, rErr := e.files.resolve(candidate, false); rErr != nil {
				return "", false, rErr
			}
		}
		card, rErr := e.readTopicCardFileAt(candidate, memoryTopicsArchiveDir, "topics/archive/")
		if rErr != nil {
			if errors.Is(rErr, os.ErrNotExist) {
				continue
			}
			return "", false, rErr
		}
		if card.Slug == slug {
			matches = append(matches, card)
		}
	}
	best := selectNewestArchivedCard(matches, slug)
	if best == nil {
		return "", false, nil
	}
	return filepath.FromSlash(best.Path), true, nil
}

// memoryDay is the day file a memory's newest revision was written on: the
// source an entry can be read back from. A memory that so far has only an
// event row — one just added, before a later revision exists — falls back to
// the event's timestamp.
func (e *MemoryEngine) memoryDay(memoryID string) (string, error) {
	var stamp string
	err := e.store.db.QueryRow(`SELECT COALESCE(valid_from, created_at) FROM revisions
		WHERE memory_id = ? AND COALESCE(valid_from, created_at) != ''
		ORDER BY COALESCE(valid_from, created_at) DESC LIMIT 1`, memoryID).Scan(&stamp)
	if errors.Is(err, sql.ErrNoRows) {
		err = e.store.db.QueryRow(`SELECT COALESCE(ts, created_at) FROM events WHERE id = ?`, memoryID).Scan(&stamp)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("%w：%s", errMemoryMissing, memoryID)
	}
	if err != nil {
		return "", err
	}
	if len(stamp) < 10 {
		return "", fmt.Errorf("%w：%s", errMemoryMissing, memoryID)
	}
	return stamp[:10], nil
}
