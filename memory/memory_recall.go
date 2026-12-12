package memory

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	memoryRecallDefaultLimit = 5
	memoryRecallDefaultJevMS = 600
)

// MemoryContextResult is facet A: what a session gets at its start.
type MemoryContextResult struct {
	Scope             string            `json:"scope"`
	Origin            string            `json:"origin"`
	Cwd               string            `json:"cwd"`
	Branch            string            `json:"branch,omitempty"`
	Commit            string            `json:"commit,omitempty"`
	MemorySummary     string            `json:"memorySummary,omitempty"`
	Topics            []MemoryTopicCard `json:"topics,omitempty"`
	InjectedTopics    []string          `json:"injectedTopics,omitempty"`
	PrimaryTopicCount int               `json:"primaryTopicCount,omitempty"`
	TopicsDeferred    bool              `json:"topicsDeferred,omitempty"`
}

// ContextInput configures facet A lookup. Hook SessionStart passes SessionID,
// Host, and DeferAmbiguousTopics so multi-topic directories (e.g. obsidian_lib)
// or global workspaces wait for first-turn Jev routing instead of dumping
// unrelated cards at session start.
type ContextInput struct {
	Cwd                  string `json:"cwd,omitempty"`
	Scope                string `json:"scope,omitempty"`
	SessionID            string `json:"sessionId,omitempty"`
	Host                 string `json:"host,omitempty"`
	DeferAmbiguousTopics bool   `json:"deferAmbiguousTopics,omitempty"`
}

func (e *MemoryEngine) Context(cwd, explicitScope string) (MemoryContextResult, error) {
	return e.ContextForSessionWithContext(context.Background(), ContextInput{Cwd: cwd, Scope: explicitScope})
}

// ContextWithContext builds facet A while honoring ctx cancellation/deadlines.
func (e *MemoryEngine) ContextWithContext(ctx context.Context, cwd, explicitScope string) (MemoryContextResult, error) {
	return e.ContextForSessionWithContext(ctx, ContextInput{Cwd: cwd, Scope: explicitScope})
}

// ContextForSession builds facet A and optionally defers ambiguous multi-topic
// or global workspace cards to first-turn Jev routing while recording any
// statically admitted cards in route_state to prevent duplicate injection.
func (e *MemoryEngine) ContextForSession(in ContextInput) (MemoryContextResult, error) {
	return e.ContextForSessionWithContext(context.Background(), in)
}

// ContextForSessionWithContext is ContextForSession with ctx cancellation checks.
func (e *MemoryEngine) ContextForSessionWithContext(ctx context.Context, in ContextInput) (MemoryContextResult, error) {
	if err := ctx.Err(); err != nil {
		return MemoryContextResult{}, err
	}
	scope, err := e.resolveMemoryScope(in.Cwd, in.Scope)
	if err != nil {
		return MemoryContextResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return MemoryContextResult{}, err
	}
	result := MemoryContextResult{Scope: scope.Scope, Origin: scope.Origin, Cwd: scope.Cwd,
		Branch: scope.Branch, Commit: scope.Commit}
	result.MemorySummary = e.readCoreFile(memorySummaryFile, memorySummaryReadMaxBytes)
	if err := ctx.Err(); err != nil {
		return MemoryContextResult{}, err
	}
	if topics, primaryCount, tErr := e.SelectContextTopicsWithMeta(scope.Scope, scope.Cwd, memoryContextMaxTopics); tErr == nil {
		result.PrimaryTopicCount = primaryCount
		if in.DeferAmbiguousTopics && (scope.Scope == memoryGlobalScope || primaryCount != 1) {
			result.TopicsDeferred = true
			// Select always:true cards directly from the full active set so a
			// card that also matched scope (labeled "primary") or ranked past
			// the top 3 is never dropped in the deferred branch.
			if alwaysCards, aErr := e.SelectAlwaysTopicCards(memoryContextMaxTopics); aErr == nil {
				result.Topics = alwaysCards
			}
		} else if len(topics) > 0 {
			result.Topics = topics
		}
	}
	if err := ctx.Err(); err != nil {
		return MemoryContextResult{}, err
	}
	// Compute the exact subset of topic cards that fit within the host's
	// SessionStart budget so route_state only records cards the model actually
	// received (never cards omitted due to byte/rune budget).
	maxBytes, maxRunes := hookSessionBudget(in.Host)
	_, injectedSlugs := renderSessionContext(result, maxBytes, maxRunes)
	result.InjectedTopics = injectedSlugs

	if session := strings.TrimSpace(in.SessionID); session != "" && e.store != nil {
		if err := e.withRouteState(ctx, session, scope.Scope, func(state *routeState) bool {
			for _, slug := range injectedSlugs {
				if !slices.Contains(state.injected, slug) {
					state.injected = append(state.injected, slug)
				}
			}
			return true
		}); err != nil {
			return MemoryContextResult{}, err
		}
	}
	return result, nil
}

// readCoreFile returns a core file's content, or "" when it does not exist.
func (e *MemoryEngine) readCoreFile(rel string, limit int) string {
	path := filepath.Join(e.root, rel)
	if e.files != nil {
		resolved, err := e.files.resolve(path, false)
		if err != nil {
			return ""
		}
		path = resolved
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return truncateBytes(strings.TrimSpace(string(data)), limit)
}

// projectHead prefers the generated Markdown projection, then assembles the
// same view from the active revisions so a scope that was only ever written by
// `memory add` still has a head.

type MemoryRecallInput struct {
	Scope        string   `json:"scope,omitempty"`
	Cwd          string   `json:"cwd,omitempty"`
	Query        string   `json:"query,omitempty"`
	Target       string   `json:"target,omitempty"`
	Files        []string `json:"files,omitempty"`
	Limit        int      `json:"limit,omitempty"`
	UseJev       bool     `json:"useJev,omitempty"`
	JevTimeoutMs int      `json:"jevTimeoutMs,omitempty"`
}

type MemoryHit struct {
	ReadKey string  `json:"readKey"`
	Title   string  `json:"title"`
	Content string  `json:"content"`
	Score   float64 `json:"score"`
}

type MemoryRecallResult struct {
	MemoryReadResult
	Scope       string      `json:"scope,omitempty"`
	Hits        []MemoryHit `json:"hits,omitempty"`
	JevModel    string      `json:"jevModel,omitempty"`
	JevDegraded string      `json:"jevDegraded,omitempty"`
}

// Recall searches the Markdown sources or opens an exact whitelisted read key.
func (e *MemoryEngine) Recall(ctx context.Context, in MemoryRecallInput) (MemoryRecallResult, error) {
	var result MemoryRecallResult
	if err := ctx.Err(); err != nil {
		return result, err
	}
	query, target := strings.TrimSpace(in.Query), strings.TrimSpace(in.Target)
	if (query == "") == (target == "") {
		return result, errors.New("recall 需要指定 query 或 target 之一")
	}
	if target != "" {
		read, err := e.ReadWithContext(ctx, target)
		result.MemoryReadResult = read
		return result, err
	}
	scope, err := e.resolveMemoryScope(in.Cwd, in.Scope)
	if err != nil {
		return result, err
	}
	result.Scope = scope.Scope
	terms := splitRecallTokens(strings.TrimSpace(query+" "+strings.Join(in.Files, " ")), `/\`, true, 8, 0)
	if len(terms) == 0 {
		return result, nil
	}
	limit := in.Limit
	if limit <= 0 {
		limit = memoryRecallDefaultLimit
	}
	limit = min(limit, 20)

	var hits []MemoryHit
	add := func(key, title, body string, boost float64) {
		if matched, score := scoreRecallText(title, body, terms); matched != 0 {
			hits = append(hits, MemoryHit{ReadKey: key, Title: title, Content: truncateBytes(body, memoryExcerptBytes), Score: roundScore(score + boost)})
		}
	}
	topics, err := e.ListTopicCards()
	if err != nil {
		return result, err
	}
	for _, card := range topics {
		boost := 0.15
		if topicMatchesScope(card, scope.Scope, scope.Cwd) {
			boost += 0.20
		}
		add(card.ReadKey, card.Title, card.Body, boost)
	}
	for _, dir := range []string{memorySummariesDir, memoryDailyDir} {
		entries, err := os.ReadDir(filepath.Join(e.root, dir))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return result, err
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return result, err
			}
			if !entry.Type().IsRegular() || !strings.HasSuffix(entry.Name(), ".md") {
				continue
			}
			key := dir + "/" + entry.Name()
			if _, err := e.readRelPath(key); err != nil {
				continue
			}
			doc, err := e.ReadWithContext(ctx, key)
			if err != nil {
				return result, err
			}
			title := firstLineOf(doc.Content)
			content := doc.Content
			if front, body, ok := splitFrontmatter(content); ok {
				content = body
				walkFrontmatterKV(front, func(k, value string) {
					if k == "topic" && value != "" {
						title = value
					}
				})
			}
			add(key, title, strings.TrimSpace(content), 0)
		}
	}
	slices.SortFunc(hits, func(a, b MemoryHit) int {
		if score := cmp.Compare(b.Score, a.Score); score != 0 {
			return score
		}
		return strings.Compare(b.ReadKey, a.ReadKey)
	})
	if in.UseJev && len(hits) > 0 {
		hits = hits[:min(len(hits), limit*2)]
		result.JevModel, result.JevDegraded = e.rerankRecall(ctx, in, hits)
	}
	result.Hits = hits[:min(len(hits), limit)]
	return result, ctx.Err()
}

func (e *MemoryEngine) rerankRecall(ctx context.Context, in MemoryRecallInput, hits []MemoryHit) (string, string) {
	ms := in.JevTimeoutMs
	if ms <= 0 {
		ms = memoryRecallDefaultJevMS
	}
	jevCtx, cancel := context.WithTimeout(ctx, time.Duration(min(ms, 60000))*time.Millisecond)
	defer cancel()
	state := map[string]string{"query": truncateBytes(in.Query, 2000)}
	questions := make(map[string]JevQuestion, len(hits))
	for i, hit := range hits {
		key := fmt.Sprintf("hit_%d", i)
		state[key] = hit.Title + "\n" + truncateBytes(hit.Content, 1000)
		questions[key] = JevNoul("判断 " + key + " 是否实质回答 query。")
	}
	reply, err := e.jevClient().Decide(jevCtx, state, questions)
	if err != nil {
		return "", err.Error()
	}
	scores := make(map[string]float64, len(hits))
	for i, hit := range hits {
		key := fmt.Sprintf("hit_%d", i)
		answer, ok := reply.Answers[key]
		if !ok || !answer.HasNoul() {
			return "", fmt.Sprintf("Jev 响应缺少候选 %s 的相关性分数", key)
		}
		scores[hit.ReadKey] = answer.Noul
	}
	slices.SortStableFunc(hits, func(a, b MemoryHit) int {
		return cmp.Compare(scores[b.ReadKey], scores[a.ReadKey])
	})
	return reply.Model, ""
}

func scoreRecallText(title, body string, terms []string) (int, float64) {
	if len(terms) == 0 {
		return 0, 0
	}
	lowerTitle := strings.ToLower(title)
	lowerBody := strings.ToLower(body)
	matched := 0
	weightedMatch := 0.0
	totalWeight := 0.0
	for _, term := range terms {
		w := recallTermWeight(term)
		totalWeight += w
		tHit := matchRecallTerm(lowerTitle, term)
		bHit := matchRecallTerm(lowerBody, term)
		if tHit > 0 || bHit > 0 {
			matched++
			weightedMatch += w * (0.75*tHit + 0.55*bHit)
		}
	}
	if matched == 0 || totalWeight <= 0 {
		return 0, 0
	}
	coverage := weightedMatch / totalWeight
	multiBonus := 0.0
	if len(terms) >= 2 && matched >= 2 {
		multiBonus = 0.45 * float64(matched) / float64(len(terms))
	}
	return matched, coverage*1.6 + multiBonus
}

func recallTermWeight(term string) float64 {
	n := utf8.RuneCountInString(term)
	switch {
	case n >= 4:
		return 1.0
	case n == 3:
		return 0.85
	default:
		return 0.55
	}
}

func matchRecallTerm(lowerText, term string) float64 {
	if term == "" || lowerText == "" {
		return 0
	}
	if strings.Contains(lowerText, term) {
		return 1.0
	}
	// Support compound Chinese phrases like "内存画板" matching "内存分节画板"
	// by checking non-overlapping / sliding 2-char Han pairs when the full
	// phrase has at least 4 Han runes.
	runes := []rune(term)
	if len(runes) < 4 {
		return 0
	}
	for _, r := range runes {
		if !unicode.Is(unicode.Han, r) {
			return 0
		}
	}
	var pairs []string
	for i := 0; i+1 < len(runes); i += 2 {
		pairs = append(pairs, string(runes[i:i+2]))
	}
	if len(runes)%2 == 1 {
		tail := string(runes[len(runes)-2:])
		if !slices.Contains(pairs, tail) {
			pairs = append(pairs, tail)
		}
	}
	if len(pairs) < 2 {
		return 0
	}
	hits := 0
	for _, pair := range pairs {
		if strings.Contains(lowerText, pair) {
			hits++
		}
	}
	if hits == len(pairs) {
		return 0.75
	}
	if hits >= 2 && float64(hits)/float64(len(pairs)) >= 0.5 {
		return 0.45
	}
	return 0
}

func splitRecallTokens(raw, extraDelims string, lowercase bool, maxTokens, maxRunes int) []string {
	delims := recallBaseDelims + extraDelims
	var out []string
	for _, word := range strings.FieldsFunc(raw, func(r rune) bool {
		return unicode.IsSpace(r) || strings.ContainsRune(delims, r)
	}) {
		word = strings.TrimSpace(word)
		if lowercase {
			word = strings.ToLower(word)
		}
		if utf8.RuneCountInString(word) < 2 {
			continue
		}
		if maxRunes > 0 {
			word = limitRunes(word, maxRunes)
		}
		if !slices.Contains(out, word) {
			out = append(out, word)
			if maxTokens > 0 && len(out) >= maxTokens {
				break
			}
		}
	}
	return out
}

func roundScore(score float64) float64 {
	return float64(int(score*1000+0.5)) / 1000
}

func firstLineOf(text string) string {
	for _, line := range strings.Split(text, "\n") {
		if line = strings.TrimSpace(strings.Trim(line, "#*> ")); line != "" {
			return limitRunes(line, 120)
		}
	}
	return ""
}

func truncateBytes(text string, limit int) string {
	if limit <= 0 || len(text) <= limit {
		return text
	}
	cut := text[:limit]
	for len(cut) > 0 && !utf8.ValidString(cut) {
		cut = cut[:len(cut)-1]
	}
	return cut
}

// MemoryReadResult is one whitelisted file read.
type MemoryReadResult struct {
	Target  string `json:"target,omitempty"`
	Path    string `json:"path,omitempty"`
	Content string `json:"content,omitempty"`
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
// one of the whitelisted Markdown paths or a named view.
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
	rel, err := e.readRelPath(value)
	if err != nil {
		return MemoryReadResult{}, err
	}
	content, err := e.readMarkdown(ctx, rel)
	if errors.Is(err, os.ErrNotExist) {
		fallback, found, failure := e.archivedTopicFallbackRel(rel)
		if failure != nil {
			return MemoryReadResult{}, failure
		}
		if found {
			rel = fallback
			content, err = e.readMarkdown(ctx, rel)
		}
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return MemoryReadResult{}, err
	}
	return MemoryReadResult{Target: value, Path: filepath.ToSlash(rel), Content: content}, nil
}

func (e *MemoryEngine) readMarkdown(ctx context.Context, rel string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	path, err := e.files.resolve(filepath.Join(e.root, rel), true)
	if err != nil {
		return "", err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return string(data), ctx.Err()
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
		base := strings.TrimPrefix(cleaned, memorySummariesDir+"/")
		if base == "" || base == "." || base == ".." || strings.Contains(base, "/") {
			return "", fmt.Errorf("未知的会话档案 %q", target)
		}
		return filepath.Join(memorySummariesDir, base), nil
	case cleaned == "daily" || cleaned == "today":
		return filepath.Join(memoryDailyDir, e.now().Format("2006-01-02")+".md"), nil
	case strings.HasPrefix(cleaned, "daily/") && strings.HasSuffix(cleaned, ".md"):
		name := strings.TrimSuffix(strings.TrimPrefix(cleaned, "daily/"), ".md")
		if _, err := time.Parse("2006-01-02", name); err != nil {
			return "", fmt.Errorf("未知的日记文件 %q", target)
		}
		return filepath.Join(memoryDailyDir, name+".md"), nil

	}
	return "", fmt.Errorf("只能读取 summary、topics、topics/<slug>.md、topics/archive/<slug>.md、summaries/<文件名>.md、daily/YYYY-MM-DD.md，收到 %q", target)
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

const recallBaseDelims = "\"'`()[]{}<>,;=|&:"
