package memory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"syscall"
	"time"
)

var errTopicConcurrentConflict = errors.New("主题卡在编译期间已被并发修改，请重试")

const (
	memoryTopicsDir         = "core/topics"
	memoryTopicsArchiveDir  = "core/topics/archive"
	memoryMaxTopics         = 10
	memoryTopicTargetBytes  = 7000
	memoryTopicTriggerBytes = 10000
	memoryTopicHardBytes    = 12000
	memoryContextMaxTopics  = 3
)

// MemoryTopicCard is one coarse-grained, cross-session domain/project card
// stored under core/topics/<slug>.md. Unlike per-cwd project heads, topic cards
// group knowledge by semantic thread (e.g. capgate, dura, lab-sim,
// infra-ops) and declare which scopes and sibling topics they pair with
// so SessionStart only loads what is relevant to the current workspace.
type MemoryTopicCard struct {
	Slug           string   `json:"slug"`
	Title          string   `json:"title"`
	Path           string   `json:"path"`
	ReadKey        string   `json:"readKey"`
	ScopeKind      string   `json:"scopeKind,omitempty"`
	Scopes         []string `json:"scopes,omitempty"`
	Related        []string `json:"related,omitempty"`
	Always         bool     `json:"always,omitempty"`
	UpdatedAt      string   `json:"updatedAt,omitempty"`
	ArchivedAt     string   `json:"archivedAt,omitempty"`
	ArchivedReason string   `json:"archivedReason,omitempty"`
	MergedInto     string   `json:"mergedInto,omitempty"`
	Preview        string   `json:"preview,omitempty"`
	Body           string   `json:"body,omitempty"`
	Relation       string   `json:"relation,omitempty"`
}

// normalizeTopicSlug turns a model- or user-supplied topic identifier into a
// safe lowercase ASCII slug ([a-z0-9-], max 32 chars) suitable for filenames.
func normalizeTopicSlug(raw string) string {
	raw = strings.ToLower(strings.TrimSpace(raw))
	raw = strings.TrimPrefix(raw, "core/topics/")
	raw = strings.TrimPrefix(raw, "topics/")
	raw = strings.TrimSuffix(raw, ".md")
	var b strings.Builder
	prevDash := false
	for _, r := range raw {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
			prevDash = false
		case r == '-' || r == '_' || r == ' ' || r == '/' || r == '.':
			if b.Len() > 0 && !prevDash {
				b.WriteByte('-')
				prevDash = true
			}
		}
		if b.Len() >= 32 {
			break
		}
	}
	return strings.Trim(b.String(), "-")
}

// ListTopicCards reads all topic cards under core/topics/, sorted
// deterministically by slug so prompts and SessionStart prefixes stay stable.
func (e *MemoryEngine) ListTopicCards() ([]MemoryTopicCard, error) {
	entries, err := e.listCachedTopicCards()
	if err != nil {
		return nil, err
	}
	out := make([]MemoryTopicCard, len(entries))
	for i, entry := range entries {
		out[i] = cloneTopicCard(entry.card)
	}
	return out, nil
}

// listCachedTopicCards returns sorted topic card cache records (with
// precomputed lowercased title/body). Callers MUST treat returned records as
// read-only.
func (e *MemoryEngine) listCachedTopicCards() ([]*cachedTopicCard, error) {
	if e == nil || e.root == "" {
		return nil, nil
	}
	dir := filepath.Join(e.root, filepath.FromSlash(memoryTopicsDir))
	if e.files != nil {
		resolved, err := e.files.resolve(dir, false)
		if err != nil {
			return nil, err
		}
		dir = resolved
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []*cachedTopicCard{}, nil
		}
		return nil, err
	}
	live := make(map[string]struct{}, len(entries))
	out := make([]*cachedTopicCard, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".md") {
			continue
		}
		path := filepath.Join(dir, name)
		if entry.Type().IsRegular() {
			info, infoErr := entry.Info()
			if infoErr == nil && info.Mode().IsRegular() {
				stamp := stampFromFileInfo(info)
				live[name] = struct{}{}
				if cached, ok := e.recallCache.getTopic(name, stamp); ok {
					out = append(out, cached)
					continue
				}
				card, rErr := e.readTopicCardRegularAt(path, memoryTopicsDir, "topics/", info)
				if rErr != nil {
					continue
				}
				rec := &cachedTopicCard{
					stamp:      stamp,
					card:       card,
					lowerTitle: strings.ToLower(card.Title),
					lowerBody:  strings.ToLower(card.Body),
				}
				rec.approxSize = recallTopicApproxSize(rec)
				rec.bigrams.addText(rec.lowerTitle)
				rec.bigrams.addText(rec.lowerBody)
				e.recallCache.putTopic(name, rec)
				out = append(out, rec)
				continue
			}
		}
		card, err := e.readTopicCardFile(path)
		if err != nil {
			continue
		}
		rec := &cachedTopicCard{
			card:       card,
			lowerTitle: strings.ToLower(card.Title),
			lowerBody:  strings.ToLower(card.Body),
		}
		rec.bigrams.addText(rec.lowerTitle)
		rec.bigrams.addText(rec.lowerBody)
		out = append(out, rec)
	}
	e.recallCache.pruneTopics(live)
	sort.Slice(out, func(i, j int) bool {
		return out[i].card.Slug < out[j].card.Slug
	})
	return out, nil
}

func (e *MemoryEngine) readTopicCardRegularAt(path, relDir, readPrefix string, info os.FileInfo) (MemoryTopicCard, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return MemoryTopicCard{}, err
	}
	name := filepath.Base(path)
	fallbackSlug := normalizeTopicSlug(strings.TrimSuffix(name, ".md"))
	card := parseTopicCardMarkdown(string(data), fallbackSlug)
	if card.Slug == "" {
		return MemoryTopicCard{}, fmt.Errorf("无效主题卡文件名 %q", name)
	}
	card.Path = filepath.ToSlash(filepath.Join(relDir, name))
	card.ReadKey = readPrefix + name
	if card.UpdatedAt == "" && info != nil {
		card.UpdatedAt = info.ModTime().UTC().Format(time.RFC3339)
	}
	return card, nil
}

func (e *MemoryEngine) readTopicCardFile(path string) (MemoryTopicCard, error) {
	return e.readTopicCardFileAt(path, memoryTopicsDir, "topics/")
}

func (e *MemoryEngine) readTopicCardFileAt(path, relDir, readPrefix string) (MemoryTopicCard, error) {
	card, _, err := e.readTopicCardWithHashAt(path, relDir, readPrefix)
	return card, err
}

func (e *MemoryEngine) readTopicCardWithHashAt(path, relDir, readPrefix string) (MemoryTopicCard, string, error) {
	if e.files != nil {
		resolved, err := e.files.resolve(path, false)
		if err != nil {
			return MemoryTopicCard{}, "", err
		}
		path = resolved
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return MemoryTopicCard{}, "", err
	}
	name := filepath.Base(path)
	fallbackSlug := normalizeTopicSlug(strings.TrimSuffix(name, ".md"))
	card := parseTopicCardMarkdown(string(data), fallbackSlug)
	if card.Slug == "" {
		return MemoryTopicCard{}, "", fmt.Errorf("无效主题卡文件名 %q", name)
	}
	card.Path = filepath.ToSlash(filepath.Join(relDir, name))
	card.ReadKey = readPrefix + name
	if card.UpdatedAt == "" {
		if info, err := os.Stat(path); err == nil {
			card.UpdatedAt = info.ModTime().UTC().Format(time.RFC3339)
		}
	}
	return card, hashOf(data), nil
}

// ListArchivedTopicCards reads retired or merged topic cards under
// core/topics/archive/, sorted deterministically by ReadKey.
func (e *MemoryEngine) ListArchivedTopicCards() ([]MemoryTopicCard, error) {
	if e == nil || e.root == "" {
		return nil, nil
	}
	dir := filepath.Join(e.root, filepath.FromSlash(memoryTopicsArchiveDir))
	if e.files != nil {
		resolved, err := e.files.resolve(dir, false)
		if err != nil {
			return nil, err
		}
		dir = resolved
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []MemoryTopicCard{}, nil
		}
		return nil, err
	}
	var out []MemoryTopicCard
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".md") {
			continue
		}
		card, err := e.readTopicCardFileAt(filepath.Join(dir, entry.Name()), memoryTopicsArchiveDir, "topics/archive/")
		if err != nil {
			continue
		}
		out = append(out, card)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ReadKey < out[j].ReadKey
	})
	return out, nil
}

func parseTopicCardMarkdown(raw, fallbackSlug string) MemoryTopicCard {
	card := MemoryTopicCard{Slug: normalizeTopicSlug(fallbackSlug)}
	front, body, ok := splitFrontmatter(raw)
	if !ok {
		body = raw
	} else {
		var listKey string
		for _, rawLine := range strings.Split(front, "\n") {
			trimmed := strings.TrimSpace(rawLine)
			if trimmed == "" || strings.HasPrefix(trimmed, "#") {
				continue
			}
			if strings.HasPrefix(trimmed, "- ") && listKey != "" {
				appendTopicFrontmatterList(&card, listKey, unquoteFrontmatterScalar(strings.TrimPrefix(trimmed, "- ")))
				continue
			}
			listKey = ""
			key, value, found := strings.Cut(trimmed, ":")
			if !found {
				continue
			}
			key = strings.TrimSpace(key)
			value = strings.TrimSpace(value)
			switch key {
			case "topic", "slug":
				if s := normalizeTopicSlug(unquoteFrontmatterScalar(value)); s != "" {
					card.Slug = s
				}
			case "title":
				card.Title = unquoteFrontmatterScalar(value)
			case "scope_kind":
				card.ScopeKind = normalizeScopeKind(unquoteFrontmatterScalar(value))
			case "updated_at":
				card.UpdatedAt = unquoteFrontmatterScalar(value)
			case "archived_at":
				card.ArchivedAt = unquoteFrontmatterScalar(value)
			case "archived_reason":
				card.ArchivedReason = unquoteFrontmatterScalar(value)
			case "merged_into":
				card.MergedInto = normalizeTopicSlug(unquoteFrontmatterScalar(value))
			case "always":
				v := strings.ToLower(unquoteFrontmatterScalar(value))
				card.Always = v == "true" || v == "yes" || v == "1"
			case "scopes", "related":
				if value == "" || value == "[]" {
					listKey = key
					continue
				}
				for _, part := range parseInlineYAMLList(value) {
					appendTopicFrontmatterList(&card, key, part)
				}
			}
		}
	}
	card.Body = strings.TrimSpace(body)
	if card.Title == "" {
		for _, line := range strings.Split(card.Body, "\n") {
			trimmed := strings.TrimSpace(line)
			if strings.HasPrefix(trimmed, "# ") {
				card.Title = strings.TrimSpace(strings.TrimPrefix(trimmed, "# "))
				break
			}
		}
	}
	if card.Title == "" {
		card.Title = card.Slug
	}
	for _, line := range strings.Split(card.Body, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") || strings.HasPrefix(trimmed, "<!--") {
			continue
		}
		card.Preview = truncateBytes(strings.TrimPrefix(trimmed, "- "), 220)
		break
	}
	return card
}

func parseInlineYAMLList(raw string) []string {
	cleaned := strings.TrimSpace(raw)
	cleaned = strings.TrimPrefix(cleaned, "[")
	cleaned = strings.TrimSuffix(cleaned, "]")
	if strings.TrimSpace(cleaned) == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(cleaned, ",") {
		item := strings.TrimSpace(strings.Trim(strings.TrimSpace(part), `"'`))
		if item != "" {
			out = append(out, item)
		}
	}
	return out
}

func appendTopicFrontmatterList(card *MemoryTopicCard, key, item string) {
	item = strings.TrimSpace(item)
	if item == "" {
		return
	}
	switch key {
	case "scopes":
		if !slices.Contains(card.Scopes, item) {
			card.Scopes = append(card.Scopes, item)
		}
	case "related":
		slug := normalizeTopicSlug(item)
		if slug != "" && slug != card.Slug && !slices.Contains(card.Related, slug) {
			card.Related = append(card.Related, slug)
		}
	}
}

func formatTopicCardMarkdown(card MemoryTopicCard) string {
	var b strings.Builder
	b.WriteString("---\n")
	fmt.Fprintf(&b, "topic: %s\n", card.Slug)
	fmt.Fprintf(&b, "title: %s\n", yamlScalar(card.Title))
	if kind := normalizeScopeKind(card.ScopeKind); kind != "" {
		fmt.Fprintf(&b, "scope_kind: %s\n", kind)
	}
	if len(card.Scopes) > 0 {
		b.WriteString("scopes:\n")
		for _, s := range card.Scopes {
			fmt.Fprintf(&b, "  - %s\n", yamlScalar(s))
		}
	} else {
		b.WriteString("scopes: []\n")
	}
	if len(card.Related) > 0 {
		b.WriteString("related:\n")
		for _, r := range card.Related {
			fmt.Fprintf(&b, "  - %s\n", r)
		}
	} else {
		b.WriteString("related: []\n")
	}
	if card.Always {
		b.WriteString("always: true\n")
	}
	if card.UpdatedAt != "" {
		fmt.Fprintf(&b, "updated_at: %q\n", card.UpdatedAt)
	}
	if card.ArchivedAt != "" {
		fmt.Fprintf(&b, "archived_at: %q\n", card.ArchivedAt)
	}
	if card.ArchivedReason != "" {
		fmt.Fprintf(&b, "archived_reason: %s\n", yamlScalar(card.ArchivedReason))
	}
	if card.MergedInto != "" {
		fmt.Fprintf(&b, "merged_into: %s\n", card.MergedInto)
	}
	b.WriteString("---\n\n")
	body := strings.TrimSpace(card.Body)
	if body != "" && !strings.HasPrefix(body, "# ") {
		b.WriteString("# " + card.Title + "\n\n")
	}
	b.WriteString(body)
	b.WriteString("\n")
	return b.String()
}

func (e *MemoryEngine) writeTopicCard(card MemoryTopicCard) (string, error) {
	if n := len(strings.TrimSpace(card.Body)); n > memoryTopicHardBytes {
		return "", fmt.Errorf("主题卡 %s 正文为 %d UTF-8 字节，超出硬上限 %d 字节（拒绝写入）", normalizeTopicSlug(card.Slug), n, memoryTopicHardBytes)
	}
	return e.writeTopicCardAt(card, memoryTopicsDir, "")
}

// writeTopicCardIfChanged writes a topic card through the SHA-256 no-op diff
// path used by Stage 2 commits so byte-identical cards are not rewritten.
func (e *MemoryEngine) writeTopicCardIfChanged(ctx context.Context, card MemoryTopicCard) (string, bool, error) {
	if n := len(strings.TrimSpace(card.Body)); n > memoryTopicHardBytes {
		return "", false, fmt.Errorf("主题卡 %s 正文为 %d UTF-8 字节，超出硬上限 %d 字节（拒绝写入）", normalizeTopicSlug(card.Slug), n, memoryTopicHardBytes)
	}
	slug := normalizeTopicSlug(card.Slug)
	if slug == "" {
		return "", false, errors.New("主题卡缺少合法 slug")
	}
	card.Slug = slug
	if strings.TrimSpace(card.Title) == "" {
		card.Title = slug
	}
	fileName := slug + ".md"
	rel := filepath.ToSlash(filepath.Join(memoryTopicsDir, fileName))
	content := formatTopicCardMarkdown(card)
	written, err := e.files.WriteScopedMarkdownIfChanged(ctx, e.root, memoryTopicsDir, fileName, content, "dura")
	if err != nil {
		return "", false, err
	}
	return rel, written, nil
}

// topicCardSemanticallyEqual reports whether two cards carry the same durable
// content, ignoring UpdatedAt timestamp jitter.
func topicCardSemanticallyEqual(a, b MemoryTopicCard) bool {
	return a.Title == b.Title &&
		normalizeScopeKind(a.ScopeKind) == normalizeScopeKind(b.ScopeKind) &&
		slices.Equal(a.Scopes, b.Scopes) &&
		slices.Equal(a.Related, b.Related) &&
		a.Always == b.Always &&
		strings.TrimSpace(a.Body) == strings.TrimSpace(b.Body) &&
		a.ArchivedAt == b.ArchivedAt &&
		a.ArchivedReason == b.ArchivedReason &&
		a.MergedInto == b.MergedInto
}

func (e *MemoryEngine) writeTopicCardAt(card MemoryTopicCard, relDir, fileName string) (string, error) {
	slug := normalizeTopicSlug(card.Slug)
	if slug == "" {
		return "", errors.New("主题卡缺少合法 slug")
	}
	card.Slug = slug
	if strings.TrimSpace(card.Title) == "" {
		card.Title = slug
	}
	if fileName == "" {
		fileName = slug + ".md"
	}
	rel := filepath.ToSlash(filepath.Join(relDir, fileName))
	content := formatTopicCardMarkdown(card)
	if err := e.files.WriteScopedMarkdown(e.root, relDir, fileName, content, "dura"); err != nil {
		return "", err
	}
	return rel, nil
}

// acquireTopicLifecycleLock serializes topic card lifecycle commits both
// in-process (topicMu) and across processes (flock on core/topics/.lifecycle.lock),
// honoring ctx cancellation while waiting on either lock.
func (e *MemoryEngine) acquireTopicLifecycleLock(ctx context.Context) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for !e.topicMu.TryLock() {
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	dir, err := resolveNoSymlinkDir(e.root, memoryTopicsDir)
	if err != nil {
		e.topicMu.Unlock()
		return nil, err
	}
	if e.files != nil {
		if _, err := e.files.resolve(dir, false); err != nil {
			e.topicMu.Unlock()
			return nil, err
		}
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		e.topicMu.Unlock()
		return nil, err
	}
	lockPath := filepath.Join(dir, ".lifecycle.lock")
	if info, statErr := os.Lstat(lockPath); statErr == nil && info.Mode()&os.ModeSymlink != 0 {
		e.topicMu.Unlock()
		return nil, errSymlinkPath
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		e.topicMu.Unlock()
		return nil, err
	}
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) && !errors.Is(err, syscall.EINTR) {
			closeErr := f.Close()
			e.topicMu.Unlock()
			return nil, errors.Join(err, closeErr)
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			closeErr := f.Close()
			e.topicMu.Unlock()
			return nil, errors.Join(ctx.Err(), closeErr)
		case <-timer.C:
		}
	}
	return func() {
		unlockErr := syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		closeErr := f.Close()
		e.topicMu.Unlock()
		if err := errors.Join(unlockErr, closeErr); err != nil {
			slog.WarnContext(ctx, "释放主题卡锁失败", "path", lockPath, "error", err)
		}
	}, nil
}

// stage2Snapshot holds the summary text/hash and complete active topic card
// set/hashes sampled under a single short topic-lifecycle lock so Stage 2
// commits can verify neither the summary nor any active card (including newly
// created cards) changed concurrently during LLM compilation.
type stage2Snapshot struct {
	SummaryContent string
	SummaryHash    string
	ActiveCards    []MemoryTopicCard
	TopicHashes    map[string]string
}

func (e *MemoryEngine) readSummaryRawAndHash(ctx context.Context) (string, string, error) {
	if err := ctx.Err(); err != nil {
		return "", "", err
	}
	if e == nil || e.root == "" {
		return "", "", nil
	}
	abs := filepath.Join(e.root, filepath.FromSlash(memorySummaryFile))
	readPath := abs
	if e.files != nil {
		resolved, err := e.files.resolve(abs, false)
		if err != nil {
			return "", "", err
		}
		readPath = resolved
	}
	data, err := os.ReadFile(readPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", "", nil
		}
		return "", "", err
	}
	return string(data), hashOf(data), nil
}

func (e *MemoryEngine) listActiveTopicCardsWithHashes(ctx context.Context) ([]MemoryTopicCard, map[string]string, error) {
	hashes := make(map[string]string)
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if e == nil || e.root == "" {
		return nil, hashes, nil
	}
	dir := filepath.Join(e.root, filepath.FromSlash(memoryTopicsDir))
	if e.files != nil {
		resolved, err := e.files.resolve(dir, false)
		if err != nil {
			return nil, nil, err
		}
		dir = resolved
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []MemoryTopicCard{}, hashes, nil
		}
		return nil, nil, err
	}
	var out []MemoryTopicCard
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".md") {
			continue
		}
		path, err := e.files.VerifyScopedRegularFile(e.root, memoryTopicsDir, entry.Name())
		if err != nil {
			return nil, nil, err
		}
		card, sum, err := e.readTopicCardWithHashAt(path, memoryTopicsDir, "topics/")
		if err != nil {
			return nil, nil, err
		}
		fileSlug := normalizeTopicSlug(strings.TrimSuffix(entry.Name(), ".md"))
		if fileSlug == "" {
			fileSlug = card.Slug
		}
		hashes[fileSlug] = sum
		out = append(out, card)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Slug < out[j].Slug
	})
	return out, hashes, nil
}

func (e *MemoryEngine) snapshotStage2State(ctx context.Context) (stage2Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return stage2Snapshot{}, err
	}
	unlock, err := e.acquireTopicLifecycleLock(ctx)
	if err != nil {
		return stage2Snapshot{}, err
	}
	defer unlock()

	summaryRaw, summaryHash, err := e.readSummaryRawAndHash(ctx)
	if err != nil {
		return stage2Snapshot{}, err
	}
	cards, hashes, err := e.listActiveTopicCardsWithHashes(ctx)
	if err != nil {
		return stage2Snapshot{}, err
	}
	return stage2Snapshot{
		SummaryContent: strings.TrimSpace(truncateBytes(strings.TrimSpace(summaryRaw), memorySummaryReadMaxBytes*2)),
		SummaryHash:    summaryHash,
		ActiveCards:    cards,
		TopicHashes:    hashes,
	}, nil
}

// verifyStage2Snapshot must be called while holding acquireTopicLifecycleLock.
// It checks the summary hash, the complete active slug set (catching both
// removals and concurrent new cards), and every active card's content hash.
func (e *MemoryEngine) verifyStage2Snapshot(ctx context.Context, snap stage2Snapshot) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, curSummaryHash, err := e.readSummaryRawAndHash(ctx)
	if err != nil {
		return err
	}
	if curSummaryHash != snap.SummaryHash {
		return fmt.Errorf("%w：全局总览 %s", errTopicConcurrentConflict, memorySummaryFile)
	}
	_, curHashes, err := e.listActiveTopicCardsWithHashes(ctx)
	if err != nil {
		return err
	}
	for slug, want := range snap.TopicHashes {
		got, ok := curHashes[slug]
		if !ok {
			return fmt.Errorf("%w：主题卡 %s 已被移除", errTopicConcurrentConflict, slug)
		}
		if got != want {
			return fmt.Errorf("%w：主题卡 %s", errTopicConcurrentConflict, slug)
		}
	}
	for slug := range curHashes {
		if _, existed := snap.TopicHashes[slug]; !existed {
			return fmt.Errorf("%w：检测到并发新建主题卡 %s", errTopicConcurrentConflict, slug)
		}
	}
	return nil
}

func (e *MemoryEngine) verifyActiveTopicSnapshots(snaps map[string]string) error {
	for slug, want := range snaps {
		path, err := e.files.VerifyScopedRegularFile(e.root, memoryTopicsDir, slug+".md")
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				if want != "" {
					return fmt.Errorf("%w：主题卡 %s 已被移除", errTopicConcurrentConflict, slug)
				}
				continue
			}
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if hashOf(data) != want {
			return fmt.Errorf("%w：主题卡 %s", errTopicConcurrentConflict, slug)
		}
	}
	return nil
}

// selectNewestArchivedCard picks the newest archived version of slug by
// archived_at timestamp first, breaking ties by filename stem (without ".md")
// so timestamped versions like foo-20261202-180000.md sort after foo.md.
func selectNewestArchivedCard(archived []MemoryTopicCard, slug string) *MemoryTopicCard {
	slug = normalizeTopicSlug(slug)
	var best *MemoryTopicCard
	for i := range archived {
		c := archived[i]
		if c.Slug != slug {
			continue
		}
		if best == nil || isArchivedCardNewer(c, *best) {
			cp := c
			best = &cp
		}
	}
	return best
}

func isArchivedCardNewer(a, b MemoryTopicCard) bool {
	ta := parseSessionTime(a.ArchivedAt)
	tb := parseSessionTime(b.ArchivedAt)
	if !ta.IsZero() && tb.IsZero() {
		return true
	}
	if ta.IsZero() && !tb.IsZero() {
		return false
	}
	if !ta.Equal(tb) {
		return ta.After(tb)
	}
	stemA := strings.TrimSuffix(a.ReadKey, ".md")
	stemB := strings.TrimSuffix(b.ReadKey, ".md")
	return stemA > stemB
}

// ArchiveTopicCard moves an active topic card out of core/topics/ into
// core/topics/archive/ without deleting its content or touching append-only
// memories (summaries/, daily/, SQLite). Both source and destination are
// verified to be direct regular files inside their respective non-symlinked
// directories. When force is false, cards marked always: true are protected.
func (e *MemoryEngine) ArchiveTopicCard(slug, reason, mergedInto string, force bool, now time.Time) (MemoryTopicCard, error) {
	slug = normalizeTopicSlug(slug)
	if slug == "" {
		return MemoryTopicCard{}, errors.New("归档主题卡需要合法 slug")
	}
	activeName := slug + ".md"
	activeVerified, err := e.files.VerifyScopedRegularFile(e.root, memoryTopicsDir, activeName)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return MemoryTopicCard{}, fmt.Errorf("%w：主题卡 %s", errMemoryMissing, slug)
		}
		return MemoryTopicCard{}, err
	}
	card, err := e.readTopicCardFile(activeVerified)
	if err != nil {
		return MemoryTopicCard{}, err
	}
	if card.Always && !force {
		return MemoryTopicCard{}, fmt.Errorf("主题卡 %s 标记为 always: true，禁止自动归档（需显式 --force）", slug)
	}
	if now.IsZero() {
		now = e.now()
	}
	card.ArchivedAt = now.UTC().Format(time.RFC3339)
	card.ArchivedReason = oneLineText(reason)
	if target := normalizeTopicSlug(mergedInto); target != "" && target != slug {
		card.MergedInto = target
	}

	archiveDir, err := resolveNoSymlinkDir(e.root, memoryTopicsArchiveDir)
	if err != nil {
		return MemoryTopicCard{}, err
	}
	if e.files != nil {
		if _, err := e.files.resolve(archiveDir, false); err != nil {
			return MemoryTopicCard{}, err
		}
	}
	archiveName, err := chooseUniqueArchiveName(archiveDir, slug, now)
	if err != nil {
		return MemoryTopicCard{}, err
	}
	archiveRel, err := e.writeTopicCardAt(card, memoryTopicsArchiveDir, archiveName)
	if err != nil {
		return MemoryTopicCard{}, err
	}
	if err := e.files.RemoveScopedRegularFile(e.root, memoryTopicsDir, activeName); err != nil {
		return MemoryTopicCard{}, err
	}
	card.Path = archiveRel
	card.ReadKey = "topics/archive/" + archiveName
	return card, nil
}

func chooseUniqueArchiveName(archiveDir, slug string, now time.Time) (string, error) {
	candidates := []string{
		slug + ".md",
		fmt.Sprintf("%s-%s.md", slug, now.UTC().Format("20060102-150405")),
	}
	for n := 2; n <= 99; n++ {
		candidates = append(candidates, fmt.Sprintf("%s-%s-%d.md", slug, now.UTC().Format("20060102-150405"), n))
	}
	for _, name := range candidates {
		_, err := os.Lstat(filepath.Join(archiveDir, name))
		if errors.Is(err, os.ErrNotExist) {
			return name, nil
		}
		if err != nil {
			return "", err
		}
	}
	return "", fmt.Errorf("归档文件名冲突过多：%s", slug)
}

// RestoreTopicCard moves the newest archived topic card back into core/topics/
// as long as an active slot is free and no active card with the same slug exists.
func (e *MemoryEngine) RestoreTopicCard(slug string, now time.Time) (MemoryTopicCard, error) {
	slug = normalizeTopicSlug(slug)
	if slug == "" {
		return MemoryTopicCard{}, errors.New("恢复主题卡需要合法 slug")
	}
	active, err := e.ListTopicCards()
	if err != nil {
		return MemoryTopicCard{}, err
	}
	for _, c := range active {
		if c.Slug == slug {
			return MemoryTopicCard{}, fmt.Errorf("活跃主题卡 %s 已存在，无法重复恢复", slug)
		}
	}
	if len(active) >= memoryMaxTopics {
		return MemoryTopicCard{}, fmt.Errorf("活跃主题卡已满（%d/%d），请先归档或合并一张卡再恢复", len(active), memoryMaxTopics)
	}
	archiveDir, err := resolveNoSymlinkDir(e.root, memoryTopicsArchiveDir)
	if err != nil {
		return MemoryTopicCard{}, err
	}
	if entries, readErr := os.ReadDir(archiveDir); readErr == nil {
		for _, entry := range entries {
			base := entry.Name()
			if base != slug+".md" && !strings.HasPrefix(base, slug+"-") {
				continue
			}
			if !strings.HasSuffix(base, ".md") {
				continue
			}
			if info, lErr := os.Lstat(filepath.Join(archiveDir, base)); lErr == nil && info.Mode()&os.ModeSymlink != 0 {
				return MemoryTopicCard{}, errSymlinkPath
			}
		}
	} else if !errors.Is(readErr, os.ErrNotExist) {
		return MemoryTopicCard{}, readErr
	}
	archived, err := e.ListArchivedTopicCards()
	if err != nil {
		return MemoryTopicCard{}, err
	}
	match := selectNewestArchivedCard(archived, slug)
	if match == nil {
		return MemoryTopicCard{}, fmt.Errorf("%w：归档主题卡 %s", errMemoryMissing, slug)
	}
	archiveFileName := filepath.Base(filepath.FromSlash(match.Path))
	if _, err := e.files.VerifyScopedRegularFile(e.root, memoryTopicsArchiveDir, archiveFileName); err != nil {
		return MemoryTopicCard{}, err
	}
	if now.IsZero() {
		now = e.now()
	}
	restored := *match
	restored.ArchivedAt = ""
	restored.ArchivedReason = ""
	restored.MergedInto = ""
	restored.UpdatedAt = now.UTC().Format(time.RFC3339)
	rel, err := e.writeTopicCard(restored)
	if err != nil {
		return MemoryTopicCard{}, err
	}
	if err := e.files.RemoveScopedRegularFile(e.root, memoryTopicsArchiveDir, archiveFileName); err != nil {
		return MemoryTopicCard{}, err
	}
	restored.Path = rel
	restored.ReadKey = "topics/" + slug + ".md"
	return restored, nil
}

// rewriteTopicRelatedLinks updates remaining active topic cards so any related
// edge pointing to an archived slug is remapped (on merge) or dropped (on retire).
func (e *MemoryEngine) rewriteTopicRelatedLinks(remap map[string]string) error {
	if len(remap) == 0 {
		return nil
	}
	active, err := e.ListTopicCards()
	if err != nil {
		return err
	}
	if len(active) == 0 {
		return nil
	}
	allowed := make(map[string]bool, len(active))
	for _, c := range active {
		allowed[c.Slug] = true
	}
	for _, card := range active {
		if len(card.Related) == 0 {
			continue
		}
		changed := false
		next := make([]string, 0, len(card.Related))
		for _, rel := range card.Related {
			if replacement, hit := remap[rel]; hit {
				changed = true
				if replacement != "" && replacement != card.Slug && allowed[replacement] && !slices.Contains(next, replacement) {
					next = append(next, replacement)
				}
				continue
			}
			if allowed[rel] && !slices.Contains(next, rel) {
				next = append(next, rel)
			} else {
				changed = true
			}
		}
		if changed {
			card.Related = next
			if _, err := e.writeTopicCard(card); err != nil {
				return err
			}
		}
	}
	return nil
}

// SelectAlwaysTopicCards returns active topic cards explicitly marked
// always: true, independently of primary/related scope ranking and caps.
func (e *MemoryEngine) SelectAlwaysTopicCards(limit int) ([]MemoryTopicCard, error) {
	if limit <= 0 {
		limit = memoryContextMaxTopics
	}
	all, err := e.ListTopicCards()
	if err != nil || len(all) == 0 {
		return nil, err
	}
	var out []MemoryTopicCard
	for _, card := range all {
		if !card.Always {
			continue
		}
		c := card
		c.Relation = "always"
		out = append(out, c)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

func normalizeScopeKind(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "project":
		return "project"
	case "personal":
		return "personal"
	case "domain":
		return "domain"
	default:
		return ""
	}
}

// effectiveScopeKind resolves a card's isolation class. Legacy cards without
// an explicit scope_kind are inferred from their scopes/always flag so old
// topic cards keep working without migration.
func effectiveScopeKind(card MemoryTopicCard) string {
	if kind := normalizeScopeKind(card.ScopeKind); kind != "" {
		return kind
	}
	for _, scope := range card.Scopes {
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(scope)), "project:") {
			return "project"
		}
	}
	if card.Always {
		return "domain"
	}
	return "domain"
}

// isIsolatedProjectWorkspace reports whether scope is a pure coding project
// workspace: a project scope with no personal card explicitly matching it.
func isIsolatedProjectWorkspace(scope, cwd string, cards []MemoryTopicCard) bool {
	if !strings.HasPrefix(strings.ToLower(strings.TrimSpace(scope)), "project:") {
		return false
	}
	for _, card := range cards {
		if effectiveScopeKind(card) == "personal" && topicMatchesScope(card, scope, cwd) {
			return false
		}
	}
	return true
}

// filterContextTopicCards enforces orthogonal scope isolation inside pure
// coding project workspaces:
//   - cards explicitly matching the workspace scope/cwd are kept;
//   - domain cards are kept (cross-project conventions/tooling);
//   - project cards explicitly listed in `related` of a workspace-matching card
//     are kept (e.g., dura <-> gateway/control);
//   - non-personal always:true cards are kept;
//   - unrelated personal and unrelated project cards are filtered out.
func filterContextTopicCards(cards, all []MemoryTopicCard, scope, cwd string) []MemoryTopicCard {
	if len(cards) == 0 {
		return cards
	}
	isolated := isIsolatedProjectWorkspace(scope, cwd, all)
	if !isolated {
		return cards
	}
	primaryRelated := make(map[string]bool)
	for _, card := range all {
		if !topicMatchesScope(card, scope, cwd) {
			continue
		}
		for _, rel := range card.Related {
			if slug := normalizeTopicSlug(rel); slug != "" {
				primaryRelated[slug] = true
			}
		}
	}
	out := make([]MemoryTopicCard, 0, len(cards))
	for _, card := range cards {
		if topicMatchesScope(card, scope, cwd) {
			out = append(out, card)
			continue
		}
		kind := effectiveScopeKind(card)
		if kind == "personal" {
			continue
		}
		if kind == "domain" || card.Always || primaryRelated[card.Slug] {
			out = append(out, card)
		}
	}
	return out
}

// topicMatchesScope reports whether a topic card belongs to the current
// session's scope/cwd. "global" only matches when the session itself is global,
// preventing global cards from crowding every project workspace unless marked
// always: true.
func topicMatchesScope(card MemoryTopicCard, scope, cwd string) bool {
	normScope := strings.ToLower(strings.TrimSpace(scope))
	normCwd := strings.ToLower(filepath.ToSlash(strings.TrimSpace(cwd)))
	scopeSegs := pathSegments(strings.TrimPrefix(strings.TrimPrefix(normScope, "project:dir:"), "project:"))
	cwdSegs := pathSegments(normCwd)
	for _, raw := range card.Scopes {
		pat := strings.ToLower(filepath.ToSlash(strings.TrimSpace(raw)))
		if pat == "" {
			continue
		}
		if pat == memoryGlobalScope {
			if normScope == memoryGlobalScope {
				return true
			}
			continue
		}
		if normScope != "" && normScope == pat {
			return true
		}
		cleanPat := strings.TrimPrefix(strings.TrimPrefix(pat, "project:dir:"), "project:")
		cleanPat = strings.Trim(cleanPat, "/")
		if cleanPat == "" {
			continue
		}
		if strings.Contains(cleanPat, "/") {
			if segmentSubsequence(scopeSegs, pathSegments(cleanPat)) || segmentSubsequence(cwdSegs, pathSegments(cleanPat)) {
				return true
			}
			continue
		}
		if len(cleanPat) >= 3 && (slices.Contains(scopeSegs, cleanPat) || slices.Contains(cwdSegs, cleanPat)) {
			return true
		}
	}
	return false
}

func pathSegments(p string) []string {
	var out []string
	for _, seg := range strings.Split(strings.ToLower(filepath.ToSlash(p)), "/") {
		seg = strings.TrimSpace(seg)
		if seg != "" {
			out = append(out, seg)
		}
	}
	return out
}

func segmentSubsequence(haystack, needle []string) bool {
	if len(needle) == 0 || len(needle) > len(haystack) {
		return false
	}
	for i := 0; i <= len(haystack)-len(needle); i++ {
		if slices.Equal(haystack[i:i+len(needle)], needle) {
			return true
		}
	}
	return false
}

// SelectContextTopics picks the bounded, deterministically ordered set of topic
// cards relevant to (scope, cwd). Primary matches come first, followed by
// explicitly declared related cards (e.g. dura <-> capgate), then any card
// explicitly marked always: true. Cards are sorted by slug within each tier so
// SessionStart prompt prefixes stay cache-stable across turns.
func (e *MemoryEngine) SelectContextTopics(scope, cwd string, limit int) ([]MemoryTopicCard, error) {
	selected, _, err := e.SelectContextTopicsWithMeta(scope, cwd, limit)
	return selected, err
}

// SelectContextTopicsWithMeta also returns primaryCount (the raw number of
// active cards whose scopes matched (scope, cwd)) so SessionStart can tell an
// unambiguous single-repo workspace apart from a multi-topic vault
// or a generic global directory.
func (e *MemoryEngine) SelectContextTopicsWithMeta(scope, cwd string, limit int) ([]MemoryTopicCard, int, error) {
	if limit <= 0 {
		limit = memoryContextMaxTopics
	}
	all, err := e.ListTopicCards()
	if err != nil || len(all) == 0 {
		return nil, 0, err
	}
	allForWorkspace := all
	all = filterContextTopicCards(all, allForWorkspace, scope, cwd)
	bySlug := make(map[string]MemoryTopicCard, len(all))
	for _, card := range all {
		bySlug[card.Slug] = card
	}

	var primary []MemoryTopicCard
	for _, card := range all {
		if topicMatchesScope(card, scope, cwd) {
			c := card
			c.Relation = "primary"
			primary = append(primary, c)
		}
	}
	primaryCount := len(primary)
	if len(primary) > 2 {
		// If more than 2 cards match one directory (e.g. a general vault),
		// pick the 2 most recently updated, then re-sort by slug for prefix
		// stability.
		sort.Slice(primary, func(i, j int) bool {
			if primary[i].UpdatedAt != primary[j].UpdatedAt {
				return primary[i].UpdatedAt > primary[j].UpdatedAt
			}
			return primary[i].Slug < primary[j].Slug
		})
		primary = primary[:2]
		sort.Slice(primary, func(i, j int) bool { return primary[i].Slug < primary[j].Slug })
	}

	selected := make([]MemoryTopicCard, 0, limit)
	seen := make(map[string]bool, limit)
	for _, card := range primary {
		if len(selected) >= limit {
			break
		}
		seen[card.Slug] = true
		selected = append(selected, card)
	}

	// Related cards only expand from project/workspace primaries, never from
	// generic global sessions. Keep the declared priority order from primary
	// cards so tight SessionStart budgets admit the highest-priority sibling
	// first while remaining deterministic for prompt prefix caching.
	if scope != memoryGlobalScope && len(selected) < limit {
		remaining := limit - len(selected)
		var related []MemoryTopicCard
		for _, p := range primary {
			for _, relSlug := range p.Related {
				if len(related) >= remaining {
					break
				}
				if seen[relSlug] {
					continue
				}
				target, ok := bySlug[relSlug]
				if !ok {
					continue
				}
				seen[relSlug] = true
				target.Relation = "related"
				related = append(related, target)
			}
			if len(related) >= remaining {
				break
			}
		}
		selected = append(selected, related...)
	}

	if len(selected) < limit {
		for _, card := range all {
			if len(selected) >= limit {
				break
			}
			if !card.Always || seen[card.Slug] {
				continue
			}
			seen[card.Slug] = true
			c := card
			c.Relation = "always"
			selected = append(selected, c)
		}
	}
	return selected, primaryCount, nil
}

// formatTopicsCatalog renders a compact directory of existing topic cards for
// Stage 1 / Stage 2 prompts so the model reuses existing buckets instead of
// spawning fragmented tags.
func formatTopicsCatalog(cards []MemoryTopicCard) string {
	if len(cards) == 0 {
		return "（当前暂无主题卡）"
	}
	var b strings.Builder
	for _, c := range cards {
		fmt.Fprintf(&b, "- slug=%s title=%s scope_kind=%s", c.Slug, oneLineText(c.Title), effectiveScopeKind(c))
		if len(c.Scopes) > 0 {
			fmt.Fprintf(&b, " scopes=[%s]", strings.Join(c.Scopes, ", "))
		}
		if len(c.Related) > 0 {
			fmt.Fprintf(&b, " related=[%s]", strings.Join(c.Related, ", "))
		}
		if c.Always {
			b.WriteString(" always=true")
		}
		if c.Preview != "" {
			fmt.Fprintf(&b, " — %s", truncateBytes(oneLineText(c.Preview), 120))
		}
		b.WriteByte('\n')
	}
	return strings.TrimSpace(b.String())
}

func formatTopicsIndexWithArchive(cards, archived []MemoryTopicCard) string {
	if len(cards) == 0 && len(archived) == 0 {
		return "# 主题卡索引\n\n（当前暂无主题卡）\n"
	}
	var b strings.Builder
	b.WriteString("# 主题卡索引\n\n")
	if len(cards) == 0 {
		b.WriteString("（当前无活跃主题卡）\n")
	}
	for _, c := range cards {
		fmt.Fprintf(&b, "- **%s** (`%s`)", c.Title, c.ReadKey)
		if len(c.Scopes) > 0 {
			fmt.Fprintf(&b, " · scopes: %s", strings.Join(c.Scopes, ", "))
		}
		if len(c.Related) > 0 {
			fmt.Fprintf(&b, " · related: %s", strings.Join(c.Related, ", "))
		}
		if c.Preview != "" {
			fmt.Fprintf(&b, " — %s", c.Preview)
		}
		b.WriteByte('\n')
	}
	if len(archived) > 0 {
		b.WriteString("\n## 已归档主题卡（可随时用 memory_recall 的 target 参数读取或恢复）\n\n")
		for _, c := range archived {
			fmt.Fprintf(&b, "- **%s** (`%s`)", c.Title, c.ReadKey)
			if c.MergedInto != "" {
				fmt.Fprintf(&b, " · merged_into: %s", c.MergedInto)
			}
			if c.ArchivedReason != "" {
				fmt.Fprintf(&b, " · %s", c.ArchivedReason)
			}
			b.WriteByte('\n')
		}
	}
	return b.String()
}

// primaryScopeOfTopic picks a concrete non-global scope from a topic card, if
// any, so Stage 1 can route a misplaced-cwd lesson to its true home instead of
// polluting whichever folder the user happened to chat in.
func primaryScopeOfTopic(cards []MemoryTopicCard, slug string) string {
	slug = normalizeTopicSlug(slug)
	if slug == "" {
		return ""
	}
	for _, c := range cards {
		if c.Slug != slug {
			continue
		}
		for _, s := range c.Scopes {
			s = strings.TrimSpace(s)
			if s != "" && s != memoryGlobalScope && strings.HasPrefix(s, "project:") {
				return s
			}
		}
	}
	return ""
}

// resolveTopicCardsMap builds a lookup map keyed by normalized slug.
func topicCardsBySlug(cards []MemoryTopicCard) map[string]MemoryTopicCard {
	m := make(map[string]MemoryTopicCard, len(cards))
	for _, c := range cards {
		m[c.Slug] = c
	}
	return m
}

func cleanTopicScopes(in []string) []string {
	var out []string
	for _, raw := range in {
		s := strings.TrimSpace(raw)
		if s == "" || slices.Contains(out, s) {
			continue
		}
		out = append(out, s)
		if len(out) >= 6 {
			break
		}
	}
	return out
}

func cleanTopicRelated(selfSlug string, in []string, allowed map[string]bool) []string {
	var out []string
	for _, raw := range in {
		slug := normalizeTopicSlug(raw)
		if slug == "" || slug == selfSlug || slices.Contains(out, slug) {
			continue
		}
		if allowed != nil && !allowed[slug] {
			continue
		}
		out = append(out, slug)
		if len(out) >= 4 {
			break
		}
	}
	return out
}

func yamlScalar(value string) string {
	value = oneLineText(value)
	if value == "" {
		return "\"\""
	}
	if strings.ContainsAny(value, ":#\"'\n{}[]&*!|>%@`") {
		data, err := json.Marshal(value)
		if err == nil {
			return string(data)
		}
	}
	return value
}

func splitFrontmatter(text string) (string, string, bool) {
	trimmed := strings.TrimLeft(text, "\n")
	if !strings.HasPrefix(trimmed, "---\n") {
		return "", text, false
	}
	rest := strings.TrimPrefix(trimmed, "---\n")
	end := strings.Index(rest, "\n---")
	if end < 0 {
		return "", text, false
	}
	front := rest[:end]
	body := strings.TrimPrefix(rest[end+4:], "\n")
	return front, body, true
}

func unquoteFrontmatterScalar(raw string) string {
	return strings.TrimSpace(strings.Trim(strings.TrimSpace(raw), `"'`))
}

func walkFrontmatterKV(front string, visit func(key, value string)) {
	for _, line := range strings.Split(front, "\n") {
		key, value, found := strings.Cut(line, ":")
		if !found {
			continue
		}
		visit(strings.TrimSpace(key), unquoteFrontmatterScalar(value))
	}
}
