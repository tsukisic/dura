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
// and DeferAmbiguousTopics so multi-topic directories (e.g. a shared notes vault)
// or global workspaces wait for first-turn Jev routing instead of dumping
// unrelated cards at session start.
type ContextInput struct {
	Cwd                  string `json:"cwd,omitempty"`
	Scope                string `json:"scope,omitempty"`
	SessionID            string `json:"sessionId,omitempty"`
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
	if session := strings.TrimSpace(in.SessionID); session != "" && e.store != nil {
		skipped, skipErr := e.routeStateSkipped(ctx, session)
		if skipErr != nil {
			return MemoryContextResult{}, skipErr
		}
		if skipped {
			return result, nil
		}
	}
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
				if allCards, lErr := e.ListTopicCards(); lErr == nil {
					alwaysCards = filterContextTopicCards(alwaysCards, allCards, scope.Scope, scope.Cwd)
				}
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
	_, injectedSlugs := renderSessionContext(result, hookContextBytes)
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
	Layer        string   `json:"layer,omitempty"`
	After        string   `json:"after,omitempty"`
	Before       string   `json:"before,omitempty"`
	Agent        string   `json:"agent,omitempty"`
	AllProjects  bool     `json:"allProjects,omitempty"`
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
	filter, err := parseRecallFilter(in)
	if err != nil {
		return result, err
	}
	var scope MemoryScope
	if explicit := strings.TrimSpace(in.Scope); explicit != "" {
		dir, cErr := resolveCwd(in.Cwd)
		if cErr != nil {
			return result, cErr
		}
		scope = MemoryScope{Scope: explicit, Origin: "explicit", Cwd: dir}
	} else {
		var sErr error
		scope, sErr = e.resolveMemoryScope(in.Cwd, "")
		if sErr != nil {
			return result, sErr
		}
	}
	result.Scope = scope.Scope
	rawTerms := splitRecallTokens(query, `/\#（）【】，。`, true, 8, 0)
	queryTerms := slices.DeleteFunc(slices.Clone(rawTerms), isRecallStopWord)
	fileTerms := splitRecallTokens(strings.Join(in.Files, " "), `/\`, true, 4, 0)
	if len(queryTerms) == 0 {
		return result, nil
	}
	limit := in.Limit
	if limit <= 0 {
		limit = memoryRecallDefaultLimit
	}
	limit = min(limit, 20)

	winTerms := slices.Concat(queryTerms, fileTerms)
	compiledQuery := compileRecallTerms(queryTerms)
	compiledFiles := compileRecallTerms(fileTerms)
	compiledAnchor := compileRecallAnchorQuery(rawTerms, query)
	type recallCandidate struct {
		hit       MemoryHit
		body      string
		lowerBody string
		terms     []string
	}
	var anchorHits, andHits, orHits []recallCandidate
	add := func(layer, key, title, body, lowerTitle, lowerBody, sid string, memIDs []string, bigrams *bigramBitset, boost float64) {
		if aScore, m := matchRecallAnchorCompiled(layer, lowerBody, sid, memIDs, &compiledAnchor); aScore > 0 {
			anchorHits = append(anchorHits, recallCandidate{
				hit:       MemoryHit{ReadKey: key, Title: title, Score: roundScore(aScore + boost)},
				body:      body,
				lowerBody: lowerBody,
				terms:     slices.Concat(m, winTerms),
			})
			return
		}
		if matched, score := scoreRecallTextCompiled(lowerTitle, lowerBody, bigrams, compiledQuery); matched > 0 {
			var fScore float64
			if len(compiledFiles) > 0 {
				_, fScore = scoreRecallTextCompiled(lowerTitle, lowerBody, bigrams, compiledFiles)
			}
			cand := recallCandidate{
				hit:       MemoryHit{ReadKey: key, Title: title, Score: roundScore(score + boost + 0.25*fScore)},
				body:      body,
				lowerBody: lowerBody,
				terms:     winTerms,
			}
			if matched == len(compiledQuery) {
				andHits = append(andHits, cand)
			} else if (len(compiledQuery) <= 2 && score >= 0.35) || (len(compiledQuery) >= 3 && matched >= (len(compiledQuery)+1)/2) {
				orHits = append(orHits, cand)
			}
		}
	}
	isolatedProject := !in.AllProjects && strings.TrimSpace(in.Scope) == "" &&
		strings.HasPrefix(strings.ToLower(scope.Scope), "project:")
	explicitProjectScope := !in.AllProjects && strings.TrimSpace(in.Scope) != "" &&
		strings.HasPrefix(strings.ToLower(strings.TrimSpace(in.Scope)), "project:")
	enforceProjectScope := isolatedProject || explicitProjectScope
	normActiveScope := strings.ToLower(strings.TrimSpace(scope.Scope))
	if filter.layer == "" || filter.layer == "topics" {
		topics, err := e.listCachedTopicCards()
		if err != nil {
			return result, err
		}
		for _, rec := range topics {
			card := rec.card
			if isolatedProject {
				kind := effectiveScopeKind(card)
				if (kind == "project" || kind == "personal") && !topicMatchesScope(card, scope.Scope, scope.Cwd) {
					continue
				}
			}
			if !filter.allow("topics", "", "", "", card.UpdatedAt) {
				continue
			}
			boost := 0.15
			if topicMatchesScope(card, scope.Scope, scope.Cwd) {
				boost += 0.20
			}
			add("topics", card.ReadKey, card.Title, card.Body, rec.lowerTitle, rec.lowerBody, "", nil, &rec.bigrams, boost)
		}
	}
	for _, dir := range []string{memorySummariesDir, memoryDailyDir} {
		if filter.layer != "" && filter.layer != dir {
			continue
		}
		dirPath := filepath.Join(e.root, dir)
		if e.files != nil {
			resolvedDir, rErr := e.files.resolve(dirPath, false)
			if rErr != nil {
				return result, rErr
			}
			dirPath = resolvedDir
		}
		dirRoot, openRootErr := os.OpenRoot(dirPath)
		if openRootErr != nil {
			if errors.Is(openRootErr, os.ErrNotExist) {
				continue
			}
			return result, openRootErr
		}
		entries, err := os.ReadDir(dirPath)
		if errors.Is(err, os.ErrNotExist) {
			_ = dirRoot.Close()
			continue
		}
		if err != nil {
			_ = dirRoot.Close()
			return result, err
		}
		liveKeys := make(map[string]struct{}, len(entries))
		completedDir := true
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				_ = dirRoot.Close()
				return result, err
			}
			name := entry.Name()
			if !entry.Type().IsRegular() || !strings.HasSuffix(name, ".md") {
				continue
			}
			if !validRecallEntryName(dir, name) {
				continue
			}
			key := dir + "/" + name
			liveKeys[key] = struct{}{}
			if dir == memoryDailyDir && !filter.allowDailyFilename(name) {
				continue
			}
			info, infoErr := dirRoot.Lstat(name)
			if infoErr != nil {
				if errors.Is(infoErr, os.ErrNotExist) {
					continue
				}
				_ = dirRoot.Close()
				return result, infoErr
			}
			if !info.Mode().IsRegular() {
				continue
			}
			stamp := stampFromFileInfo(info)
			doc, ok := e.recallCache.getDoc(key, stamp)
			if !ok {
				raw, readErr := dirRoot.ReadFile(name)
				if readErr != nil {
					if errors.Is(readErr, os.ErrNotExist) {
						continue
					}
					_ = dirRoot.Close()
					return result, readErr
				}
				rawStr := string(raw)
				title, content, fm := firstLineOf(rawStr), rawStr, map[string]string{}
				if front, body, hasFront := splitFrontmatter(rawStr); hasFront {
					content = body
					walkFrontmatterKV(front, func(k, value string) { fm[k] = value })
					title = cmp.Or(fm["topic"], title)
				}
				trimmedBody := strings.TrimSpace(content)
				lowerTitle := strings.ToLower(title)
				lowerBody := strings.ToLower(trimmedBody)
				updStr := fm["updated_at"]
				var updNano, fnameNano int64
				if t := parseRecallTime(updStr, false); !t.IsZero() {
					updNano = t.UnixNano()
				}
				if d := parseRecallTime(name[:min(len(name), 10)], false); !d.IsZero() {
					fnameNano = d.UnixNano()
				}
				doc = &cachedRecallDoc{
					stamp:         stamp,
					dir:           dir,
					name:          name,
					key:           key,
					title:         title,
					body:          trimmedBody,
					lowerTitle:    lowerTitle,
					lowerBody:     lowerBody,
					sessionID:     fm["session_id"],
					agent:         strings.ToLower(fm["agent"]),
					scope:         strings.ToLower(strings.TrimSpace(fm["scope"])),
					updatedAt:     updStr,
					updatedAtTime: updNano,
					filenameDate:  fnameNano,
					memIDs:        splitList(strings.ToLower(fm["memory_ids"])),
				}
				doc.approxSize = recallDocApproxSize(doc)
				doc.bigrams.addText(lowerTitle)
				doc.bigrams.addText(lowerBody)
				e.recallCache.putDoc(doc)
			}
			if !filter.allowCachedDoc(doc) {
				continue
			}
			if dir == memorySummariesDir && enforceProjectScope &&
				strings.HasPrefix(doc.scope, "project:") && doc.scope != normActiveScope {
				continue
			}
			add(dir, key, doc.title, doc.body, doc.lowerTitle, doc.lowerBody, doc.sessionID, doc.memIDs, &doc.bigrams, 0)
		}
		_ = dirRoot.Close()
		if completedDir {
			e.recallCache.pruneDir(dir, liveKeys)
		}
	}
	cands := anchorHits
	if len(cands) == 0 {
		cands = andHits
	}
	if len(cands) == 0 {
		cands = orHits
	}
	slices.SortFunc(cands, func(a, b recallCandidate) int {
		if score := cmp.Compare(b.hit.Score, a.hit.Score); score != 0 {
			return score
		}
		return strings.Compare(b.hit.ReadKey, a.hit.ReadKey)
	})
	maxKeep := limit
	if in.UseJev {
		maxKeep = limit * 2
	}
	cands = cands[:min(len(cands), maxKeep)]
	hits := make([]MemoryHit, len(cands))
	for i, c := range cands {
		c.hit.Content = extractRecallWindowLower(c.body, c.lowerBody, c.terms, memoryExcerptBytes)
		hits[i] = c.hit
	}
	if in.UseJev && len(hits) > 0 {
		result.JevModel, result.JevDegraded = e.rerankRecall(ctx, in, hits, winTerms)
	}
	result.Hits = hits[:min(len(hits), limit)]
	return result, ctx.Err()
}

func (e *MemoryEngine) rerankRecall(ctx context.Context, in MemoryRecallInput, hits []MemoryHit, windowTerms []string) (string, string) {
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
		state[key] = hit.Title + "\n" + extractRecallWindow(hit.Content, windowTerms, 1000)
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

type compiledRecallTerm struct {
	term        string
	weight      float64
	shortASCII  bool
	bigrams     []uint16
	hanPairs    []string
	hanPairBits []uint16
}

func compileRecallTerms(terms []string) []compiledRecallTerm {
	if len(terms) == 0 {
		return nil
	}
	out := make([]compiledRecallTerm, len(terms))
	for i, term := range terms {
		ct := compiledRecallTerm{
			term:    term,
			weight:  recallTermWeight(term),
			bigrams: compileBigramIndices(term),
		}
		if len(term) > 0 && len(term) <= 3 {
			allASCII := true
			for j := 0; j < len(term); j++ {
				b := term[j]
				if (b < 'a' || b > 'z') && (b < '0' || b > '9') {
					allASCII = false
					break
				}
			}
			ct.shortASCII = allASCII
		}
		runes := []rune(term)
		if len(runes) >= 4 {
			allHan := true
			for _, r := range runes {
				if !unicode.Is(unicode.Han, r) {
					allHan = false
					break
				}
			}
			if allHan {
				var pairs []string
				var pairBits []uint16
				for j := 0; j+1 < len(runes); j += 2 {
					if p := string(runes[j : j+2]); !isRecallStopWord(p) {
						pairs = append(pairs, p)
						pairBits = append(pairBits, uint16(bigramHash(runes[j], runes[j+1])))
					}
				}
				if len(runes)%2 == 1 {
					tail := string(runes[len(runes)-2:])
					if !isRecallStopWord(tail) && !slices.Contains(pairs, tail) {
						pairs = append(pairs, tail)
						pairBits = append(pairBits, uint16(bigramHash(runes[len(runes)-2], runes[len(runes)-1])))
					}
				}
				if len(pairs) >= 2 {
					ct.hanPairs = pairs
					ct.hanPairBits = pairBits
				}
			}
		}
		out[i] = ct
	}
	return out
}

func scoreRecallTextCompiled(lowerTitle, lowerBody string, bigrams *bigramBitset, terms []compiledRecallTerm) (int, float64) {
	if len(terms) == 0 {
		return 0, 0
	}
	matched := 0
	weightedMatch := 0.0
	totalWeight := 0.0
	for i := range terms {
		ct := &terms[i]
		totalWeight += ct.weight
		if bigrams != nil {
			mayMatchFull := bigrams.hasAll(ct.bigrams)
			if !mayMatchFull {
				if len(ct.hanPairs) < 2 {
					continue
				}
				possiblePairs := 0
				for _, bit := range ct.hanPairBits {
					if bigrams[bit>>6]&(uint64(1)<<(bit&63)) != 0 {
						possiblePairs++
					}
				}
				if possiblePairs < 2 || float64(possiblePairs)/float64(len(ct.hanPairs)) < 0.75 {
					continue
				}
			}
		}
		tHit := matchCompiledRecallTerm(lowerTitle, ct)
		bHit := matchCompiledRecallTerm(lowerBody, ct)
		if tHit > 0 || bHit > 0 {
			matched++
			weightedMatch += ct.weight * (0.75*tHit + 0.55*bHit)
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

func matchCompiledRecallTerm(lowerText string, ct *compiledRecallTerm) float64 {
	if ct.term == "" || lowerText == "" {
		return 0
	}
	if !ct.shortASCII {
		if strings.Contains(lowerText, ct.term) {
			return 1.0
		}
	} else if findRecallOffset(lowerText, ct.term, false) >= 0 {
		return 1.0
	}
	if len(ct.hanPairs) < 2 {
		return 0
	}
	hits := 0
	for _, pair := range ct.hanPairs {
		if strings.Contains(lowerText, pair) {
			hits++
		}
	}
	if hits == len(ct.hanPairs) {
		return 0.75
	}
	if hits >= 2 && float64(hits)/float64(len(ct.hanPairs)) >= 0.75 {
		return 0.45
	}
	return 0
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
	for len(text) > 0 {
		line, rest, found := strings.Cut(text, "\n")
		if line = strings.TrimSpace(strings.Trim(line, "#*> ")); line != "" {
			return limitRunes(line, 120)
		}
		if !found {
			break
		}
		text = rest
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

type recallFilter struct {
	layer, agent  string
	after, before time.Time
}

var recallStopList = strings.Fields("session_id session the and for are but not you all can was one our out has his how new now who did get use with this that from they will what when where which why about into your some them then than have been were would could should there their please help tell write make give good best hello is it in on at to of or as by be do my me we an if so no up 什么 怎么 怎样 如何 为什么 请问 帮我 一下 可以 能否 是否 有没有 这个 那个 一个 一些 关于 以及 因为 所以 但是 如果 就是 还是 或者 今天 明天 昨天 推荐 介绍 告诉 哪里 哪些 多少 我们 你们 他们")

var recallStopSet = func() map[string]struct{} {
	m := make(map[string]struct{}, len(recallStopList))
	for _, w := range recallStopList {
		m[w] = struct{}{}
	}
	return m
}()

func isRecallStopWord(t string) bool {
	_, ok := recallStopSet[t]
	return ok
}

func validRecallEntryName(dir, name string) bool {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\`) || !strings.HasSuffix(name, ".md") {
		return false
	}
	if dir == memoryDailyDir {
		_, err := time.Parse("2006-01-02", strings.TrimSuffix(name, ".md"))
		return err == nil
	}
	return dir == memorySummariesDir
}

func parseRecallTime(raw string, endOfDay bool) time.Time {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}
	}
	if len(trimmed) == 10 {
		if d, err := time.Parse("2006-01-02", trimmed); err == nil {
			if endOfDay {
				d = d.Add(24*time.Hour - time.Nanosecond)
			}
			return d
		}
	}
	return parseSessionTime(trimmed)
}

func parseRecallFilter(in MemoryRecallInput) (recallFilter, error) {
	layer, ok := map[string]string{"": "", "all": "", "topics": "topics", "topic": "topics", "summaries": memorySummariesDir, "summary": memorySummariesDir, "daily": memoryDailyDir}[strings.ToLower(strings.TrimSpace(in.Layer))]
	if !ok {
		return recallFilter{}, fmt.Errorf("未知的 layer %q（可选 topics、summaries、daily）", in.Layer)
	}
	f := recallFilter{layer: layer, agent: strings.ToLower(strings.TrimSpace(in.Agent)), after: parseRecallTime(in.After, false), before: parseRecallTime(in.Before, true)}
	if (strings.TrimSpace(in.After) != "" && f.after.IsZero()) || (strings.TrimSpace(in.Before) != "" && f.before.IsZero()) {
		return f, errors.New("无效的时间过滤（支持 YYYY-MM-DD 或 RFC3339）")
	}
	return f, nil
}

func (f recallFilter) allowDailyFilename(name string) bool {
	if f.after.IsZero() && f.before.IsZero() {
		return true
	}
	d := parseRecallTime(name[:min(len(name), 10)], false)
	if d.IsZero() {
		return false
	}
	end := d.Add(24*time.Hour - time.Nanosecond)
	return (f.after.IsZero() || !end.Before(f.after)) && (f.before.IsZero() || !d.After(f.before))
}

func (f recallFilter) allow(dir, name, body, docAgent, updatedAt string) bool {
	return f.allowLower(dir, name, strings.ToLower(body), docAgent, updatedAt)
}

func (f recallFilter) allowCachedDoc(doc *cachedRecallDoc) bool {
	if f.layer != "" && f.layer != doc.dir {
		return false
	}
	if !f.after.IsZero() || !f.before.IsZero() {
		start, end := doc.updatedAtTime, doc.updatedAtTime
		if doc.filenameDate != 0 && (doc.dir == memoryDailyDir || start == 0) {
			start = doc.filenameDate
			end = doc.filenameDate + int64(24*time.Hour-time.Nanosecond)
		}
		if start == 0 || (!f.after.IsZero() && end < f.after.UnixNano()) || (!f.before.IsZero() && start > f.before.UnixNano()) {
			return false
		}
	}
	if f.agent == "" {
		return true
	}
	if doc.dir == memorySummariesDir {
		docAgent := doc.agent
		if docAgent == "" && len(doc.name) > 11 && doc.name[10] == '-' {
			docAgent, _, _ = strings.Cut(strings.ToLower(doc.name[11:]), "-")
		}
		return docAgent == f.agent
	}
	return doc.dir == memoryDailyDir && (strings.Contains(doc.lowerBody, "- origin: "+f.agent+"\n") || strings.Contains(doc.lowerBody, "- source: "+f.agent+"\n"))
}

func (f recallFilter) allowLower(dir, name, lowerBody, docAgent, updatedAt string) bool {
	if f.layer != "" && f.layer != dir {
		return false
	}
	if !f.after.IsZero() || !f.before.IsZero() {
		t := parseRecallTime(updatedAt, false)
		start, end := t, t
		if dir == memoryDailyDir || start.IsZero() {
			if d := parseRecallTime(name[:min(len(name), 10)], false); !d.IsZero() {
				start, end = d, d.Add(24*time.Hour-time.Nanosecond)
			}
		}
		if start.IsZero() || (!f.after.IsZero() && end.Before(f.after)) || (!f.before.IsZero() && start.After(f.before)) {
			return false
		}
	}
	if f.agent == "" {
		return true
	}
	if dir == memorySummariesDir {
		if docAgent == "" && len(name) > 11 && name[10] == '-' {
			docAgent, _, _ = strings.Cut(strings.ToLower(name[11:]), "-")
		}
		return docAgent == f.agent
	}
	return dir == memoryDailyDir && (strings.Contains(lowerBody, "- origin: "+f.agent+"\n") || strings.Contains(lowerBody, "- source: "+f.agent+"\n"))
}

type compiledAnchorQuery struct {
	rawLower  string
	rawTerms  []string
	tokens    []string // non-empty, no whitespace tokens (rawTerms + rawLower)
	memTokens []string // subset of tokens matching m_* len>=6
}

func compileRecallAnchorQuery(rawTerms []string, rawQuery string) compiledAnchorQuery {
	rawLower := strings.ToLower(strings.TrimSpace(rawQuery))
	q := compiledAnchorQuery{
		rawLower: rawLower,
		rawTerms: rawTerms,
	}
	addTok := func(tok string) {
		if tok == "" || strings.ContainsAny(tok, " \t\n") {
			return
		}
		q.tokens = append(q.tokens, tok)
		if strings.HasPrefix(tok, "m_") && len(tok) >= 6 {
			q.memTokens = append(q.memTokens, tok)
		}
	}
	for _, tok := range rawTerms {
		addTok(tok)
	}
	addTok(rawLower)
	return q
}

func matchRecallAnchorCompiled(layer, low, sid string, memIDs []string, q *compiledAnchorQuery) (score float64, matched []string) {
	if sid != "" {
		sidLower := strings.ToLower(strings.TrimSpace(sid))
		if sidLower != "" && (q.rawLower == sidLower || slices.Contains(q.rawTerms, sidLower)) {
			score, matched = 10.0, append(matched, sidLower)
		}
	}
	if layer == memoryDailyDir {
		for _, tok := range q.tokens {
			if strings.Contains(low, "- session: "+tok+"\n") {
				score, matched = max(score, 9.5), append(matched, tok)
			} else if strings.HasPrefix(tok, "m_") && len(tok) >= 6 {
				if strings.Contains(low, "<!-- memory:"+tok+" -->") || strings.Contains(low, "- id: "+tok+"\n") {
					score, matched = max(score, 10.0), append(matched, tok)
				} else if slices.Contains(memIDs, tok) || findRecallOffset(low, tok, true) >= 0 {
					score, matched = max(score, 8.5), append(matched, tok)
				}
			}
		}
		return score, matched
	}
	for _, tok := range q.memTokens {
		if slices.Contains(memIDs, tok) || findRecallOffset(low, tok, true) >= 0 {
			score, matched = max(score, 8.5), append(matched, tok)
		}
	}
	return score, matched
}

func findRecallOffset(lower, term string, exact bool) int {
	if !exact && (len(term) == 0 || len(term) > 3 || strings.IndexFunc(term, func(r rune) bool { return (r < 'a' || r > 'z') && (r < '0' || r > '9') }) >= 0) {
		return strings.Index(lower, term)
	}
	isW := func(b byte) bool { return (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || (exact && b == '_') }
	for off, idx := 0, 0; off < len(lower); off += idx + 1 {
		if idx = strings.Index(lower[off:], term); idx < 0 {
			return -1
		}
		if pos, end := off+idx, off+idx+len(term); (pos == 0 || !isW(lower[pos-1])) && (end == len(lower) || !isW(lower[end])) {
			return pos
		}
	}
	return -1
}

func extractRecallWindow(body string, terms []string, limit int) string {
	if limit <= 8 || len(body) <= limit {
		return truncateBytes(body, limit)
	}
	return extractRecallWindowLower(body, strings.ToLower(body), terms, limit)
}

func extractRecallWindowLower(body, low string, terms []string, limit int) string {
	if limit <= 8 || len(body) <= limit {
		return truncateBytes(body, limit)
	}
	pos := -1
	for i := 0; i < len(terms) && pos < 0; i++ {
		pos = findRecallOffset(low, terms[i], false)
		for r, j := []rune(terms[i]), 0; pos < 0 && len(r) >= 4 && j+1 < len(r); j += 2 {
			if p := string(r[j : j+2]); !isRecallStopWord(p) {
				pos = strings.Index(low, p)
			}
		}
	}
	if pos < 0 || pos >= len(body) || pos < limit-200 {
		return truncateBytes(body, limit)
	}
	start := max(0, min(pos-(limit-8)/3, len(body)-(limit-8)))
	for start < pos && !utf8.RuneStart(body[start]) {
		start++
	}
	if nl := strings.IndexByte(body[start:min(pos, start+120)], '\n'); start > 0 && nl >= 0 {
		start += nl + 1
	}
	out := truncateBytes(body[start:], limit-8)
	if start > 0 {
		out = "…\n" + out
	}
	if len(body)-start > limit-8 {
		out += "\n…"
	}
	return out
}
