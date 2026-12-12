package memory

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	topicRouteDefaultThreshold = 0.45
	topicRouteDefaultTimeoutMS = 2500
	topicRouteMaxPayloadBytes  = 90000 // safely under Magpie's 96 KB guardrail
	topicRoutePromptBytes      = 2000
	topicRouteInjectBytes      = 22000
	topicRouteClaimTTL         = 15 * time.Second

	topicRouteStateUnrouted = 0
	topicRouteStateDone     = 1
	topicRouteStateInFlight = 2
)

var errTopicRouteClaimLost = errors.New("首问路由租约已被接管")

func parseClaimTime(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	if ts, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return ts.UTC()
	}
	return parseSessionTime(raw).UTC()
}

// TopicRouteInput asks Dura to select topic cards for the first user prompt
// of a session using Jev over full active card bodies (tier C).
type TopicRouteInput struct {
	SessionID string  `json:"sessionId,omitempty"`
	EventID   string  `json:"eventId,omitempty"`
	Host      string  `json:"host,omitempty"`
	Cwd       string  `json:"cwd,omitempty"`
	Scope     string  `json:"scope,omitempty"`
	Prompt    string  `json:"prompt"`
	Threshold float64 `json:"threshold,omitempty"`
	TimeoutMs int     `json:"timeoutMs,omitempty"`
}

// TopicRouteHit is one topic card admitted by first-turn routing.
type TopicRouteHit struct {
	Slug    string  `json:"slug"`
	Title   string  `json:"title"`
	ReadKey string  `json:"readKey"`
	Score   float64 `json:"score"`
	Source  string  `json:"source"` // "jev" or "fallback"
}

// TopicRouteResult is the outcome of a first-turn topic routing check.
type TopicRouteResult struct {
	SessionID         string             `json:"sessionId,omitempty"`
	Scope             string             `json:"scope"`
	AlreadyRouted     bool               `json:"alreadyRouted,omitempty"`
	JevUsed           bool               `json:"jevUsed,omitempty"`
	JevModel          string             `json:"jevModel,omitempty"`
	JevDegraded       string             `json:"jevDegraded,omitempty"`
	FallbackUsed      bool               `json:"fallbackUsed,omitempty"`
	ShouldInject      bool               `json:"shouldInject"`
	Scores            map[string]float64 `json:"scores,omitempty"`
	Hits              []TopicRouteHit    `json:"hits,omitempty"`
	AdditionalContext string             `json:"additionalContext,omitempty"`
}

// RouteTopics runs at most once per session (claimed atomically in SQLite
// hook_windows.topic_routed BEFORE calling Jev) to select topic cards against
// the user's opening prompt. It packs full active card bodies into exact
// JSON-budgeted batches for Jev's shared state and asks one parallel noul
// question per un-injected card, falling back to static cwd selection if Jev is
// unavailable and SessionStart deferred ambiguous/global cards.
func (e *MemoryEngine) RouteTopics(ctx context.Context, in TopicRouteInput) (TopicRouteResult, error) {
	scope, err := e.resolveMemoryScope(in.Cwd, in.Scope)
	if err != nil {
		return TopicRouteResult{}, err
	}
	session := strings.TrimSpace(in.SessionID)
	eventID := strings.TrimSpace(in.EventID)
	result := TopicRouteResult{SessionID: session, Scope: scope.Scope}
	prompt := strings.TrimSpace(in.Prompt)
	if prompt == "" {
		return result, nil
	}

	var alreadyInjected []string
	claimed := false
	finalized := false
	claimOwner := ""
	if session != "" && e.store != nil {
		claimOwner = newClaimOwnerID()
		for {
			var (
				cached   TopicRouteResult
				cacheHit bool
				inFlight bool
				claimErr error
			)
			alreadyInjected, cached, cacheHit, inFlight, claimed, claimErr = e.claimTopicRoute(session, scope.Scope, eventID, claimOwner, e.now())
			if claimErr != nil {
				return result, claimErr
			}
			if cacheHit {
				return cached, nil
			}
			if claimed {
				break
			}
			if inFlight && eventID != "" {
				waited, ok, waitErr := e.waitTopicRouteCache(ctx, session, scope.Scope, eventID)
				if ok {
					return waited, nil
				}
				if waitErr != nil {
					return result, fmt.Errorf("首问主题路由进行中，等待结果超时（可重试）: %w", waitErr)
				}
				continue
			}
			result.AlreadyRouted = true
			return result, nil
		}
		defer func() {
			if claimed && !finalized {
				e.releaseTopicRouteClaim(session, scope.Scope, claimOwner)
			}
		}()
	}

	maxAdd := memoryContextMaxTopics - len(alreadyInjected)
	if maxAdd <= 0 {
		if claimed {
			finalRes, err := e.finalizeTopicRoute(session, scope.Scope, claimOwner, nil, eventID, result)
			if err != nil {
				return result, err
			}
			finalized = true
			return finalRes, nil
		}
		return result, nil
	}

	allCards, err := e.ListTopicCards()
	if err != nil {
		return result, err
	}
	if len(allCards) == 0 {
		if claimed {
			finalRes, err := e.finalizeTopicRoute(session, scope.Scope, claimOwner, nil, eventID, result)
			if err != nil {
				return result, err
			}
			finalized = true
			return finalRes, nil
		}
		return result, nil
	}

	alwaysSet := make(map[string]bool, len(allCards))
	var candidates []MemoryTopicCard
	for _, card := range allCards {
		if card.Always {
			alwaysSet[card.Slug] = true
		}
		if slices.Contains(alreadyInjected, card.Slug) {
			continue
		}
		if strings.TrimSpace(card.Body) == "" {
			continue
		}
		candidates = append(candidates, card)
	}
	if len(candidates) == 0 {
		if claimed {
			finalRes, err := e.finalizeTopicRoute(session, scope.Scope, claimOwner, nil, eventID, result)
			if err != nil {
				return result, err
			}
			finalized = true
			return finalRes, nil
		}
		return result, nil
	}

	threshold := in.Threshold
	if threshold <= 0 || threshold >= 1 {
		threshold = topicRouteDefaultThreshold
	}
	timeoutMs := in.TimeoutMs
	if timeoutMs <= 0 {
		timeoutMs = topicRouteDefaultTimeoutMS
	}

	selectedCards, hits, scores, jevModel, jevUsed, degraded := e.routeTopicsWithJev(
		ctx, scope, prompt, candidates, threshold, timeoutMs, maxAdd,
	)
	result.Scores = scores
	result.JevUsed = jevUsed
	result.JevModel = jevModel
	result.JevDegraded = degraded

	// If Jev failed and SessionStart had not loaded any non-always card (e.g.
	// deferred multi-topic vault like obsidian_lib), fall back to static cwd
	// selection so the session still gets workspace memory.
	if degraded != "" && !hasNonAlwaysInjected(alreadyInjected, alwaysSet) {
		if staticCards, sErr := e.SelectContextTopics(scope.Scope, scope.Cwd, memoryContextMaxTopics); sErr == nil {
			for _, card := range staticCards {
				if slices.Contains(alreadyInjected, card.Slug) || strings.TrimSpace(card.Body) == "" {
					continue
				}
				selectedCards = append(selectedCards, card)
				hits = append(hits, TopicRouteHit{
					Slug:    card.Slug,
					Title:   card.Title,
					ReadKey: card.ReadKey,
					Source:  "fallback",
				})
				if len(selectedCards) >= maxAdd {
					break
				}
			}
			if len(selectedCards) > 0 {
				result.FallbackUsed = true
			}
		}
	}

	maxBytes, maxRunes := hookRouteBudget(in.Host)
	var admitted []MemoryTopicCard
	var admittedHits []TopicRouteHit
	text := ""
	if len(selectedCards) > 0 {
		admitted, admittedHits, text = formatRoutedTopicsContext(selectedCards, hits, maxBytes, maxRunes)
	}

	if len(admitted) > 0 && text != "" {
		result.ShouldInject = true
		result.Hits = admittedHits
		result.AdditionalContext = text
	}

	if claimed {
		slugs := make([]string, 0, len(admitted))
		for _, card := range admitted {
			slugs = append(slugs, card.Slug)
		}
		finalRes, err := e.finalizeTopicRoute(session, scope.Scope, claimOwner, slugs, eventID, result)
		if err != nil {
			return result, err
		}
		finalized = true
		return finalRes, nil
	}
	return result, nil
}

// withImmediateTx executes fn inside a SQLite BEGIN IMMEDIATE transaction so
// both in-process goroutines and separate OS processes serialize cleanly.
func (e *MemoryEngine) withImmediateTx(fn func(conn *sql.Conn) error) error {
	if e == nil || e.store == nil || e.store.db == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	ctx := context.Background()
	conn, err := e.store.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return err
	}
	if err := fn(conn); err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		return err
	}
	_, err = conn.ExecContext(ctx, "COMMIT")
	return err
}

// recordSessionInjectedTopics merges actually injected SessionStart slugs into
// hook_windows without clobbering concurrent topic_routed or tool_count state.
func (e *MemoryEngine) recordSessionInjectedTopics(session, scope string, slugs []string) error {
	if session == "" || e.store == nil {
		return nil
	}
	scope = strings.TrimSpace(scope)
	return e.withImmediateTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		var topicsJSON string
		exists := true
		err := conn.QueryRowContext(ctx,
			`SELECT COALESCE(injected_topics_json, '[]') FROM hook_windows WHERE session_id = ? AND scope = ?`,
			session, scope,
		).Scan(&topicsJSON)
		var merged []string
		if err == nil {
			_ = json.Unmarshal([]byte(topicsJSON), &merged)
		} else if errors.Is(err, sql.ErrNoRows) {
			exists = false
		} else {
			return err
		}
		for _, slug := range slugs {
			if slug != "" && !slices.Contains(merged, slug) {
				merged = append(merged, slug)
			}
		}
		raw, err := json.Marshal(merged)
		if err != nil {
			return err
		}
		if merged == nil {
			raw = []byte("[]")
		}
		nowStr := e.now().UTC().Format(time.RFC3339)
		if !exists {
			_, err = conn.ExecContext(ctx, `INSERT INTO hook_windows
				(session_id, scope, tool_count, error_count, recent_files_json, recent_errors_json, last_injected_json, topic_routed, injected_topics_json, updated_at)
				VALUES (?, ?, 0, 0, '[]', '[]', '[]', 0, ?, ?)`,
				session, scope, string(raw), nowStr)
			return err
		}
		_, err = conn.ExecContext(ctx, `UPDATE hook_windows
			SET injected_topics_json = ?, updated_at = ?
			WHERE session_id = ? AND scope = ?`,
			string(raw), nowStr, session, scope)
		return err
	})
}

func decodeTopicRouteCache(scope string) func(string) (TopicRouteResult, bool) {
	return func(rawJSON string) (TopicRouteResult, bool) {
		if strings.TrimSpace(rawJSON) == "" {
			return TopicRouteResult{}, false
		}
		var cached TopicRouteResult
		if err := json.Unmarshal([]byte(rawJSON), &cached); err == nil && cached.Scope == scope {
			return cached, true
		}
		return TopicRouteResult{}, false
	}
}

func (e *MemoryEngine) lookupTopicRouteCacheRO(ctx context.Context, session, scope, eventID string) (TopicRouteResult, bool, error) {
	if e.store == nil {
		return TopicRouteResult{}, false, nil
	}
	return hookCacheLookupRO(ctx, e.store.db, session, hookEventKindRouteTopics,
		hookCacheEventKey(scope, eventID), strings.TrimSpace(eventID), decodeTopicRouteCache(scope))
}

func (e *MemoryEngine) waitTopicRouteCache(ctx context.Context, session, scope, eventID string) (TopicRouteResult, bool, error) {
	scope = strings.TrimSpace(scope)
	if hookCacheEventKey(scope, eventID) == "" || e.store == nil {
		return TopicRouteResult{}, false, nil
	}
	ticker := time.NewTicker(hookInFlightWaitStep)
	defer ticker.Stop()
	for {
		if ctx.Err() != nil {
			return TopicRouteResult{}, false, ctx.Err()
		}
		if cached, ok, err := e.lookupTopicRouteCacheRO(ctx, session, scope, eventID); err != nil {
			if ctx.Err() != nil {
				return TopicRouteResult{}, false, ctx.Err()
			}
		} else if ok {
			return cached, true, nil
		}

		var status int
		var claimExpiresAt, updatedAt string
		qErr := e.store.db.QueryRowContext(ctx,
			`SELECT COALESCE(topic_routed, 0), COALESCE(topic_claim_expires_at, ''), COALESCE(updated_at, '')
			 FROM hook_windows WHERE session_id = ? AND scope = ?`,
			session, scope,
		).Scan(&status, &claimExpiresAt, &updatedAt)
		if qErr != nil && !errors.Is(qErr, sql.ErrNoRows) {
			if ctx.Err() != nil {
				return TopicRouteResult{}, false, ctx.Err()
			}
		} else {
			if errors.Is(qErr, sql.ErrNoRows) || status != topicRouteStateInFlight {
				// Re-check cache once in case finalize committed between the two reads.
				if cached, ok, err := e.lookupTopicRouteCacheRO(ctx, session, scope, eventID); err == nil && ok {
					return cached, true, nil
				}
				return TopicRouteResult{}, false, nil
			}
			expiresAt := parseClaimTime(claimExpiresAt)
			if expiresAt.IsZero() {
				if ts := parseClaimTime(updatedAt); !ts.IsZero() {
					expiresAt = ts.Add(topicRouteClaimTTL)
				}
			}
			if !expiresAt.IsZero() && !e.now().UTC().Before(expiresAt) {
				// Claim lease expired: return to let claimTopicRoute atomically take over.
				return TopicRouteResult{}, false, nil
			}
		}

		select {
		case <-ctx.Done():
			return TopicRouteResult{}, false, ctx.Err()
		case <-ticker.C:
		}
	}
}

// claimTopicRoute atomically checks the durable scope-isolated (session_id,
// scope, event_id) cache and claims first-turn topic routing for a (session,
// scope) BEFORE calling Jev. Returns cacheHit=true with the cached result if
// this exact scoped event_id was already finalized; inFlight=true if another
// live worker holds a non-expired claim lease.
func (e *MemoryEngine) claimTopicRoute(session, scope, eventID, owner string, now time.Time) ([]string, TopicRouteResult, bool, bool, bool, error) {
	if now.IsZero() {
		now = e.now()
	}
	scope = strings.TrimSpace(scope)
	rawEventID := strings.TrimSpace(eventID)
	var injected []string
	var cached TopicRouteResult
	cacheHit := false
	inFlight := false
	claimed := false
	cacheKey := hookCacheEventKey(scope, rawEventID)
	err := e.withImmediateTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		if cacheKey != "" {
			// PR #4 -> #6 compatibility: check scoped key, else lazily migrate
			// legacy unprefixed row on conn when its stored Scope matches.
			got, hit, cErr := hookCacheGetOrMigrateLegacy(ctx, conn,
				session, hookEventKindRouteTopics, cacheKey,
				hookEventKindRouteTopics, rawEventID, now.UTC().Format(time.RFC3339),
				decodeTopicRouteCache(scope))
			if cErr != nil {
				return cErr
			}
			if hit {
				cached = got
				cacheHit = true
				return nil
			}
		}
		var topicsJSON, claimExpiresAt, updatedAt string
		var status int
		err := conn.QueryRowContext(ctx,
			`SELECT COALESCE(topic_routed, 0), COALESCE(injected_topics_json, '[]'),
				COALESCE(topic_claim_expires_at, ''), COALESCE(updated_at, '')
			FROM hook_windows WHERE session_id = ? AND scope = ?`,
			session, scope,
		).Scan(&status, &topicsJSON, &claimExpiresAt, &updatedAt)
		exists := true
		if errors.Is(err, sql.ErrNoRows) {
			exists = false
		} else if err != nil {
			return err
		}
		if exists {
			if status == topicRouteStateDone {
				return nil
			}
			if status == topicRouteStateInFlight {
				expiresAt := parseClaimTime(claimExpiresAt)
				if expiresAt.IsZero() {
					if ts := parseClaimTime(updatedAt); !ts.IsZero() {
						expiresAt = ts.Add(topicRouteClaimTTL)
					}
				}
				if !expiresAt.IsZero() && now.UTC().Before(expiresAt) {
					inFlight = true
					return nil
				}
			}
			_ = json.Unmarshal([]byte(topicsJSON), &injected)
		}
		nowStr := now.UTC().Format(time.RFC3339)
		expiresStr := now.UTC().Add(topicRouteClaimTTL).Format(time.RFC3339Nano)
		if !exists {
			_, err = conn.ExecContext(ctx, `INSERT INTO hook_windows
				(session_id, scope, tool_count, error_count, recent_files_json, recent_errors_json, last_injected_json, topic_routed, injected_topics_json, topic_claim_owner, topic_claim_event_id, topic_claim_expires_at, updated_at)
				VALUES (?, ?, 0, 0, '[]', '[]', '[]', ?, '[]', ?, ?, ?, ?)`,
				session, scope, topicRouteStateInFlight, owner, rawEventID, expiresStr, nowStr)
			if err != nil {
				return err
			}
			claimed = true
			return nil
		}
		_, err = conn.ExecContext(ctx, `UPDATE hook_windows
			SET topic_routed = ?, topic_claim_owner = ?, topic_claim_event_id = ?, topic_claim_expires_at = ?, updated_at = ?
			WHERE session_id = ? AND scope = ?`,
			topicRouteStateInFlight, owner, rawEventID, expiresStr, nowStr, session, scope)
		if err != nil {
			return err
		}
		claimed = true
		return nil
	})
	return injected, cached, cacheHit, inFlight, claimed, err
}

func (e *MemoryEngine) finalizeTopicRoute(session, scope, owner string, addedSlugs []string, eventID string, res TopicRouteResult) (TopicRouteResult, error) {
	if session == "" || e.store == nil {
		return res, nil
	}
	scope = strings.TrimSpace(scope)
	out := res
	cacheKey := hookCacheEventKey(scope, eventID)
	err := e.withImmediateTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		var topicsJSON, currentOwner string
		var status int
		err := conn.QueryRowContext(ctx,
			`SELECT COALESCE(topic_routed, 0), COALESCE(injected_topics_json, '[]'), COALESCE(topic_claim_owner, '')
			 FROM hook_windows WHERE session_id = ? AND scope = ?`,
			session, scope,
		).Scan(&status, &topicsJSON, &currentOwner)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if errors.Is(err, sql.ErrNoRows) || status != topicRouteStateInFlight || currentOwner != owner {
			// Ownership was taken over or already finalized by a newer worker.
			// Never overwrite; if our exact event was finalized, return it.
			if cacheKey != "" {
				if rawJSON, _, found, qErr := hookCacheGet(ctx, conn, session, hookEventKindRouteTopics, cacheKey); qErr == nil && found {
					if cached, ok := decodeTopicRouteCache(scope)(rawJSON); ok {
						out = cached
						return nil
					}
				}
			}
			return errTopicRouteClaimLost
		}
		var merged []string
		_ = json.Unmarshal([]byte(topicsJSON), &merged)
		for _, slug := range addedSlugs {
			if slug != "" && !slices.Contains(merged, slug) {
				merged = append(merged, slug)
			}
		}
		raw, err := json.Marshal(merged)
		if err != nil {
			return err
		}
		if merged == nil {
			raw = []byte("[]")
		}
		nowStr := e.now().UTC().Format(time.RFC3339)
		_, err = conn.ExecContext(ctx, `UPDATE hook_windows
			SET topic_routed = ?, injected_topics_json = ?,
				topic_claim_owner = '', topic_claim_event_id = '', topic_claim_expires_at = '',
				updated_at = ?
			WHERE session_id = ? AND scope = ? AND topic_claim_owner = ?`,
			topicRouteStateDone, string(raw), nowStr, session, scope, owner)
		if err != nil {
			return err
		}
		if cacheKey != "" {
			return hookCachePutJSON(ctx, conn, session, hookEventKindRouteTopics, cacheKey, res, nowStr)
		}
		return nil
	})
	return out, err
}

func (e *MemoryEngine) releaseTopicRouteClaim(session, scope, owner string) {
	if session == "" || owner == "" || e.store == nil {
		return
	}
	scope = strings.TrimSpace(scope)
	_ = e.withImmediateTx(func(conn *sql.Conn) error {
		_, err := conn.ExecContext(context.Background(),
			`UPDATE hook_windows
			 SET topic_routed = ?, topic_claim_owner = '', topic_claim_event_id = '', topic_claim_expires_at = ''
			 WHERE session_id = ? AND scope = ? AND topic_routed = ? AND topic_claim_owner = ?`,
			topicRouteStateUnrouted, session, scope, topicRouteStateInFlight, owner)
		return err
	})
}

func hasNonAlwaysInjected(injected []string, alwaysSet map[string]bool) bool {
	for _, slug := range injected {
		if !alwaysSet[slug] {
			return true
		}
	}
	return false
}

type topicRouteBatch struct {
	cards     []MemoryTopicCard
	state     map[string]string
	questions map[string]JevQuestion
}

func (e *MemoryEngine) routeTopicsWithJev(
	ctx context.Context,
	scope MemoryScope,
	prompt string,
	candidates []MemoryTopicCard,
	threshold float64,
	timeoutMs int,
	maxAdd int,
) (selected []MemoryTopicCard, hits []TopicRouteHit, scores map[string]float64, model string, used bool, degraded string) {
	if strings.TrimSpace(e.jevClient().Endpoint) == "" {
		return nil, nil, nil, "", false, "未配置 Jev 端点"
	}
	client := e.jevClient()
	if client == nil {
		return nil, nil, nil, "", false, "未配置 Jev 客户端"
	}
	jevModel := strings.TrimSpace(client.Model)
	if jevModel == "" {
		jevModel = defaultJevModel
	}

	workspace := strings.TrimSpace(scope.Scope + " " + scope.Cwd)
	trimmedPrompt := truncateBytes(prompt, topicRoutePromptBytes)
	batches, err := packTopicRouteBatches(jevModel, workspace, trimmedPrompt, candidates, topicRouteMaxPayloadBytes)
	if err != nil {
		return nil, nil, nil, "", false, err.Error()
	}

	jevCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
	defer cancel()

	scores = make(map[string]float64, len(candidates))
	bySlug := make(map[string]MemoryTopicCard, len(candidates))
	for _, card := range candidates {
		bySlug[card.Slug] = card
	}
	var repliedModel string
	for _, batch := range batches {
		reply, callErr := client.Decide(jevCtx, batch.state, batch.questions)
		if callErr != nil {
			return nil, nil, nil, "", false, callErr.Error()
		}
		if reply.Answers == nil {
			return nil, nil, nil, "", false, "Jev 响应缺少 answers 字段"
		}
		if repliedModel == "" {
			repliedModel = reply.Model
		}
		for _, card := range batch.cards {
			ans, ok := reply.Answers[card.Slug]
			if !ok {
				return nil, nil, nil, "", false, fmt.Sprintf("Jev 响应缺少主题卡 %s 的判别结果", card.Slug)
			}
			if !ans.HasNoul() {
				return nil, nil, nil, "", false, fmt.Sprintf("Jev 对主题卡 %s 返回非 noul 答案（type=%q）", card.Slug, ans.Type)
			}
			scores[card.Slug] = ans.Noul
		}
	}

	type scoredCard struct {
		card  MemoryTopicCard
		score float64
	}
	var matched []scoredCard
	for slug, score := range scores {
		if score >= threshold {
			matched = append(matched, scoredCard{card: bySlug[slug], score: score})
		}
	}
	sort.Slice(matched, func(i, j int) bool {
		if matched[i].score != matched[j].score {
			return matched[i].score > matched[j].score
		}
		return matched[i].card.Slug < matched[j].card.Slug
	})
	if len(matched) > maxAdd {
		matched = matched[:maxAdd]
	}
	for _, m := range matched {
		selected = append(selected, m.card)
		hits = append(hits, TopicRouteHit{
			Slug:    m.card.Slug,
			Title:   m.card.Title,
			ReadKey: m.card.ReadKey,
			Score:   m.score,
			Source:  "jev",
		})
	}
	return selected, hits, scores, repliedModel, true, ""
}

// packTopicRouteBatches packs full active card bodies into one or more Jev
// requests measured by actual serialized JSON byte size against maxPayloadBytes
// (never silently truncating card tails when multiple full-body batches fit).
func packTopicRouteBatches(model, workspace, prompt string, candidates []MemoryTopicCard, maxPayloadBytes int) ([]topicRouteBatch, error) {
	if maxPayloadBytes <= 0 {
		maxPayloadBytes = topicRouteMaxPayloadBytes
	}
	newBatch := func() topicRouteBatch {
		return topicRouteBatch{
			state: map[string]string{
				"workspace":   workspace,
				"user_prompt": prompt,
			},
			questions: make(map[string]JevQuestion),
		}
	}
	payloadSize := func(b topicRouteBatch) (int, error) {
		raw, err := json.Marshal(map[string]any{
			"model":     model,
			"state":     b.state,
			"questions": b.questions,
		})
		if err != nil {
			return 0, err
		}
		return len(raw), nil
	}
	makeQuestion := func(key string, card MemoryTopicCard) JevQuestion {
		return JevNoul(fmt.Sprintf(
			"判断 user_prompt 是否需要参考 %s（%s）中的长期记忆、项目背景或既有约定。仅当该主题卡正文内容与当前问题有实质关联时返回高概率；通用编程、闲聊或无关主题返回低概率。",
			key, oneLineText(card.Title),
		))
	}

	var batches []topicRouteBatch
	current := newBatch()
	for _, card := range candidates {
		key := "topic_" + card.Slug
		q := makeQuestion(key, card)
		block := formatTopicStateBlock(card, 0)

		current.state[key] = block
		current.questions[card.Slug] = q
		size, err := payloadSize(current)
		if err != nil {
			return nil, err
		}
		if size <= maxPayloadBytes {
			current.cards = append(current.cards, card)
			continue
		}

		// Does not fit into current batch: flush current if non-empty, then
		// start a fresh batch for this full card.
		delete(current.state, key)
		delete(current.questions, card.Slug)
		if len(current.cards) > 0 {
			batches = append(batches, current)
			current = newBatch()
		}

		current.state[key] = block
		current.questions[card.Slug] = q
		size, err = payloadSize(current)
		if err != nil {
			return nil, err
		}
		if size > maxPayloadBytes {
			// Extreme edge case: a single card alone exceeds maxPayloadBytes.
			// Trim only this card's body to fit safely within the JSON ceiling.
			limit := max(1024, maxPayloadBytes-(size-len(card.Body))-1024)
			for limit >= 512 {
				current.state[key] = formatTopicStateBlock(card, limit)
				size, err = payloadSize(current)
				if err != nil {
					return nil, err
				}
				if size <= maxPayloadBytes {
					break
				}
				limit -= max(512, (size-maxPayloadBytes)+512)
			}
			if size > maxPayloadBytes {
				return nil, fmt.Errorf("单张主题卡 %s 序列化后超出 Jev 请求上限 %d 字节", card.Slug, maxPayloadBytes)
			}
		}
		current.cards = append(current.cards, card)
	}
	if len(current.cards) > 0 {
		batches = append(batches, current)
	}
	return batches, nil
}

func formatTopicStateBlock(card MemoryTopicCard, limitBytes int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "title: %s\n", oneLineText(card.Title))
	if len(card.Scopes) > 0 {
		fmt.Fprintf(&b, "scopes: %s\n", strings.Join(card.Scopes, ", "))
	}
	b.WriteByte('\n')
	body := strings.TrimSpace(card.Body)
	if limitBytes > 0 && len(body) > limitBytes {
		body = truncateBytes(body, limitBytes)
	}
	b.WriteString(body)
	return b.String()
}

func formatRoutedTopicsContext(cards []MemoryTopicCard, hits []TopicRouteHit, maxBytes, maxRunes int) ([]MemoryTopicCard, []TopicRouteHit, string) {
	if len(cards) == 0 {
		return nil, nil, ""
	}
	if maxBytes <= 0 {
		maxBytes = topicRouteInjectBytes
	}
	const header = "<dura-memory>\n以下是根据本会话首条提问按需补注的相关主题档案（本会话内冻结，后续轮次不再重复注入）：\n"
	const footer = "\n需要下钻某主题详档或原始来龙去脉时用 memory_trace 或 memory_recall。\n</dura-memory>"
	byteBudget := maxBytes - len(footer)
	runeBudget := 0
	if maxRunes > 0 {
		runeBudget = maxRunes - utf8.RuneCountInString(footer)
	}

	var b strings.Builder
	b.WriteString(header)
	curRunes := utf8.RuneCountInString(header)
	var admitted []MemoryTopicCard
	var admittedHits []TopicRouteHit
	for i, card := range cards {
		body := strings.TrimSpace(card.Body)
		if body == "" {
			continue
		}
		var sec strings.Builder
		hit := hits[i]
		if hit.Source == "fallback" {
			fmt.Fprintf(&sec, "\n### %s（%s · 静态兜底）\n\n%s\n", card.Title, card.ReadKey, body)
		} else {
			fmt.Fprintf(&sec, "\n### %s（%s · 首轮路由 %.2f）\n\n%s\n", card.Title, card.ReadKey, hit.Score, body)
		}
		secText := sec.String()
		secRunes := utf8.RuneCountInString(secText)
		if b.Len()+len(secText) > byteBudget {
			continue
		}
		if maxRunes > 0 && curRunes+secRunes > runeBudget {
			continue
		}
		b.WriteString(secText)
		curRunes += secRunes
		admitted = append(admitted, card)
		admittedHits = append(admittedHits, hit)
	}
	if len(admitted) == 0 {
		return nil, nil, ""
	}
	b.WriteString(footer)
	return admitted, admittedHits, b.String()
}
