package memory

import (
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
	"unicode"
)

const (
	topicRouteDefaultThreshold     = 0.70
	topicRouteDefaultTimeoutMS     = 2500
	topicRouteChatDefaultTimeoutMS = 5000
	topicRouteChatMaxTokens        = 256
	topicRouteMaxPayloadBytes      = 90000 // safely under the gateway 96 KB guardrail
	topicRoutePromptBytes          = 2000
	topicRouteInjectBytes          = 22000
)

// TopicRouteInput asks Jev to score active topic cards against a user prompt.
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

// TopicRouteHit is one topic card admitted by incremental routing.
type TopicRouteHit struct {
	Slug    string  `json:"slug"`
	Title   string  `json:"title"`
	ReadKey string  `json:"readKey"`
	Score   float64 `json:"score"`
	Source  string  `json:"source"`
}

// TopicRouteResult is the outcome of routing one user prompt.
type TopicRouteResult struct {
	SessionID         string             `json:"sessionId,omitempty"`
	Scope             string             `json:"scope"`
	AlreadyRouted     bool               `json:"alreadyRouted,omitempty"`
	JevUsed           bool               `json:"jevUsed,omitempty"`
	JevModel          string             `json:"jevModel,omitempty"`
	JevDegraded       string             `json:"jevDegraded,omitempty"`
	ShouldInject      bool               `json:"shouldInject"`
	Scores            map[string]float64 `json:"scores,omitempty"`
	Hits              []TopicRouteHit    `json:"hits,omitempty"`
	AdditionalContext string             `json:"additionalContext,omitempty"`
}

// RouteTopics records a prompt before asking Jev. It selects and records cards
// together after scoring so overlapping prompts cannot inject the same card.
func (e *MemoryEngine) RouteTopics(ctx context.Context, in TopicRouteInput) (TopicRouteResult, error) {
	scope, err := e.resolveMemoryScope(in.Cwd, in.Scope)
	if err != nil {
		return TopicRouteResult{}, err
	}
	session := strings.TrimSpace(in.SessionID)
	result := TopicRouteResult{SessionID: session, Scope: scope.Scope}
	rawPrompt := strings.TrimSpace(in.Prompt)
	if rawPrompt == "" {
		return result, nil
	}
	normalized := normalizeHostPrompt(in.Host, rawPrompt)
	persist := session != "" && e.store != nil
	if isDelegatedSubagentMessage(rawPrompt) || isDelegatedSubagentMessage(normalized) {
		if persist {
			if err := e.withRouteState(ctx, session, scope.Scope, func(state *routeState) bool {
				if state.skipped {
					return false
				}
				state.skipped = true
				return true
			}); err != nil {
				return TopicRouteResult{}, err
			}
		}
		return result, nil
	}
	if normalized == "" || isNonHumanOrSystemPrompt(rawPrompt, normalized) || isLowSignalRoutePrompt(normalized) {
		return result, nil
	}
	prompt := normalized
	eventID := strings.TrimSpace(in.EventID)
	replayable := in.Host == hookHostDura && eventID != ""
	if persist {
		if in.Host == hookHostAntigravity {
			eventID = ""
		}
		if !replayable {
			hash := fmt.Sprintf("%x", sha256.Sum256([]byte(eventID+"\x00"+prompt)))
			skipped := false
			err := e.withRouteState(ctx, session, scope.Scope, func(state *routeState) bool {
				if state.skipped {
					skipped = true
					return false
				}
				if state.lastPromptHash == hash {
					result.AlreadyRouted = true
					return false
				}
				state.lastPromptHash = hash
				return true
			})
			if err != nil || skipped || result.AlreadyRouted {
				return result, err
			}
		} else {
			skipped := false
			if err := e.withRouteState(ctx, session, scope.Scope, func(state *routeState) bool {
				skipped = state.skipped
				return false
			}); err != nil {
				return result, err
			}
			if skipped {
				return result, nil
			}
			cached, err := readRouteEvent(ctx, e.store.db, session, scope.Scope, eventID)
			if err != nil {
				return result, err
			}
			if cached != nil {
				return *cached, nil
			}
		}
	}

	cards, err := e.ListTopicCards()
	if err != nil {
		return result, err
	}
	slices.SortFunc(cards, func(a, b MemoryTopicCard) int { return strings.Compare(a.Slug, b.Slug) })
	cards = filterContextTopicCards(cards, cards, scope.Scope, scope.Cwd)
	threshold := in.Threshold
	if !(threshold > 0 && threshold < 1) {
		threshold = topicRouteDefaultThreshold
	}
	routeModel := strings.TrimSpace(e.Config().RouteModel)
	hitSource := "jev"
	if routeModel != "" {
		hitSource = "chat"
	}
	timeoutMs := in.TimeoutMs
	if timeoutMs <= 0 {
		if routeModel != "" {
			timeoutMs = topicRouteChatDefaultTimeoutMS
		} else {
			timeoutMs = topicRouteDefaultTimeoutMS
		}
	}
	if len(cards) > 0 {
		if routeModel != "" {
			result.Scores, result.JevModel, result.JevDegraded = e.scoreTopicCardsChat(ctx, scope, prompt, cards, routeModel, timeoutMs)
		} else {
			result.Scores, result.JevModel, result.JevDegraded = e.scoreTopicCards(ctx, scope, prompt, cards, timeoutMs)
		}
		result.JevUsed = result.JevDegraded == ""
	}

	finish := func(state *routeState) bool {
		if state.skipped || result.JevDegraded != "" {
			result.ShouldInject = false
			result.AdditionalContext = ""
			result.Hits = nil
			return false
		}

		slices.SortStableFunc(cards, func(a, b MemoryTopicCard) int {
			return cmp.Compare(result.Scores[b.Slug], result.Scores[a.Slug])
		})
		maxAdd := min(2, 5-len(state.injected))
		var selected []MemoryTopicCard
		var hits []TopicRouteHit
		for _, card := range cards {
			if len(selected) >= maxAdd || result.Scores[card.Slug] < threshold {
				break
			}
			if slices.Contains(state.injected, card.Slug) || strings.TrimSpace(card.Body) == "" {
				continue
			}
			selected = append(selected, card)
			hits = append(hits, TopicRouteHit{Slug: card.Slug, Title: card.Title, ReadKey: card.ReadKey, Score: result.Scores[card.Slug], Source: hitSource})
		}
		admitted, hits, context := formatRoutedTopicsContext(selected, hits, topicRouteInjectBytes)
		result.Hits, result.AdditionalContext = hits, context
		result.ShouldInject = len(admitted) != 0
		for _, card := range admitted {
			state.injected = append(state.injected, card.Slug)
		}
		return result.ShouldInject
	}
	if persist {
		if !replayable {
			if err := e.withRouteState(ctx, session, scope.Scope, finish); err != nil {
				return TopicRouteResult{}, err
			}
			return result, nil
		}
		if err := e.withRouteEvent(ctx, session, scope.Scope, eventID, func(state *routeState) bool {
			if state.eventResult != nil {
				result = *state.eventResult
				return false
			}
			finish(state)
			state.eventResult = &result
			return true
		}); err != nil {
			return TopicRouteResult{}, err
		}
	} else {
		finish(&routeState{})
	}
	return result, nil
}

type routeState struct {
	injected        []string
	lastPromptHash  string
	eventResult     *TopicRouteResult
	degradedNoticed bool
	skipped         bool
}

// withRouteState serializes the read and write of one session across processes.
// The transaction is only held for local work, never across a Jev request.
func (e *MemoryEngine) withRouteState(ctx context.Context, session, scope string, update func(*routeState) bool) error {
	return e.withRouteEvent(ctx, session, scope, "", update)
}

func (e *MemoryEngine) withRouteEvent(ctx context.Context, session, scope, eventID string, update func(*routeState) bool) (err error) {
	conn, err := e.store.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, conn.Close()) }()
	if _, err = conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_, rollbackErr := conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK")
			err = errors.Join(err, rollbackErr)
		}
	}()

	state := routeState{}
	raw := "[]"
	err = conn.QueryRowContext(ctx, `SELECT injected_json, last_prompt_hash, degraded_noticed, skipped
		FROM route_state WHERE session_id = ?`, session).Scan(&raw, &state.lastPromptHash, &state.degradedNoticed, &state.skipped)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err = json.Unmarshal([]byte(raw), &state.injected); err != nil {
		return fmt.Errorf("读取会话 %s 的已注入主题卡：%w", session, err)
	}
	if eventID != "" {
		state.eventResult, err = readRouteEvent(ctx, conn, session, scope, eventID)
		if err != nil {
			return err
		}
	}
	if update(&state) {
		raw, err := json.Marshal(state.injected)
		if err != nil {
			return err
		}
		_, err = conn.ExecContext(ctx, `INSERT INTO route_state
   (session_id, scope, injected_json, last_prompt_hash, degraded_noticed, skipped, updated_at)
   VALUES (?, ?, ?, ?, ?, ?, ?)
   ON CONFLICT(session_id) DO UPDATE SET scope = excluded.scope, injected_json = excluded.injected_json,
    last_prompt_hash = excluded.last_prompt_hash, degraded_noticed = excluded.degraded_noticed,
    skipped = excluded.skipped, updated_at = excluded.updated_at`,
			session, scope, string(raw), state.lastPromptHash, state.degradedNoticed, state.skipped, e.now().UTC().Format(time.RFC3339Nano))
		if err != nil {
			return err
		}
		if eventID != "" {
			result, err := json.Marshal(state.eventResult)
			if err != nil {
				return err
			}
			if _, err := conn.ExecContext(ctx, `INSERT INTO route_events (session_id, scope, event_id, result_json)
    VALUES (?, ?, ?, ?)`, session, scope, eventID, string(result)); err != nil {
				return err
			}
		}
	}
	_, err = conn.ExecContext(ctx, "COMMIT")
	committed = err == nil
	return err
}

func readRouteEvent(ctx context.Context, queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, session, scope, eventID string) (*TopicRouteResult, error) {
	var raw string
	err := queryer.QueryRowContext(ctx, `SELECT result_json FROM route_events
  WHERE session_id = ? AND scope = ? AND event_id = ?`, session, scope, eventID).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var result TopicRouteResult
	if err := json.Unmarshal([]byte(raw), &result); err != nil {
		return nil, fmt.Errorf("读取会话 %s 的主题路由事件 %s: %w", session, eventID, err)
	}
	return &result, nil
}

type topicRouteBatch struct {
	cards     []MemoryTopicCard
	state     map[string]string
	questions map[string]JevQuestion
}

func (e *MemoryEngine) scoreTopicCards(
	ctx context.Context,
	scope MemoryScope,
	prompt string,
	candidates []MemoryTopicCard,
	timeoutMs int,
) (map[string]float64, string, string) {
	client := e.jevClient()
	if strings.TrimSpace(client.Endpoint) == "" {
		return nil, "", "未配置 Jev 端点"
	}
	jevModel := strings.TrimSpace(client.Model)
	if jevModel == "" {
		jevModel = defaultJevModel
	}

	workspace := strings.TrimSpace(scope.Scope + " " + scope.Cwd)
	trimmedPrompt := truncateBytes(prompt, topicRoutePromptBytes)
	batches, err := packTopicRouteBatches(jevModel, workspace, trimmedPrompt, candidates, topicRouteMaxPayloadBytes)
	if err != nil {
		return nil, "", err.Error()
	}

	jevCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
	defer cancel()

	scores := make(map[string]float64, len(candidates))
	var repliedModel string
	for _, batch := range batches {
		reply, callErr := client.Decide(jevCtx, batch.state, batch.questions)
		if callErr != nil {
			return nil, "", callErr.Error()
		}
		if reply.Answers == nil {
			return nil, "", "Jev 响应缺少 answers 字段"
		}
		if repliedModel == "" {
			repliedModel = reply.Model
		}
		for _, card := range batch.cards {
			ans, ok := reply.Answers[card.Slug]
			if !ok {
				return nil, "", fmt.Sprintf("Jev 响应缺少主题卡 %s 的判别结果", card.Slug)
			}
			if !ans.HasNoul() {
				return nil, "", fmt.Sprintf("Jev 对主题卡 %s 返回非 noul 答案（type=%q）", card.Slug, ans.Type)
			}
			scores[card.Slug] = ans.Noul
		}
	}

	return scores, repliedModel, ""
}

func (e *MemoryEngine) scoreTopicCardsChat(
	ctx context.Context,
	scope MemoryScope,
	prompt string,
	candidates []MemoryTopicCard,
	routeModel string,
	timeoutMs int,
) (map[string]float64, string, string) {
	cfg := e.Config()
	client := newChatClient(cfg.APIBaseURL, cfg.APIKey, routeModel)
	if e.JevHTTPClient != nil {
		client.HTTPClient = e.JevHTTPClient
	}
	workspace := strings.TrimSpace(scope.Scope + " " + scope.Cwd)
	trimmedPrompt := truncateBytes(prompt, topicRoutePromptBytes)
	systemPrompt := buildTopicRouteChatSystemPrompt(workspace, candidates)
	userPrompt := "当前用户提问：\n" + trimmedPrompt

	routeCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
	defer cancel()

	content, repliedModel, err := client.CompleteJSON(routeCtx, []ChatMessage{
		{Role: "system", Content: systemPrompt},
		{Role: "user", Content: userPrompt},
	}, topicRouteChatMaxTokens)
	if err != nil {
		return nil, "", err.Error()
	}
	var rawScores map[string]float64
	if err := json.Unmarshal([]byte(content), &rawScores); err != nil {
		return nil, "", fmt.Sprintf("chat 路由 JSON 无法解析：%v", err)
	}
	scores := make(map[string]float64, len(candidates))
	for _, card := range candidates {
		score, ok := rawScores[card.Slug]
		if !ok {
			return nil, "", fmt.Sprintf("chat 路由响应缺少主题卡 %s 的分数", card.Slug)
		}
		if math.IsNaN(score) || math.IsInf(score, 0) || score < 0 || score > 1 {
			return nil, "", fmt.Sprintf("chat 路由对主题卡 %s 返回非法分数 %v", card.Slug, score)
		}
		scores[card.Slug] = score
	}
	return scores, repliedModel, ""
}

func buildTopicRouteChatSystemPrompt(workspace string, candidates []MemoryTopicCard) string {
	var keys strings.Builder
	keys.WriteByte('[')
	for i, card := range candidates {
		if i > 0 {
			keys.WriteString(", ")
		}
		fmt.Fprintf(&keys, "%q", card.Slug)
	}
	keys.WriteByte(']')

	var b strings.Builder
	b.WriteString("你是 Dura 记忆系统的主题卡路由器。根据用户当前提问，判断下列每张主题档案卡是否需要注入到当前对话上下文中。\n")
	b.WriteString("严格只输出一个 JSON 对象，key 为所有主题卡 slug，value 为 0.00 到 1.00 的相关性概率分数（保留两位小数）：\n")
	b.WriteString("- >= 0.70 表示该主题卡包含回答当前提问所需的历史决策、踩坑、进度或约束，应注入；\n")
	b.WriteString("- < 0.70 表示无关或通用问题/寒暄/简短确认，不应注入。\n")
	b.WriteString("不要输出任何解释、代码块标记或多余文本。\n")
	fmt.Fprintf(&b, "必须包含且仅包含这些 key: %s\n", keys.String())
	if workspace != "" {
		fmt.Fprintf(&b, "当前工作区: %s\n", oneLineText(workspace))
	}
	b.WriteString("\n--- 候选主题卡速览 ---\n")
	for _, card := range candidates {
		b.WriteByte('\n')
		b.WriteString(buildTopicRouteChatCardProfile(card))
		b.WriteByte('\n')
	}
	return b.String()
}

const topicRouteChatCardBytes = 500

// buildTopicRouteChatCardProfile renders a compact routing profile for one
// card. The whole profile is strictly bounded to topicRouteChatCardBytes
// UTF-8 bytes so chat routing stays cheap even when the full card is ~10 KB.
func buildTopicRouteChatCardProfile(card MemoryTopicCard) string {
	var b strings.Builder
	b.WriteString("=== TOPIC: " + card.Slug + " ===")
	appendField := func(label, value string, maxFieldBytes int) {
		value = oneLineText(value)
		if value == "" {
			return
		}
		prefix := "\n" + label + ": "
		remaining := topicRouteChatCardBytes - b.Len() - len(prefix)
		if remaining <= 0 {
			return
		}
		limit := remaining
		if maxFieldBytes > 0 && limit > maxFieldBytes {
			limit = maxFieldBytes
		}
		value = truncateBytes(value, limit)
		if value == "" {
			return
		}
		b.WriteString(prefix)
		b.WriteString(value)
	}
	appendField("title", card.Title, 70)
	appendField("scope_kind", effectiveScopeKind(card), 20)
	appendField("scopes", strings.Join(card.Scopes, ", "), 70)
	appendField("related", strings.Join(card.Related, ", "), 50)
	preview := card.Preview
	if strings.TrimSpace(preview) == "" {
		preview = card.Body
	}
	appendField("preview", preview, 110)
	appendField("headings", strings.Join(topicSectionHeadings(card.Body), "；"), 0)
	out := b.String()
	if len(out) > topicRouteChatCardBytes {
		out = strings.TrimSpace(truncateBytes(out, topicRouteChatCardBytes))
	}
	return out
}

func topicSectionHeadings(body string) []string {
	var out []string
	for _, raw := range strings.Split(body, "\n") {
		line := strings.TrimSpace(raw)
		if !strings.HasPrefix(line, "## ") {
			continue
		}
		heading := strings.TrimSpace(strings.TrimPrefix(line, "## "))
		if heading == "" || slices.Contains(out, heading) {
			continue
		}
		out = append(out, heading)
	}
	return out
}

func isLowSignalRoutePrompt(prompt string) bool {
	compact := strings.Join(strings.Fields(strings.TrimSpace(prompt)), " ")
	if compact == "" {
		return true
	}
	nonSpace := 0
	for _, r := range compact {
		if !unicode.IsSpace(r) {
			nonSpace++
		}
	}
	if nonSpace < 6 {
		return true
	}
	if isConfirmationPrompt(compact) {
		return true
	}
	return isOnlyImagePlaceholders(compact)
}

var confirmationPrompts = map[string]struct{}{
	"ok": {}, "okay": {}, "yes": {}, "no": {}, "lgtm": {}, "continue": {}, "go": {}, "done": {}, "thanks": {},
	"收到": {}, "好的": {}, "好": {}, "行": {}, "继续": {}, "嗯": {}, "可以": {}, "没问题": {}, "谢谢": {},
	"继续吧": {}, "开始吧": {},
}

func isConfirmationPrompt(text string) bool {
	normalized := strings.ToLower(strings.TrimSpace(text))
	normalized = strings.TrimRightFunc(normalized, func(r rune) bool {
		switch r {
		case '.', ',', '!', '?', '~', '。', '，', '！', '？', '～', ';', '；', ':', '：':
			return true
		default:
			return false
		}
	})
	normalized = strings.TrimSpace(normalized)
	_, ok := confirmationPrompts[normalized]
	return ok
}

func isOnlyImagePlaceholders(text string) bool {
	s := strings.TrimSpace(text)
	if s == "" {
		return false
	}
	found := false
	for len(s) > 0 {
		if s[0] != '[' {
			return false
		}
		closeIndex := strings.IndexByte(s, ']')
		if closeIndex < 0 {
			return false
		}
		token := strings.ToLower(strings.TrimSpace(s[1:closeIndex]))
		switch {
		case token == "image":
			found = true
		case strings.HasPrefix(token, "image #"):
			rest := strings.TrimSpace(strings.TrimPrefix(token, "image #"))
			if rest == "" {
				return false
			}
			for _, r := range rest {
				if r < '0' || r > '9' {
					return false
				}
			}
			found = true
		default:
			return false
		}
		s = strings.TrimSpace(s[closeIndex+1:])
	}
	return found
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
		state := make(map[string]string, len(b.state))
		for k, v := range b.state {
			state[k] = v
		}
		// Reserve the same JSON budget for every prompt so card groupings
		// cannot move as the prompt changes.
		state["user_prompt"] = ""
		raw, err := json.Marshal(map[string]any{
			"model":     model,
			"state":     state,
			"questions": b.questions,
		})
		if err != nil {
			return 0, err
		}
		return len(raw) + 6*topicRoutePromptBytes, nil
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

func formatRoutedTopicsContext(cards []MemoryTopicCard, hits []TopicRouteHit, maxBytes int) ([]MemoryTopicCard, []TopicRouteHit, string) {
	if len(cards) == 0 {
		return nil, nil, ""
	}
	if maxBytes <= 0 {
		maxBytes = topicRouteInjectBytes
	}
	const header = "<dura-memory>\n以下是根据当前提问按需补注的相关主题档案（本会话内冻结，后续轮次不再重复注入）：\n"
	const footer = "\n需要下钻某主题详档或原始来龙去脉时用 memory_recall（query 检索，target 读取全文）。\n</dura-memory>"
	byteBudget := maxBytes - len(footer)

	var b strings.Builder
	b.WriteString(header)
	var admitted []MemoryTopicCard
	var admittedHits []TopicRouteHit
	for i, card := range cards {
		body := strings.TrimSpace(card.Body)
		if body == "" {
			continue
		}
		var sec strings.Builder
		hit := hits[i]
		fmt.Fprintf(&sec, "\n### %s（%s · 主题路由 %.2f）\n\n%s\n", card.Title, card.ReadKey, hit.Score, body)
		secText := sec.String()
		if b.Len()+len(secText) > byteBudget {
			continue
		}
		b.WriteString(secText)
		admitted = append(admitted, card)
		admittedHits = append(admittedHits, hit)
	}
	if len(admitted) == 0 {
		return nil, nil, ""
	}
	b.WriteString(footer)
	return admitted, admittedHits, b.String()
}
