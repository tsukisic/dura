package memory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	boardPreambleHeading = "_preamble"
	boardDefaultMaxSteps = 12
)

// docSection is one top-level "## <Heading>" section inside a Markdown memory
// document. Subheadings (### / ####), lists, and fenced code blocks stay inside
// Body untouched.
type docSection struct {
	Heading string
	Body    string
}

// sectionDoc is the fence-aware structural view shared by the Stage 2 scoped
// section board, Topic Map synchronizer, and structure validators.
type sectionDoc struct {
	Title    string
	Preamble string
	Sections []docSection
}

type markdownFence struct {
	char byte
	size int
}

// matchFenceLine recognizes CommonMark-style fenced code block delimiters
// (up to 3 leading spaces followed by >=3 backticks or tildes).
func matchFenceLine(line string) (char byte, size int, rest string, ok bool) {
	trimmedLeft := strings.TrimLeft(line, " ")
	if len(line)-len(trimmedLeft) > 3 || len(trimmedLeft) < 3 {
		return 0, 0, "", false
	}
	ch := trimmedLeft[0]
	if ch != '`' && ch != '~' {
		return 0, 0, "", false
	}
	n := 0
	for n < len(trimmedLeft) && trimmedLeft[n] == ch {
		n++
	}
	if n < 3 {
		return 0, 0, "", false
	}
	return ch, n, trimmedLeft[n:], true
}

func stepFence(active *markdownFence, line string) *markdownFence {
	ch, n, rest, ok := matchFenceLine(line)
	if !ok {
		return active
	}
	if active == nil {
		if ch == '`' && strings.ContainsRune(rest, '`') {
			return nil
		}
		return &markdownFence{char: ch, size: n}
	}
	if ch == active.char && n >= active.size && strings.TrimSpace(rest) == "" {
		return nil
	}
	return active
}

// hasUnclosedFence reports whether md ends inside an unclosed fenced code block.
func hasUnclosedFence(md string) bool {
	normalized := strings.ReplaceAll(md, "\r\n", "\n")
	var fence *markdownFence
	for _, line := range strings.Split(normalized, "\n") {
		fence = stepFence(fence, line)
	}
	return fence != nil
}

// parseSectionDoc splits a Markdown document into title, optional preamble, and
// ordered top-level "## " sections while ignoring headings inside fenced code
// blocks.
func parseSectionDoc(md, fallbackTitle string) sectionDoc {
	normalized := strings.ReplaceAll(strings.TrimSpace(md), "\r\n", "\n")
	doc := sectionDoc{Title: strings.TrimSpace(fallbackTitle)}
	if normalized == "" {
		return doc
	}

	var (
		fence       *markdownFence
		hasTitle    bool
		inSection   bool
		preambleBuf []string
		curHeading  string
		curLines    []string
	)
	flushSection := func() {
		if !inSection {
			return
		}
		doc.Sections = append(doc.Sections, docSection{
			Heading: curHeading,
			Body:    strings.TrimSpace(strings.Join(curLines, "\n")),
		})
		curHeading = ""
		curLines = nil
	}

	for _, line := range strings.Split(normalized, "\n") {
		if fence != nil {
			if inSection {
				curLines = append(curLines, line)
			} else {
				preambleBuf = append(preambleBuf, line)
			}
			fence = stepFence(fence, line)
			continue
		}
		if next := stepFence(nil, line); next != nil {
			fence = next
			if inSection {
				curLines = append(curLines, line)
			} else {
				preambleBuf = append(preambleBuf, line)
			}
			continue
		}

		trimmed := strings.TrimSpace(line)
		if !inSection && !hasTitle && len(preambleBuf) == 0 && strings.HasPrefix(trimmed, "# ") && !strings.HasPrefix(trimmed, "## ") {
			if title := strings.TrimSpace(strings.TrimPrefix(trimmed, "# ")); title != "" {
				doc.Title = title
				hasTitle = true
				continue
			}
		}
		if strings.HasPrefix(trimmed, "## ") && !strings.HasPrefix(trimmed, "### ") {
			flushSection()
			inSection = true
			curHeading = strings.TrimSpace(strings.TrimPrefix(trimmed, "## "))
			continue
		}
		if inSection {
			curLines = append(curLines, line)
		} else {
			preambleBuf = append(preambleBuf, line)
		}
	}
	flushSection()
	doc.Preamble = strings.TrimSpace(strings.Join(preambleBuf, "\n"))
	return doc
}

func (d sectionDoc) Render() string {
	var parts []string
	if title := strings.TrimSpace(d.Title); title != "" {
		parts = append(parts, "# "+title)
	}
	if preamble := strings.TrimSpace(d.Preamble); preamble != "" {
		parts = append(parts, preamble)
	}
	for _, sec := range d.Sections {
		heading := strings.TrimSpace(sec.Heading)
		if heading == "" {
			continue
		}
		body := strings.TrimSpace(sec.Body)
		if body == "" {
			parts = append(parts, "## "+heading)
		} else {
			parts = append(parts, "## "+heading+"\n\n"+body)
		}
	}
	return strings.TrimSpace(strings.Join(parts, "\n\n"))
}

// sectionMeta is the optional inline metadata comment at the top of a
// section body: <!-- key: family/kebab-case rev: 2 review_after: 2027-03-01 -->
type sectionMeta struct {
	Key         string
	Rev         int
	ReviewAfter string
}

type expiredReviewSection struct {
	Heading     string
	Key         string
	ReviewAfter string
}

func normalizeSectionTopicKey(raw string) string {
	raw = strings.ToLower(strings.TrimSpace(raw))
	if raw == "" {
		return ""
	}
	parts := strings.Split(raw, "/")
	if len(parts) != 2 {
		return ""
	}
	cleanSegment := func(seg string) string {
		var b strings.Builder
		prevDash := false
		for _, r := range seg {
			switch {
			case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
				b.WriteRune(r)
				prevDash = false
			case r == '-' || r == '_' || r == ' ' || r == '.' || r == '\t':
				if b.Len() > 0 && !prevDash {
					b.WriteByte('-')
					prevDash = true
				}
			}
		}
		return strings.Trim(b.String(), "-")
	}
	family := cleanSegment(parts[0])
	slug := cleanSegment(parts[1])
	if family == "" || slug == "" {
		return ""
	}
	return family + "/" + slug
}

func normalizeReviewAfter(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	at, err := time.Parse("2006-01-02", raw)
	if err != nil {
		return ""
	}
	return at.Format("2006-01-02")
}

// splitLeadingMetaComment peels one leading metadata HTML comment off body.
func splitLeadingMetaComment(body string) (inner, rest string, ok bool) {
	trimmed := strings.TrimLeft(body, "\r\n \t")
	if !strings.HasPrefix(trimmed, "<!--") {
		return "", "", false
	}
	end := strings.Index(trimmed, "-->")
	if end < 0 {
		return "", "", false
	}
	inner = strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(trimmed[:end+3], "<!--"), "-->"))
	if !looksLikeSectionMetaInner(inner) {
		return "", "", false
	}
	rest = strings.TrimLeft(trimmed[end+3:], "\r\n \t")
	return inner, rest, true
}

func looksLikeSectionMetaInner(inner string) bool {
	for _, field := range strings.Fields(inner) {
		label, _, found := strings.Cut(field, ":")
		if !found {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(label)) {
		case "key", "rev", "review_after":
			return true
		}
	}
	return false
}

func parseSectionMetaInner(inner string) sectionMeta {
	var meta sectionMeta
	fields := strings.Fields(inner)
	for i := 0; i < len(fields); i++ {
		label, value, found := strings.Cut(fields[i], ":")
		if !found {
			continue
		}
		label = strings.ToLower(strings.TrimSpace(label))
		value = strings.TrimSpace(value)
		if value == "" && i+1 < len(fields) && !strings.Contains(fields[i+1], ":") {
			value = fields[i+1]
			i++
		}
		switch label {
		case "key":
			if key := normalizeSectionTopicKey(value); key != "" {
				meta.Key = key
			}
		case "rev":
			if n, err := strconv.Atoi(strings.TrimSpace(value)); err == nil && n > 0 {
				meta.Rev = n
			}
		case "review_after":
			if date := normalizeReviewAfter(value); date != "" {
				meta.ReviewAfter = date
			}
		}
	}
	return meta
}

func parseSectionMeta(body string) sectionMeta {
	inner, _, ok := splitLeadingMetaComment(body)
	if !ok {
		return sectionMeta{}
	}
	return parseSectionMetaInner(inner)
}

func formatSectionMeta(meta sectionMeta) string {
	var parts []string
	if key := normalizeSectionTopicKey(meta.Key); key != "" {
		parts = append(parts, "key: "+key)
	}
	if meta.Rev > 0 {
		parts = append(parts, fmt.Sprintf("rev: %d", meta.Rev))
	}
	if date := normalizeReviewAfter(meta.ReviewAfter); date != "" {
		parts = append(parts, "review_after: "+date)
	}
	if len(parts) == 0 {
		return ""
	}
	return "<!-- " + strings.Join(parts, " ") + " -->"
}

func stripSectionMeta(body string) string {
	current := strings.TrimSpace(body)
	for {
		_, rest, ok := splitLeadingMetaComment(current)
		if !ok {
			break
		}
		current = strings.TrimSpace(rest)
	}
	return current
}

// scanExpiredReviewSections returns sections whose review_after date is
// strictly before today's date (now in YYYY-MM-DD).
func scanExpiredReviewSections(md string, now time.Time) []expiredReviewSection {
	doc := parseSectionDoc(md, "")
	today := now.Format("2006-01-02")
	var out []expiredReviewSection
	for _, sec := range doc.Sections {
		meta := parseSectionMeta(sec.Body)
		if meta.ReviewAfter == "" {
			continue
		}
		if meta.ReviewAfter < today {
			out = append(out, expiredReviewSection{
				Heading:     sec.Heading,
				Key:         meta.Key,
				ReviewAfter: meta.ReviewAfter,
			})
		}
	}
	return out
}

func normalizeSectionKey(heading string) string {
	h := strings.TrimSpace(heading)
	for strings.HasPrefix(h, "#") {
		h = strings.TrimSpace(strings.TrimPrefix(h, "#"))
	}
	return strings.ToLower(strings.TrimSpace(h))
}

func cleanSectionHeading(heading string) string {
	h := strings.TrimSpace(heading)
	for strings.HasPrefix(h, "#") {
		h = strings.TrimSpace(strings.TrimPrefix(h, "#"))
	}
	return strings.TrimSpace(h)
}

func (d sectionDoc) findSection(heading string, aliasGroup []string) int {
	key := normalizeSectionKey(heading)
	if key == "" {
		return -1
	}
	for i, sec := range d.Sections {
		if normalizeSectionKey(sec.Heading) == key {
			return i
		}
	}
	if len(aliasGroup) > 0 && slices.Contains(aliasGroup, key) {
		for i, sec := range d.Sections {
			if slices.Contains(aliasGroup, normalizeSectionKey(sec.Heading)) {
				return i
			}
		}
	}
	return -1
}

type boardConfig struct {
	Label             string
	FallbackTitle     string
	RequiredSections  []string // normalized lowercase headings that cannot be deleted
	TopicMapAliases   []string // normalized lowercase headings treated as one logical Topic Map slot
	TargetBytes       int      // hysteresis low watermark once compacting latches
	TriggerBytes      int      // hysteresis high watermark that latches compacting
	HardBytes         int      // absolute upper bound enforced before publishing
	MaxSteps          int
	RequireEditOrNote bool
	MergeSourceSlugs  []string
	Normalize         func(string) string
	MeasureBytes      func(string) int
	Validate          func(string) error
}

type boardSectionStat struct {
	Heading string `json:"heading"`
	Bytes   int    `json:"bytes"`
	Pct     int    `json:"pct"`
}

type boardBudgetReport struct {
	TotalBytes      int                `json:"total_bytes"`
	TriggerBytes    int                `json:"trigger_bytes"`
	TargetBytes     int                `json:"target_bytes"`
	HardBytes       int                `json:"hard_bytes"`
	Compacting      bool               `json:"compacting"`
	Status          string             `json:"status"`
	DeltaToTarget   int                `json:"delta_to_target,omitempty"`
	Step            int                `json:"step,omitempty"`
	MaxSteps        int                `json:"max_steps,omitempty"`
	RemainingSteps  int                `json:"remaining_steps,omitempty"`
	Hint            string             `json:"hint,omitempty"`
	Sections        []boardSectionStat `json:"sections"`
	LargestSections []boardSectionStat `json:"largest_sections"`
}

type sectionBoard struct {
	cfg         boardConfig
	doc         sectionDoc
	compacting  bool
	edited      bool
	finished    bool
	finalResult string
	currentStep int
}

func newSectionBoard(initialMD string, cfg boardConfig) *sectionBoard {
	if cfg.MaxSteps <= 0 {
		cfg.MaxSteps = boardDefaultMaxSteps
	}
	if cfg.MeasureBytes == nil {
		cfg.MeasureBytes = func(s string) int { return len(strings.TrimSpace(s)) }
	}
	b := &sectionBoard{
		cfg: cfg,
		doc: parseSectionDoc(initialMD, cfg.FallbackTitle),
	}
	b.updateLatch()
	return b
}

func (b *sectionBoard) renderedFinal() string {
	out := b.doc.Render()
	if b.cfg.Normalize != nil {
		out = b.cfg.Normalize(out)
	}
	return strings.TrimSpace(out)
}

func (b *sectionBoard) measureFinal() (string, int) {
	finalText := b.renderedFinal()
	return finalText, b.cfg.MeasureBytes(finalText)
}

func (b *sectionBoard) updateLatch() (string, int) {
	finalText, n := b.measureFinal()
	if b.cfg.TriggerBytes > 0 && n > b.cfg.TriggerBytes {
		b.compacting = true
	}
	return finalText, n
}

func (b *sectionBoard) budgetReport() boardBudgetReport {
	finalText, total := b.updateLatch()
	// Parse finalText so section stats reflect post-Normalize content (e.g. synced Topic Map).
	view := parseSectionDoc(finalText, b.cfg.FallbackTitle)
	stats := make([]boardSectionStat, 0, len(view.Sections)+1)
	if p := strings.TrimSpace(view.Preamble); p != "" {
		pct := 0
		if total > 0 {
			pct = len(p) * 100 / total
		}
		stats = append(stats, boardSectionStat{Heading: boardPreambleHeading, Bytes: len(p), Pct: pct})
	}
	for _, sec := range view.Sections {
		secBytes := len("## " + sec.Heading)
		if sec.Body != "" {
			secBytes += 2 + len(sec.Body)
		}
		pct := 0
		if total > 0 {
			pct = secBytes * 100 / total
		}
		stats = append(stats, boardSectionStat{Heading: sec.Heading, Bytes: secBytes, Pct: pct})
	}
	largest := append([]boardSectionStat(nil), stats...)
	sort.Slice(largest, func(i, j int) bool {
		if largest[i].Bytes != largest[j].Bytes {
			return largest[i].Bytes > largest[j].Bytes
		}
		return largest[i].Heading < largest[j].Heading
	})
	if len(largest) > 3 {
		largest = largest[:3]
	}

	status := "ok"
	delta := 0
	switch {
	case b.cfg.HardBytes > 0 && total > b.cfg.HardBytes:
		status = "over_hard_limit"
		delta = max(0, total-b.cfg.TargetBytes)
	case b.compacting && b.cfg.TargetBytes > 0 && total > b.cfg.TargetBytes:
		status = "need_compact"
		delta = total - b.cfg.TargetBytes
	}

	remaining := 0
	if b.cfg.MaxSteps > 0 {
		remaining = max(0, b.cfg.MaxSteps-b.currentStep)
	}
	hint := ""
	switch {
	case b.currentStep > 0 && remaining == 1:
		hint = "下一轮是最后一步：请一次性并行精简最胖板块并在同一轮末尾调用 finish，否则本轮全部改动将作废。"
	case b.currentStep > 0 && remaining > 1 && remaining <= 3 && status != "ok":
		hint = fmt.Sprintf("仅剩 %d 步：请在同一轮并行调用多个 upsert_section/delete_section 一次性大刀精简至 ≤%dB，不要每轮只改 1 个小板块，并务必预留步骤调用 finish。", remaining, b.cfg.TargetBytes)
	case status == "need_compact" && b.currentStep > 0:
		hint = fmt.Sprintf("已触发滞回精简：请在同一轮并行删并 2–4 个最胖/过时板块，一次性压至 ≤%dB 后调 finish。", b.cfg.TargetBytes)
	}

	return boardBudgetReport{
		TotalBytes:      total,
		TriggerBytes:    b.cfg.TriggerBytes,
		TargetBytes:     b.cfg.TargetBytes,
		HardBytes:       b.cfg.HardBytes,
		Compacting:      b.compacting,
		Status:          status,
		DeltaToTarget:   delta,
		Step:            b.currentStep,
		MaxSteps:        b.cfg.MaxSteps,
		RemainingSteps:  remaining,
		Hint:            hint,
		Sections:        stats,
		LargestSections: largest,
	}
}

func (b *sectionBoard) formatBudgetText() string {
	rep := b.budgetReport()
	var sb strings.Builder
	fmt.Fprintf(&sb, "当前最终落盘大小：%d UTF-8 字节（触发精简线 %dB / 精简目标 %dB / 硬上限 %dB，状态：%s",
		rep.TotalBytes, rep.TriggerBytes, rep.TargetBytes, rep.HardBytes, rep.Status)
	if rep.Compacting {
		fmt.Fprintf(&sb, "，滞回精简已锁存：需压至 ≤%dB", rep.TargetBytes)
	}
	sb.WriteString("）\n")
	if len(rep.Sections) > 0 {
		sb.WriteString("各板块字节分布：")
		parts := make([]string, 0, len(rep.Sections))
		for _, s := range rep.Sections {
			parts = append(parts, fmt.Sprintf("%s=%dB(%d%%)", s.Heading, s.Bytes, s.Pct))
		}
		sb.WriteString(strings.Join(parts, "，") + "\n")
	}
	if len(rep.LargestSections) > 0 && rep.Status != "ok" {
		top := make([]string, 0, len(rep.LargestSections))
		for _, s := range rep.LargestSections {
			top = append(top, fmt.Sprintf("%s(%dB)", s.Heading, s.Bytes))
		}
		fmt.Fprintf(&sb, "最胖板块 Top 3：%s\n", strings.Join(top, "、"))
	}
	return strings.TrimSpace(sb.String())
}

func (b *sectionBoard) isRequired(heading string) bool {
	key := normalizeSectionKey(heading)
	if key == "" {
		return false
	}
	if slices.Contains(b.cfg.RequiredSections, key) {
		return true
	}
	return len(b.cfg.TopicMapAliases) > 0 && slices.Contains(b.cfg.TopicMapAliases, key)
}

func (b *sectionBoard) tools() []Tool {
	return []Tool{
		{
			Name:        "upsert_section",
			Description: "新增或替换文档中的一个顶层二级标题板块（## <heading>）。若需编辑或精简开头标题下方的无标题前导段，可将 heading 设为 \"_preamble\"。工具返回最新精确字节账单。",
			Parameters: json.RawMessage(`{
				"type": "object",
				"properties": {
					"heading": {"type": "string", "description": "二级标题名（不含 ## 前缀），或 \"_preamble\" 表示前导段"},
					"body": {"type": "string", "description": "该板块的完整 Markdown 正文（不含 ## 标题行本身）"},
					"after_heading": {"type": "string", "description": "可选：仅当新建板块时指定插入到哪个已有板块之后"},
					"topic_key": {"type": "string", "description": "可选：稳定节标识（小写 family/kebab-case，如 arch/route-threshold），标题微调时仍按 key 原地演化并递增 rev"},
					"review_after": {"type": "string", "description": "可选：YYYY-MM-DD 复核日期；传 none/clear 可清除"}
				},
				"required": ["heading", "body"]
			}`),
			Run: b.runUpsertSection,
		},
		{
			Name:        "delete_section",
			Description: "删除一个已过时或已合并的二级标题板块（或传 \"_preamble\" 清空前导段）。核心必需板块不可删除。工具返回最新精确字节账单。",
			Parameters: json.RawMessage(`{
				"type": "object",
				"properties": {
					"heading": {"type": "string", "description": "要删除的二级标题名（不含 ## 前缀），或 \"_preamble\""}
				},
				"required": ["heading"]
			}`),
			Run: b.runDeleteSection,
		},
		{
			Name:        "finish",
			Description: "校验并提交最终文档。完成所有必要增删改后必须显式调用本工具。若超滞回预算或校验不通过，会返回具体原因与实时字节账单供继续修补。",
			Parameters: json.RawMessage(`{
				"type": "object",
				"properties": {
					"no_change_reason": {"type": "string", "description": "可选：若本次零修改（尤其是合并来源卡时发现内容均已覆盖），必须填写逐源核对结论（点名每个来源 slug）"}
				}
			}`),
			Run: b.runFinish,
		},
	}
}

func (b *sectionBoard) runUpsertSection(_ context.Context, rawArgs string) (string, error) {
	if b.finished {
		return "", errors.New("画板已通过 finish 冻结，禁止继续修改")
	}
	var args struct {
		Heading      string  `json:"heading"`
		Body         string  `json:"body"`
		AfterHeading string  `json:"after_heading"`
		TopicKey     string  `json:"topic_key"`
		ReviewAfter  *string `json:"review_after"`
	}
	if err := json.Unmarshal([]byte(rawArgs), &args); err != nil {
		return "", fmt.Errorf("upsert_section 参数不是合法 JSON：%w", err)
	}
	rawHeading := strings.TrimSpace(args.Heading)
	if rawHeading == "" {
		return "", errors.New("upsert_section 缺少非空 heading")
	}
	body := strings.TrimSpace(args.Body)
	if strings.EqualFold(rawHeading, boardPreambleHeading) {
		b.doc.Preamble = body
		b.edited = true
		return marshalBoardResponse(map[string]any{
			"ok":      true,
			"action":  "upsert_section",
			"heading": boardPreambleHeading,
			"budget":  b.budgetReport(),
		})
	}
	heading := cleanSectionHeading(rawHeading)
	if heading == "" {
		return "", errors.New("upsert_section 的 heading 规范化后为空")
	}
	incomingMeta := parseSectionMeta(body)
	cleanBody := stripSectionMeta(body)
	explicitKey := normalizeSectionTopicKey(args.TopicKey)
	if explicitKey == "" {
		explicitKey = incomingMeta.Key
	}
	targetIdx := -1
	if explicitKey != "" {
		for i, sec := range b.doc.Sections {
			if parseSectionMeta(sec.Body).Key == explicitKey {
				targetIdx = i
				break
			}
		}
	}
	if targetIdx < 0 {
		targetIdx = b.doc.findSection(heading, b.cfg.TopicMapAliases)
	}
	var existingMeta sectionMeta
	existingBody := ""
	existingHeading := ""
	if targetIdx >= 0 {
		existingMeta = parseSectionMeta(b.doc.Sections[targetIdx].Body)
		existingBody = stripSectionMeta(b.doc.Sections[targetIdx].Body)
		existingHeading = b.doc.Sections[targetIdx].Heading
		if explicitKey != "" && existingMeta.Key != "" && existingMeta.Key != explicitKey {
			return "", fmt.Errorf("板块 %q 已绑定 topic_key=%q，不能以不同的 topic_key=%q 静默覆盖；请先删除旧板块或沿用原 topic_key", existingHeading, existingMeta.Key, explicitKey)
		}
	}
	newKey := explicitKey
	if newKey == "" {
		newKey = existingMeta.Key
	}
	newReviewAfter := existingMeta.ReviewAfter
	if targetIdx < 0 {
		newReviewAfter = incomingMeta.ReviewAfter
	}
	if args.ReviewAfter != nil {
		raw := strings.TrimSpace(*args.ReviewAfter)
		switch {
		case raw == "":
			// Empty string means "no change"; clearing requires none/clear.
		case strings.EqualFold(raw, "none") || strings.EqualFold(raw, "clear"):
			newReviewAfter = ""
		default:
			if date := normalizeReviewAfter(raw); date != "" {
				newReviewAfter = date
			}
		}
	} else if incomingMeta.ReviewAfter != "" {
		newReviewAfter = incomingMeta.ReviewAfter
	}
	newRev := existingMeta.Rev
	hasKey := newKey != ""
	if targetIdx >= 0 {
		changed := cleanBody != existingBody || heading != existingHeading
		switch {
		case hasKey && existingMeta.Key != newKey:
			newRev = 1
		case changed && hasKey:
			if existingMeta.Rev > 0 {
				newRev = existingMeta.Rev + 1
			} else {
				newRev = 1
			}
		case changed && !hasKey:
			newRev = 0
		case hasKey && existingMeta.Key == "":
			// First explicit key write even when body text is unchanged.
			newRev = 1
		}
	} else if hasKey {
		newRev = 1
	} else {
		newRev = 0
	}
	finalMeta := sectionMeta{Key: newKey, Rev: newRev, ReviewAfter: newReviewAfter}
	finalBody := cleanBody
	if metaLine := formatSectionMeta(finalMeta); metaLine != "" {
		if finalBody != "" {
			finalBody = metaLine + "\n\n" + finalBody
		} else {
			finalBody = metaLine
		}
	}
	if targetIdx >= 0 {
		if otherIdx := b.doc.findSection(heading, b.cfg.TopicMapAliases); otherIdx >= 0 && otherIdx != targetIdx {
			return marshalBoardResponse(map[string]any{
				"ok":     false,
				"error":  fmt.Sprintf("板块 %q 已存在（与 topic_key %q 匹配的原板块 %q 冲突）；请先 delete_section 合并旧板块，或沿用原标题", heading, newKey, existingHeading),
				"budget": b.budgetReport(),
			})
		}
		b.doc.Sections[targetIdx].Heading = heading
		b.doc.Sections[targetIdx].Body = finalBody
	} else {
		newSec := docSection{Heading: heading, Body: finalBody}
		insertAt := len(b.doc.Sections)
		if after := cleanSectionHeading(args.AfterHeading); after != "" {
			if afterIdx := b.doc.findSection(after, b.cfg.TopicMapAliases); afterIdx >= 0 {
				insertAt = afterIdx + 1
			}
		} else if len(b.doc.Sections) > 0 && !isTrailingSectionHeading(heading) {
			// Keep trailing open-items / pointer / Topic Map sections anchored at
			// the bottom by default so newly inserted content sections never get
			// appended after "## 未收口" or "## 指针".
			for insertAt > 0 && isTrailingSectionHeading(b.doc.Sections[insertAt-1].Heading) {
				insertAt--
			}
		}
		b.doc.Sections = slices.Insert(b.doc.Sections, insertAt, newSec)
	}
	b.edited = true
	resp := map[string]any{
		"ok":      true,
		"action":  "upsert_section",
		"heading": heading,
		"budget":  b.budgetReport(),
	}
	if newKey != "" {
		resp["topic_key"] = newKey
		resp["rev"] = newRev
	}
	if newReviewAfter != "" {
		resp["review_after"] = newReviewAfter
	}
	return marshalBoardResponse(resp)
}

func (b *sectionBoard) runDeleteSection(_ context.Context, rawArgs string) (string, error) {
	if b.finished {
		return "", errors.New("画板已通过 finish 冻结，禁止继续修改")
	}
	var args struct {
		Heading string `json:"heading"`
	}
	if err := json.Unmarshal([]byte(rawArgs), &args); err != nil {
		return "", fmt.Errorf("delete_section 参数不是合法 JSON：%w", err)
	}
	rawHeading := strings.TrimSpace(args.Heading)
	if rawHeading == "" {
		return "", errors.New("delete_section 缺少非空 heading")
	}
	if strings.EqualFold(rawHeading, boardPreambleHeading) {
		b.doc.Preamble = ""
		b.edited = true
		return marshalBoardResponse(map[string]any{
			"ok":      true,
			"action":  "delete_section",
			"heading": boardPreambleHeading,
			"budget":  b.budgetReport(),
		})
	}
	heading := cleanSectionHeading(rawHeading)
	if b.isRequired(heading) {
		return marshalBoardResponse(map[string]any{
			"ok":     false,
			"error":  fmt.Sprintf("板块 %q 为核心必需板块，禁止删除（请改用 upsert_section 精简内容）", heading),
			"budget": b.budgetReport(),
		})
	}
	idx := b.doc.findSection(heading, b.cfg.TopicMapAliases)
	if idx < 0 {
		existing := make([]string, 0, len(b.doc.Sections))
		for _, s := range b.doc.Sections {
			existing = append(existing, s.Heading)
		}
		return marshalBoardResponse(map[string]any{
			"ok":                false,
			"error":             fmt.Sprintf("未找到板块 %q", heading),
			"existing_sections": existing,
			"budget":            b.budgetReport(),
		})
	}
	b.doc.Sections = slices.Delete(b.doc.Sections, idx, idx+1)
	b.edited = true
	return marshalBoardResponse(map[string]any{
		"ok":      true,
		"action":  "delete_section",
		"heading": heading,
		"budget":  b.budgetReport(),
	})
}

func (b *sectionBoard) runFinish(_ context.Context, rawArgs string) (string, error) {
	if b.finished {
		return marshalBoardResponse(map[string]any{
			"accepted": true,
			"frozen":   true,
			"budget":   b.budgetReport(),
		})
	}
	var args struct {
		NoChangeReason string `json:"no_change_reason"`
	}
	if strings.TrimSpace(rawArgs) != "" {
		if err := json.Unmarshal([]byte(rawArgs), &args); err != nil {
			return "", fmt.Errorf("finish 参数不是合法 JSON：%w", err)
		}
	}

	finalText, total := b.updateLatch()
	rep := b.budgetReport()

	// Guard 1: Merge/required-edit runs cannot silently commit with zero edits
	// unless the model provides an explicit per-source verification note.
	if b.cfg.RequireEditOrNote && !b.edited {
		reason := strings.TrimSpace(args.NoChangeReason)
		var missing []string
		lowerReason := strings.ToLower(reason)
		for _, slug := range b.cfg.MergeSourceSlugs {
			if !strings.Contains(lowerReason, strings.ToLower(slug)) {
				missing = append(missing, slug)
			}
		}
		if len(reason) < 12 || len(missing) > 0 {
			msg := "本轮包含待合并来源卡但尚未做任何编辑；请先用 upsert_section 吸收来源卡事实，或若确认来源卡事实已全部覆盖，请在 finish 的 no_change_reason 中逐一点名来源 slug 说明核对结论"
			if len(missing) > 0 {
				msg += fmt.Sprintf("（未点名来源：%s）", strings.Join(missing, "、"))
			}
			return marshalBoardResponse(map[string]any{
				"accepted": false,
				"error":    msg,
				"budget":   rep,
			})
		}
	}

	// Guard 2: Structural & domain validation.
	if b.cfg.Validate != nil {
		if err := b.cfg.Validate(finalText); err != nil {
			return marshalBoardResponse(map[string]any{
				"accepted": false,
				"error":    fmt.Sprintf("结构校验未通过：%s", err.Error()),
				"budget":   rep,
			})
		}
	}

	// Guard 3: Hard upper bound is never negotiable.
	if b.cfg.HardBytes > 0 && total > b.cfg.HardBytes {
		return marshalBoardResponse(map[string]any{
			"accepted": false,
			"error": fmt.Sprintf(
				"%s 最终落盘大小 %d 字节超过硬上限 %d 字节；请直接用 upsert_section / delete_section 精简最胖或过时板块，将总大小压至 ≤%d 字节后再调 finish。",
				b.cfg.Label, total, b.cfg.HardBytes, b.cfg.TargetBytes,
			),
			"budget": rep,
		})
	}

	// Guard 4: Latched hysteresis budget. Once > TriggerBytes is crossed, stay
	// in compacting mode until <= TargetBytes; only on the final allowed step
	// permit degraded acceptance if <= HardBytes to avoid deadlock.
	if b.compacting && b.cfg.TargetBytes > 0 && total > b.cfg.TargetBytes {
		if b.currentStep < b.cfg.MaxSteps {
			return marshalBoardResponse(map[string]any{
				"accepted": false,
				"error": fmt.Sprintf(
					"%s 已触发滞回精简（越过 %d 字节线），当前 %d 字节仍高于低水位目标 %d 字节（还需减少 %d 字节）。请继续合并/删除最胖或已过时板块（若有 _preamble 也可精简），压至 ≤%d 字节后再调 finish。",
					b.cfg.Label, b.cfg.TriggerBytes, total, b.cfg.TargetBytes, total-b.cfg.TargetBytes, b.cfg.TargetBytes,
				),
				"budget": rep,
			})
		}
		log.Printf(
			"memory board: degraded finish label=%q bytes=%d target=%d trigger=%d hard=%d step=%d/%d reason=final_step_above_target",
			b.cfg.Label, total, b.cfg.TargetBytes, b.cfg.TriggerBytes, b.cfg.HardBytes, b.currentStep, b.cfg.MaxSteps,
		)
	}

	b.finished = true
	b.finalResult = finalText
	return marshalBoardResponse(map[string]any{
		"accepted": true,
		"budget":   rep,
	})
}

func isTrailingSectionHeading(heading string) bool {
	key := normalizeSectionKey(heading)
	switch key {
	case "指针", "topic map", "what's in memory",
		"未收口", "尚未收口", "尚未处理完", "待收口", "待处理", "待确认", "未完事项", "open items":
		return true
	}
	return strings.HasPrefix(key, "未收口") || strings.HasPrefix(key, "尚未处理")
}

func marshalBoardResponse(v any) (string, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// editMarkdownWithBoard runs a closed in-memory section editor tool loop for
// one topic card or memory_summary.md. The model edits sections directly and
// receives exact UTF-8 byte accounting after every mutation, eliminating full
// document rewrites and CoT byte-counting.
func editMarkdownWithBoard(
	ctx context.Context,
	client *ChatClient,
	systemPrompt string,
	userPrompt string,
	initialMD string,
	cfg boardConfig,
) (string, int, error) {
	if client == nil {
		return "", 0, errors.New("缺少模型客户端")
	}
	board := newSectionBoard(initialMD, cfg)
	fullUser := strings.TrimSpace(userPrompt) + "\n\n## 当前画板字节账单（由程序精确计量，请勿在思考中手算字节数）\n\n" + board.formatBudgetText()

	result, err := client.RunToolLoop(ctx, []ChatMessage{
		{Role: "system", Content: systemPrompt},
		{Role: "user", Content: fullUser},
	}, board.tools(), toolLoopOptions{
		MaxStep: board.cfg.MaxSteps,
		OnStepStart: func(step, _ int) {
			board.currentStep = step
		},
		StopWhen: func() bool {
			return board.finished
		},
		OnNoToolCall: func(reply ChatMessage, step, maxStep int) (string, bool, error) {
			if board.finished {
				return "", true, nil
			}
			if step >= maxStep {
				return "", true, fmt.Errorf("%s 编辑未通过 finish 工具提交（模型以纯文本结束，未落盘）", board.cfg.Label)
			}
			hint := "你直接输出了纯文本而未调用画板工具，文档不会生效。请使用 upsert_section / delete_section 修改需要变动的板块，并显式调用 finish 工具完成校验与提交。\n\n" + board.formatBudgetText()
			if strings.TrimSpace(reply.Content) == "" {
				hint = "收到空回复且未调用工具。请使用画板工具修改板块并显式调用 finish 提交。\n\n" + board.formatBudgetText()
			}
			return hint, false, nil
		},
	})
	if err != nil {
		return "", result.Steps, fmt.Errorf("%s 编辑失败：%w", board.cfg.Label, err)
	}
	finalized := false
	finishOnly := func(b *sectionBoard) Tool {
		for _, t := range b.tools() {
			if t.Name == "finish" {
				return t
			}
		}
		return Tool{}
	}
	if !board.finished && result.Exhausted && board.edited {
		finalText, total := board.measureFinal()
		valid := board.cfg.Validate == nil || board.cfg.Validate(finalText) == nil
		if valid && (board.cfg.HardBytes <= 0 || total <= board.cfg.HardBytes) {
			// Grant one explicit finish-only confirmation turn so a model that spent
			// its last edit step shrinking into <= HardBytes still commits explicitly
			// via finish() instead of discarding all edits.
			board.currentStep = board.cfg.MaxSteps
			finalMsgs := append(append([]ChatMessage(nil), result.Messages...), ChatMessage{
				Role: "user",
				Content: fmt.Sprintf(
					"编辑步数已用尽，当前文档已通过结构校验且在硬上限内（%d/%d 字节）。请立刻显式调用 finish 工具完成提交；不再接受继续编辑。",
					total, board.cfg.HardBytes,
				),
			})
			finalRes, finalErr := client.RunToolLoop(ctx, finalMsgs, []Tool{finishOnly(board)}, toolLoopOptions{
				MaxStep: 1,
				StopWhen: func() bool {
					return board.finished
				},
				OnNoToolCall: func(_ ChatMessage, _, _ int) (string, bool, error) {
					return "", true, fmt.Errorf("%s 终审步未调用 finish 工具提交（保留旧版本）", board.cfg.Label)
				},
			})
			result.Steps += finalRes.Steps
			if finalErr != nil {
				return "", result.Steps, fmt.Errorf("%s 编辑失败：%w", board.cfg.Label, finalErr)
			}
			finalized = board.finished
		}
	}
	if !board.finished && !finalized {
		_, total := board.measureFinal()
		if result.Exhausted {
			if board.cfg.HardBytes > 0 && total > board.cfg.HardBytes {
				return "", result.Steps, fmt.Errorf("%s 经 %d 步编辑后仍为 %d UTF-8 字节，超出硬上限 %d 字节（拒绝截断落盘，保留旧版本）",
					board.cfg.Label, result.Steps, total, board.cfg.HardBytes)
			}
			return "", result.Steps, fmt.Errorf("%s 耗尽最大步数 %d 仍未通过 finish 提交（当前 %d 字节，保留旧版本）",
				board.cfg.Label, board.cfg.MaxSteps, total)
		}
		return "", result.Steps, fmt.Errorf("%s 未通过 finish 提交（保留旧版本）", board.cfg.Label)
	}
	return board.finalResult, result.Steps, nil
}
