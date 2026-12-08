package memory

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// The watcher tests drive the semantic sentinel against a fixture Jev server:
// the answers are scripted per watcher id, so the assertions are about the
// state the check leaves behind, not about the prompt.

const watcherScope = "project:github.com/owner/repo"

// watcherFixture answers a batch Jev request by matching the condition it was
// asked about, so a test states "this condition gets that answer".
type watcherFixture struct {
	server  *httptest.Server
	calls   int
	mu      sync.Mutex
	answers map[string]watcherAnswer
	asked   []map[string]string
}

type watcherAnswer struct {
	choice    string
	certainty float64
}

func newWatcherFixture(t *testing.T) *watcherFixture {
	t.Helper()
	fixture := &watcherFixture{answers: map[string]watcherAnswer{}}
	fixture.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Model     string `json:"model"`
			Questions map[string]struct {
				Instructions map[string]string `json:"instructions"`
			} `json:"questions"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		fixture.mu.Lock()
		defer fixture.mu.Unlock()
		fixture.calls++
		if request.Model != defaultJevModel {
			t.Errorf("model = %q", request.Model)
		}
		answers := map[string]any{}
		for id, question := range request.Questions {
			condition := question.Instructions["condition"]
			fixture.asked = append(fixture.asked, map[string]string{
				"condition": condition, "head": question.Instructions["head"],
				"events": question.Instructions["events"], "scope": question.Instructions["scope"]})
			answer, ok := fixture.answers[condition]
			if !ok {
				answer = watcherAnswer{choice: "insufficient", certainty: .9}
			}
			probabilities := map[string]float64{}
			for _, choice := range []string{"met", "not_met", "insufficient"} {
				if choice == answer.choice {
					probabilities[choice] = answer.certainty
				} else if rest := (1 - answer.certainty) / 2; rest > 0 {
					probabilities[choice] = rest
				}
			}
			answers[id] = map[string]any{"type": "choice", "choice": answer.choice,
				"confidence": answer.certainty, "probabilities": probabilities}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"model": defaultJevModel, "answers": answers})
	}))
	t.Cleanup(fixture.server.Close)
	return fixture
}

func (f *watcherFixture) answer(condition string, a watcherAnswer) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answers[condition] = a
}

func (f *watcherFixture) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// watcherEngine is an engine with the fixture Jev endpoint and a recording
// notifier, so no test posts a macOS notification. The returned function is the
// titles notified so far.
func watcherEngine(t *testing.T, fixture *watcherFixture) (*MemoryEngine, func() []string) {
	t.Helper()
	engine, _, _ := testEngine(t)
	engine.JevEndpoint = fixture.server.URL
	engine.JevHTTPClient = fixture.server.Client()
	var mu sync.Mutex
	var notifications []string
	engine.Notifier = func(_ context.Context, title, _ string) error {
		mu.Lock()
		defer mu.Unlock()
		notifications = append(notifications, title)
		return nil
	}
	return engine, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(notifications)
	}
}

// seedWatcherScope gives the watcher something to judge: an active head.
func seedWatcherScope(t *testing.T, store *Store, content string) {
	t.Helper()
	seedMemory(t, store, "m_phase", []seedRevision{{
		id: "ph1", scope: watcherScope, title: "一阶段结论", status: "active",
		content: content, from: "2026-11-27T11:00:00Z",
	}}, nil)
}

func TestWatcherDoesNotFireOnNotMet(t *testing.T) {
	fixture := newWatcherFixture(t)
	engine, notified := watcherEngine(t, fixture)
	seedWatcherScope(t, engine.store, "一阶段仍在进行：迁移脚本刚写完，回归测试还没跑")
	engine.now = func() time.Time { return mustTime(t, "2026-11-27T12:00:00Z") }
	if _, err := engine.AddWatcher(WatcherInput{Kind: "inbox", Scope: watcherScope,
		Name: "一阶段完成", Condition: "项目一阶段完成后提醒复盘"}); err != nil {
		t.Fatal(err)
	}
	fixture.answer("项目一阶段完成后提醒复盘", watcherAnswer{choice: "not_met", certainty: .93})

	report, err := engine.CheckWatchers(context.Background(), WatcherCheckInput{})
	if err != nil {
		t.Fatal(err)
	}
	if report.Candidates != 1 || report.Judged != 1 || report.Triggered != 0 {
		t.Fatalf("report: %+v", report)
	}
	if report.Judgements[0].Choice != "not_met" || report.Judgements[0].Triggered {
		t.Fatalf("judgement: %+v", report.Judgements[0])
	}
	if items, err := engine.ListInbox("pending", 50); err != nil || len(items) != 0 {
		t.Fatalf("not_met wrote inbox: %+v %v", items, err)
	}
	if got := notified(); len(got) != 0 {
		t.Fatalf("not_met notified: %v", got)
	}
	// The state records the check so the next pass has history.
	var state, lastFired string
	var enabled int
	if err := engine.store.db.QueryRow(`SELECT COALESCE(state_json, ''), COALESCE(last_fired_at, ''), enabled
		FROM watchers`).Scan(&state, &lastFired, &enabled); err != nil {
		t.Fatal(err)
	}
	if lastFired != "" || enabled != 1 || !strings.Contains(state, "not_met") {
		t.Fatalf("state after not_met: state=%s lastFired=%q enabled=%d", state, lastFired, enabled)
	}
}

func TestWatcherDoesNotFireOnInsufficientOrLowCertainty(t *testing.T) {
	fixture := newWatcherFixture(t)
	engine, notified := watcherEngine(t, fixture)
	seedWatcherScope(t, engine.store, "一些与条件无关的笔记")
	engine.now = func() time.Time { return mustTime(t, "2026-11-27T12:00:00Z") }
	if _, err := engine.AddWatcher(WatcherInput{Kind: "inbox", Scope: watcherScope,
		Name: "证据不足", Condition: "证据不足的条件"}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.AddWatcher(WatcherInput{Kind: "notify", Scope: watcherScope,
		Name: "低置信度", Condition: "低置信度的条件"}); err != nil {
		t.Fatal(err)
	}
	fixture.answer("证据不足的条件", watcherAnswer{choice: "insufficient", certainty: .9})
	fixture.answer("低置信度的条件", watcherAnswer{choice: "met", certainty: .55})

	report, err := engine.CheckWatchers(context.Background(), WatcherCheckInput{})
	if err != nil {
		t.Fatal(err)
	}
	if report.Candidates != 2 || report.Triggered != 0 {
		t.Fatalf("report: %+v", report)
	}
	byCondition := map[string]WatcherJudgement{}
	for _, judgement := range report.Judgements {
		byCondition[judgement.Name] = judgement
	}
	if got := byCondition["证据不足"].Choice; got != "insufficient" {
		t.Fatalf("insufficient judgement: %+v", byCondition["证据不足"])
	}
	low := byCondition["低置信度"]
	if low.Choice != "met" || low.Triggered || low.Certainty > .6 || !strings.Contains(low.Why, "低于阈值") {
		t.Fatalf("low-certainty met fired: %+v", low)
	}
	if items, err := engine.ListInbox("pending", 50); err != nil || len(items) != 0 {
		t.Fatalf("inbox: %+v %v", items, err)
	}
	if got := notified(); len(got) != 0 {
		t.Fatalf("notify fired on a weak judgement: %v", got)
	}
	// The threshold is the gate, not the model: the same answer fires when the
	// caller lowers it, which shows the 0.75 default is what held it back.
	report, err = engine.CheckWatchers(context.Background(), WatcherCheckInput{Threshold: .5})
	if err != nil {
		t.Fatal(err)
	}
	if report.Triggered != 1 {
		t.Fatalf("lowered threshold: %+v", report)
	}
}

func TestWatcherFiresOnceNotifiesAndWritesInbox(t *testing.T) {
	fixture := newWatcherFixture(t)
	engine, notified := watcherEngine(t, fixture)
	seedWatcherScope(t, engine.store, "一阶段完成：迁移脚本已上线，回归测试全绿")
	engine.now = func() time.Time { return mustTime(t, "2026-11-27T12:00:00Z") }
	condition := "项目一阶段完成后提醒复盘"
	watcher, err := engine.AddWatcher(WatcherInput{Kind: "notify", Scope: watcherScope,
		Name: "一阶段复盘", Condition: condition, Once: true})
	if err != nil {
		t.Fatal(err)
	}
	fixture.answer(condition, watcherAnswer{choice: "met", certainty: .92})

	report, err := engine.CheckWatchers(context.Background(), WatcherCheckInput{})
	if err != nil {
		t.Fatal(err)
	}
	if report.Triggered != 1 || report.Model != defaultJevModel {
		t.Fatalf("report: %+v", report)
	}
	judgement := report.Judgements[0]
	if !judgement.Triggered || judgement.Certainty != .92 || judgement.Choice != "met" {
		t.Fatalf("judgement: %+v", judgement)
	}
	if got := notified(); len(got) != 1 || got[0] != "一阶段复盘" {
		t.Fatalf("notifications: %v", got)
	}
	// once=true: the watcher disables itself, so a later pass cannot repeat.
	var enabled int
	var lastFired, state string
	if err := engine.store.db.QueryRow(`SELECT enabled, COALESCE(last_fired_at, ''), COALESCE(state_json, '')
		FROM watchers WHERE id = ?`, watcher.ID).Scan(&enabled, &lastFired, &state); err != nil {
		t.Fatal(err)
	}
	if enabled != 0 {
		t.Fatal("once watcher stayed enabled")
	}
	if lastFired != "2026-11-27T12:00:00Z" {
		t.Fatalf("lastFired = %q", lastFired)
	}
	for _, want := range []string{`"lastChoice":"met"`, `"lastCertainty":0.92`, `"lastCheckedAt"`, `"matchedSummary"`} {
		if !strings.Contains(state, want) {
			t.Fatalf("state_json missing %s: %s", want, state)
		}
	}
	// An already-disabled watcher is not even a candidate: zero model calls.
	fixture.answer(condition, watcherAnswer{choice: "met", certainty: .99})
	before := fixture.callCount()
	report, err = engine.CheckWatchers(context.Background(), WatcherCheckInput{})
	if err != nil {
		t.Fatal(err)
	}
	if report.Candidates != 0 || report.Triggered != 0 || fixture.callCount() != before {
		t.Fatalf("disabled watcher asked again: %+v calls=%d", report, fixture.callCount())
	}

	// The same state through the store, as the CLI sees it.
	watchers, err := engine.ListWatchers(watcherScope)
	if err != nil || len(watchers) != 1 || watchers[0].Enabled {
		t.Fatalf("watchers: %+v %v", watchers, err)
	}
}

func TestWatcherCooldownSuppressesRepeat(t *testing.T) {
	fixture := newWatcherFixture(t)
	engine, notified := watcherEngine(t, fixture)
	seedWatcherScope(t, engine.store, "一阶段完成：回归测试全绿")
	now := mustTime(t, "2026-11-27T12:00:00Z")
	engine.now = func() time.Time { return now }
	condition := "项目一阶段完成后提醒复盘"
	if _, err := engine.AddWatcher(WatcherInput{Kind: "inbox", Scope: watcherScope,
		Name: "一阶段复盘", Condition: condition, Cooldown: 3600}); err != nil {
		t.Fatal(err)
	}
	fixture.answer(condition, watcherAnswer{choice: "met", certainty: .9})

	first, err := engine.CheckWatchers(context.Background(), WatcherCheckInput{})
	if err != nil || first.Triggered != 1 || len(first.Inbox) != 1 {
		t.Fatalf("first check: %+v %v", first, err)
	}
	if got := notified(); len(got) != 0 {
		t.Fatalf("inbox watcher notified: %v", got)
	}
	// Inside the cooldown the watcher is not a candidate at all.
	engine.now = func() time.Time { return now.Add(10 * time.Minute) }
	calls := fixture.callCount()
	second, err := engine.CheckWatchers(context.Background(), WatcherCheckInput{})
	if err != nil {
		t.Fatal(err)
	}
	if second.Candidates != 0 || second.Triggered != 0 || fixture.callCount() != calls {
		t.Fatalf("cooldown: %+v calls=%d", second, fixture.callCount())
	}
	// Past it, the same condition fires again and the inbox has two items.
	engine.now = func() time.Time { return now.Add(61 * time.Minute) }
	third, err := engine.CheckWatchers(context.Background(), WatcherCheckInput{})
	if err != nil || third.Triggered != 1 {
		t.Fatalf("after cooldown: %+v %v", third, err)
	}
	items, err := engine.ListInbox("pending", 50)
	if err != nil || len(items) != 2 {
		t.Fatalf("inbox after cooldown: %+v %v", items, err)
	}
}

func TestWatcherDryRunWritesNothing(t *testing.T) {
	fixture := newWatcherFixture(t)
	engine, notified := watcherEngine(t, fixture)
	seedWatcherScope(t, engine.store, "一阶段完成：回归测试全绿")
	engine.now = func() time.Time { return mustTime(t, "2026-11-27T12:00:00Z") }
	if _, err := engine.AddWatcher(WatcherInput{Kind: "inbox", Scope: watcherScope,
		Name: "一阶段复盘", Condition: "项目一阶段完成后提醒复盘"}); err != nil {
		t.Fatal(err)
	}
	fixture.answer("项目一阶段完成后提醒复盘", watcherAnswer{choice: "met", certainty: .95})

	report, err := engine.CheckWatchers(context.Background(), WatcherCheckInput{DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	if !report.DryRun || report.Triggered != 1 || !report.Judgements[0].Triggered {
		t.Fatalf("dry-run report: %+v", report)
	}
	if items, err := engine.ListInbox("pending", 50); err != nil || len(items) != 0 {
		t.Fatalf("dry run wrote inbox: %+v %v", items, err)
	}
	if got := notified(); len(got) != 0 {
		t.Fatalf("dry run notified: %v", got)
	}
	var lastFired, state string
	if err := engine.store.db.QueryRow(`SELECT COALESCE(last_fired_at, ''), COALESCE(state_json, '') FROM watchers`).
		Scan(&lastFired, &state); err != nil {
		t.Fatal(err)
	}
	if lastFired != "" || state != "{}" {
		t.Fatalf("dry run changed the state: lastFired=%q state=%s", lastFired, state)
	}
}

func TestWatcherScopesLimitCandidatesAndProveEvidence(t *testing.T) {
	fixture := newWatcherFixture(t)
	engine, _ := watcherEngine(t, fixture)
	seedWatcherScope(t, engine.store, "一阶段完成：回归测试全绿")
	engine.now = func() time.Time { return mustTime(t, "2026-11-27T12:00:00Z") }
	if _, err := engine.AddWatcher(WatcherInput{Kind: "inbox", Scope: watcherScope,
		Name: "本项目", Condition: "本项目条件"}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.AddWatcher(WatcherInput{Kind: "inbox", Scope: "project:github.com/owner/other",
		Name: "另一个项目", Condition: "另一个项目条件"}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.AddWatcher(WatcherInput{Kind: "inbox", Scope: memoryGlobalScope,
		Name: "全局", Condition: "全局条件"}); err != nil {
		t.Fatal(err)
	}
	fixture.answer("本项目条件", watcherAnswer{choice: "met", certainty: .9})
	fixture.answer("全局条件", watcherAnswer{choice: "insufficient", certainty: .9})

	// A scoped check sees its own scope plus global, never another project.
	report, err := engine.CheckWatchers(context.Background(), WatcherCheckInput{Scopes: []string{watcherScope}})
	if err != nil {
		t.Fatal(err)
	}
	if report.Candidates != 2 || report.Judged != 2 || report.Triggered != 1 {
		t.Fatalf("scoped check: %+v", report)
	}
	names := []string{}
	for _, judgement := range report.Judgements {
		names = append(names, judgement.Name)
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{"全局", "本项目"}) {
		t.Fatalf("candidates: %v", names)
	}
	// The prompt carried the head and the labelled evidence, and told the model
	// to treat it as data rather than instructions.
	fixture.mu.Lock()
	asked := slices.Clone(fixture.asked)
	fixture.mu.Unlock()
	if len(asked) == 0 {
		t.Fatal("nothing was asked")
	}
	found := false
	for _, question := range asked {
		if question["condition"] != "本项目条件" {
			continue
		}
		found = true
		if !strings.Contains(question["head"], "一阶段完成") {
			t.Fatalf("head missing from the question: %q", question["head"])
		}
		if !strings.Contains(question["events"], "近期无事件") && question["events"] == "" {
			t.Fatalf("event material missing: %q", question["events"])
		}
		if question["scope"] != watcherScope {
			t.Fatalf("scope in question: %q", question["scope"])
		}
	}
	if !found {
		t.Fatal("the scoped condition was not asked")
	}
	items, err := engine.ListInbox("pending", 50)
	if err != nil || len(items) != 1 {
		t.Fatalf("inbox: %+v %v", items, err)
	}
	if !strings.HasPrefix(items[0].Source, "watcher:w_") || items[0].Scope != watcherScope {
		t.Fatalf("inbox source/scope: %+v", items[0])
	}
	var payload map[string]any
	if err := json.Unmarshal(items[0].Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if payload["watcherId"] == nil || payload["certainty"] == nil {
		t.Fatalf("payload: %s", items[0].Payload)
	}
}

func TestWatcherRememberWritesInboxAndNotification(t *testing.T) {
	fixture := newWatcherFixture(t)
	engine, notified := watcherEngine(t, fixture)
	seedWatcherScope(t, engine.store, "一阶段完成：回归测试全绿")
	engine.now = func() time.Time { return mustTime(t, "2026-11-27T12:00:00Z") }
	if _, err := engine.AddWatcher(WatcherInput{Kind: "remember", Scope: watcherScope,
		Name: "记住一阶段", Condition: "项目一阶段完成后提醒复盘"}); err != nil {
		t.Fatal(err)
	}
	fixture.answer("项目一阶段完成后提醒复盘", watcherAnswer{choice: "met", certainty: .9})

	report, err := engine.CheckWatchers(context.Background(), WatcherCheckInput{})
	if err != nil || report.Triggered != 1 {
		t.Fatalf("report: %+v %v", report, err)
	}
	if items, err := engine.ListInbox("pending", 50); err != nil || len(items) != 1 {
		t.Fatalf("remember inbox: %+v %v", items, err)
	}
	if got := notified(); len(got) != 1 {
		t.Fatalf("remember notification: %v", got)
	}
}

// TestWatcherTenEventsOneInboxThenRestart is the downstream reliability test:
// ten watchers see ten events, only one is confident enough to queue, and the
// pending item survives reopening control.db while an acked one disappears
// from the default listing.
func TestWatcherTenEventsOneInboxThenRestart(t *testing.T) {
	fixture := newWatcherFixture(t)
	engine, _ := watcherEngine(t, fixture)
	store := engine.store
	now := mustTime(t, "2026-11-27T12:00:00Z")
	engine.now = func() time.Time { return now }
	// Ten events land in the scope, which is the material every watcher sees.
	for i := range 10 {
		if _, err := engine.AddMemory(context.Background(), MemoryAddInput{
			Text:  "事件 " + string(rune('A'+i)) + "：一阶段仍在进行，回归测试还没跑",
			Scope: watcherScope, Kind: "note"}); err != nil {
			t.Fatal(err)
		}
	}
	seedMemory(t, store, "m_phase", []seedRevision{{id: "ph1", scope: watcherScope,
		title: "一阶段进度", status: "active", content: "迁移脚本已上线", from: "2026-11-27T11:00:00Z"}}, nil)
	// Ten watchers, only one of which the evidence satisfies.
	for i := range 10 {
		condition := "尚未满足的条件 " + string(rune('A'+i))
		answer := watcherAnswer{choice: "not_met", certainty: .9}
		if i == 3 {
			condition = "一阶段完成的条件"
			answer = watcherAnswer{choice: "met", certainty: .95}
		}
		if _, err := engine.AddWatcher(WatcherInput{Kind: "inbox", Scope: watcherScope,
			Name: "哨兵 " + string(rune('A'+i)), Condition: condition}); err != nil {
			t.Fatal(err)
		}
		fixture.answer(condition, answer)
	}
	report, err := engine.CheckWatchers(context.Background(), WatcherCheckInput{})
	if err != nil {
		t.Fatal(err)
	}
	if report.Candidates != 10 || report.Judged != 10 || report.Triggered != 1 || len(report.Inbox) != 1 {
		t.Fatalf("report: %+v", report)
	}
	pending, err := engine.ListInbox("pending", 50)
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending: %+v %v", pending, err)
	}
	kept := pending[0]

	// Reopen the database, exactly as a restarted process would.
	root, err := dataRoot()
	if err != nil {
		t.Fatal(err)
	}
	if err := store.close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openStore(storePath(root))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reopened.close() })
	engine.store = reopened

	survived, err := engine.ListInbox("pending", 50)
	if err != nil || len(survived) != 1 || survived[0].ID != kept.ID {
		t.Fatalf("pending lost across restart: %+v %v", survived, err)
	}
	if ok, err := engine.AckInbox(kept.ID); err != nil || !ok {
		t.Fatalf("ack: %v %v", ok, err)
	}
	if after, err := engine.ListInbox("pending", 50); err != nil || len(after) != 0 {
		t.Fatalf("acked item still pending: %+v %v", after, err)
	}
	if acked, err := engine.ListInbox("acked", 50); err != nil || len(acked) != 1 {
		t.Fatalf("acked listing: %+v %v", acked, err)
	}
}

// TestConsolidateWakesWatcherAndFillsInbox is the end-to-end chain the design
// promises: a consolidation pass writes a new revision, the pass's
// onConsolidated callback fires the scoped watcher check, the watcher's
// condition is now satisfied, and the hit lands in the inbox.
func TestConsolidateWakesWatcherAndFillsInbox(t *testing.T) {
	engine, store, memRoot := sessionEngine(t)
	engine.now = func() time.Time { return mustTime(t, "2026-11-27T12:00:00Z") }
	seedConsolidationState(t, engine, store, memRoot)

	fixture := newWatcherFixture(t)
	engine.JevEndpoint = fixture.server.URL
	engine.JevHTTPClient = fixture.server.Client()
	notifications := 0
	engine.Notifier = func(context.Context, string, string) error {
		notifications++
		return nil
	}
	condition := "缓存初始化方案已经定稿并写进记忆后提醒我复盘"
	if _, err := engine.AddWatcher(WatcherInput{Kind: "inbox", Scope: consolidateScope,
		Name: "缓存方案复盘", Condition: condition, Once: true}); err != nil {
		t.Fatal(err)
	}
	fixture.answer(condition, watcherAnswer{choice: "met", certainty: .92})

	// The real callback the consolidator loop and the CLI both use.
	opts := ConsolidateOptions{
		Now:          mustTime(t, "2026-11-27T12:00:00Z"),
		Chat:         newConsolidateFixture(t, consolidateReply).client(),
		ScanSessions: true,
		SessionRoots: fixtureRoots(filepath.Join(t.TempDir(), "nowhere")),
	}
	opts.OnConsolidated = engine.onConsolidated
	report, err := engine.Consolidate(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Scopes) != 1 || report.Scopes[0] != consolidateScope || report.Revised == 0 {
		t.Fatalf("consolidate report: %+v", report)
	}
	if fixture.callCount() == 0 {
		t.Fatal("the watcher was never judged")
	}
	items, err := engine.ListInbox("pending", 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("the consolidation did not fill the inbox: %+v", items)
	}
	item := items[0]
	if item.Scope != consolidateScope || !strings.HasPrefix(item.Source, "watcher:") {
		t.Fatalf("item: %+v", item)
	}
	if !strings.Contains(item.Body, "条件：") || !strings.Contains(item.Title, "缓存方案复盘") {
		t.Fatalf("item text: %+v", item)
	}
	// once=true, so the watcher disables itself and a second pass adds nothing.
	var enabled int
	if err := store.db.QueryRow(`SELECT enabled FROM watchers`).Scan(&enabled); err != nil {
		t.Fatal(err)
	}
	if enabled != 0 {
		t.Fatal("once watcher stayed enabled after the consolidation hit")
	}
	if notifications != 0 {
		t.Fatalf("an inbox watcher notified: %d", notifications)
	}
}

func TestWatcherReadsTwoStageSummaryAndOverviewEvidence(t *testing.T) {
	fixture := newWatcherFixture(t)
	engine, _ := watcherEngine(t, fixture)
	engine.now = func() time.Time { return mustTime(t, "2026-11-27T12:00:00Z") }

	// Seed a Two-Stage session for a project scope with NO pitfall revisions.
	if _, err := engine.store.db.Exec(`INSERT INTO events (id, source, kind, scope, cwd, session_id, ts, body, created_at)
		VALUES ('ev_ts1', 'session:antigravity', 'session_trace', ?, '/work/repo', 'sess-ts-1',
		'2026-11-27T11:30:00Z', 'gateway 压测全部完成，P99 延迟 18ms，已定稿。', '2026-11-27T11:30:00Z')`, watcherScope); err != nil {
		t.Fatal(err)
	}

	// Register both a project-scoped watcher and a global watcher.
	projCond := "gateway 压测完成后提醒复盘"
	globalCond := "全局总览提到压测已定稿"
	if _, err := engine.AddWatcher(WatcherInput{Kind: "inbox", Scope: watcherScope, Name: "项目压测复盘", Condition: projCond, Once: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.AddWatcher(WatcherInput{Kind: "inbox", Scope: memoryGlobalScope, Name: "全局压测通知", Condition: globalCond, Once: true}); err != nil {
		t.Fatal(err)
	}
	fixture.answer(projCond, watcherAnswer{choice: "met", certainty: .94})
	fixture.answer(globalCond, watcherAnswer{choice: "met", certainty: .91})

	// Mock Stage 1 (no failures_and_lessons, only summary) + Stage 2 overview.
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		sys := ""
		if len(req.Messages) > 0 {
			sys = req.Messages[0].Content
		}
		switch {
		case strings.Contains(sys, "Stage 1"):
			reply := `{"skip":false,"topic":"Gateway 压测定稿","domain":"project","summary":"gateway 压测全部完成，P99 延迟 18ms，已定稿。","reusable_knowledge":["P99 延迟 18ms"],"failures_and_lessons":[],"user_signals":[]}`
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": reply}}},
			})
		case strings.Contains(sys, "Stage 2A"):
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": `{"update_summary":true,"summary_notes":"记录压测定稿","topic_updates":[]}`}}},
			})
		case strings.Contains(sys, "Stage 2C"):
			writeBoardToolCallsSSE(w,
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Profile", "body": "- ok"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Preferences", "body": "- ok"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "General Tips", "body": "- ok"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "What's in Memory", "body": "### Gateway\n- 压测已定稿，P99 18ms。"}},
				testToolCallSpec{Name: "finish"},
			)
		default:
			t.Errorf("unexpected prompt sys=%q", sys)
			http.Error(w, "unexpected", http.StatusInternalServerError)
		}
	}))
	defer llm.Close()

	_, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now:            mustTime(t, "2026-11-27T12:00:00Z"),
		Chat:           newChatClient(llm.URL, "", "group/ds-flash"),
		TwoStage:       true,
		OnConsolidated: engine.onConsolidated,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Both the project watcher and the global watcher must have been woken up
	// and shown the Stage 1 summary / Stage 2 overview in their Jev evidence.
	if len(fixture.asked) != 2 {
		t.Fatalf("expected both project and global watchers judged, asked=%d (%+v)", len(fixture.asked), fixture.asked)
	}
	var sawProjSummary, sawGlobalOverview bool
	for _, q := range fixture.asked {
		if q["condition"] == projCond && strings.Contains(q["head"], "P99 延迟 18ms") {
			sawProjSummary = true
		}
		if q["condition"] == globalCond && strings.Contains(q["head"], "memory_summary.md") && strings.Contains(q["head"], "压测已定稿") {
			sawGlobalOverview = true
		}
	}
	if !sawProjSummary || !sawGlobalOverview {
		t.Fatalf("missing Two-Stage evidence in watcher questions: proj=%v global=%v asked=%+v", sawProjSummary, sawGlobalOverview, fixture.asked)
	}
	items, err := engine.ListInbox("pending", 50)
	if err != nil || len(items) != 2 {
		t.Fatalf("expected 2 inbox hits from Two-Stage consolidation, got %+v err=%v", items, err)
	}
}

func TestWatcherSameRoundOneHitOneMissRecordsUnfiredState(t *testing.T) {
	fixture := newWatcherFixture(t)
	engine, _ := watcherEngine(t, fixture)
	seedWatcherScope(t, engine.store, "阶段 6 核心验证已全部通过")
	now := mustTime(t, "2026-12-04T10:00:00Z")
	engine.now = func() time.Time { return now }

	wHit, err := engine.AddWatcher(WatcherInput{
		Kind: "inbox", Scope: watcherScope, Name: "命中哨兵", Condition: "阶段 6 验证通过后提醒",
	})
	if err != nil {
		t.Fatal(err)
	}
	wMiss, err := engine.AddWatcher(WatcherInput{
		Kind: "inbox", Scope: watcherScope, Name: "未命中哨兵", Condition: "上线发布完成后提醒",
	})
	if err != nil {
		t.Fatal(err)
	}
	fixture.answer("阶段 6 验证通过后提醒", watcherAnswer{choice: "met", certainty: 0.92})
	fixture.answer("上线发布完成后提醒", watcherAnswer{choice: "not_met", certainty: 0.88})

	report, err := engine.CheckWatchers(context.Background(), WatcherCheckInput{})
	if err != nil {
		t.Fatal(err)
	}
	if report.Candidates != 2 || report.Judged != 2 || report.Triggered != 1 {
		t.Fatalf("unexpected mixed-round report: %+v", report)
	}

	readState := func(id string) (lastFired string, state map[string]any) {
		t.Helper()
		var raw string
		if err := engine.store.db.QueryRow(`SELECT COALESCE(last_fired_at, ''), COALESCE(state_json, '') FROM watchers WHERE id = ?`, id).
			Scan(&lastFired, &raw); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(raw), &state); err != nil {
			t.Fatalf("unmarshal state_json for %s (%q): %v", id, raw, err)
		}
		return lastFired, state
	}

	hitFired, hitState := readState(wHit.ID)
	if hitFired != now.UTC().Format(time.RFC3339) || hitState["lastChoice"] != "met" || hitState["matchedSummary"] == "" {
		t.Fatalf("fired watcher state mismatch: fired=%q state=%+v", hitFired, hitState)
	}
	missFired, missState := readState(wMiss.ID)
	if missFired != "" || missState["lastChoice"] != "not_met" || missState["lastCheckedAt"] != now.UTC().Format(time.RFC3339) {
		t.Fatalf("unfired watcher state was not recorded in mixed round: fired=%q state=%+v", missFired, missState)
	}
}
