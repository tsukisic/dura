package memory

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// mcpSession drives the server the way a client does: one JSON object per
// line on stdin, replies collected line by line from stdout.
type mcpSession struct {
	t      *testing.T
	ctx    context.Context
	engine *MemoryEngine
	out    *bytes.Buffer
	next   int
}

func newMCPSession(t *testing.T) *mcpSession {
	t.Helper()
	engine, _, _ := testEngine(t)
	return &mcpSession{t: t, ctx: context.Background(), engine: engine, out: &bytes.Buffer{}}
}

// rpc sends one message and returns the decoded reply, or nil for a
// notification.
func (s *mcpSession) rpc(method string, params any, notify bool) map[string]any {
	s.t.Helper()
	message := map[string]any{"jsonrpc": "2.0", "method": method}
	if !notify {
		s.next++
		message["id"] = s.next
	}
	if params != nil {
		message["params"] = params
	}
	return s.send(message)
}

// send writes one raw message through the same handler the server uses and
// decodes the single reply it produces.
func (s *mcpSession) send(message any) map[string]any {
	s.t.Helper()
	data, err := json.Marshal(message)
	if err != nil {
		s.t.Fatal(err)
	}
	return s.raw(string(data))
}

// raw sends one line exactly as written, for malformed input.
func (s *mcpSession) raw(line string) map[string]any {
	s.t.Helper()
	s.out.Reset()
	server := &mcpServer{access: &memoryAccess{engine: s.engine}, out: s.out}
	server.handleLine(s.ctx, line)
	if s.out.Len() == 0 {
		return nil
	}
	var reply map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(s.out.Bytes()), &reply); err != nil {
		s.t.Fatalf("reply %q: %v", s.out.String(), err)
	}
	return reply
}

// call runs one tool and returns its structured result, failing on isError.
func (s *mcpSession) call(name string, arguments any) map[string]any {
	s.t.Helper()
	reply := s.rpc("tools/call", map[string]any{"name": name, "arguments": arguments}, false)
	if reply == nil {
		s.t.Fatalf("%s: no reply", name)
	}
	if rpcErr, ok := reply["error"]; ok {
		s.t.Fatalf("%s: protocol error %+v", name, rpcErr)
	}
	result, ok := reply["result"].(map[string]any)
	if !ok {
		s.t.Fatalf("%s: result %+v", name, reply)
	}
	if isErr, _ := result["isError"].(bool); isErr {
		content, _ := result["content"].([]any)
		s.t.Fatalf("%s: tool error %+v", name, content)
	}
	content, ok := result["content"].([]any)
	if !ok || len(content) != 1 {
		s.t.Fatalf("%s: content %+v", name, result)
	}
	block, _ := content[0].(map[string]any)
	text, _ := block["text"].(string)
	var value map[string]any
	if err := json.Unmarshal([]byte(text), &value); err != nil {
		s.t.Fatalf("%s: text %q: %v", name, text, err)
	}
	return value
}

// callList is call for the tools that answer with an array.
func (s *mcpSession) callList(name string, arguments any) []any {
	s.t.Helper()
	reply := s.rpc("tools/call", map[string]any{"name": name, "arguments": arguments}, false)
	result, ok := reply["result"].(map[string]any)
	if !ok {
		s.t.Fatalf("%s: result %+v", name, reply)
	}
	content, _ := result["content"].([]any)
	if len(content) != 1 {
		s.t.Fatalf("%s: content %+v", name, result)
	}
	block, _ := content[0].(map[string]any)
	text, _ := block["text"].(string)
	var value []any
	if err := json.Unmarshal([]byte(text), &value); err != nil {
		s.t.Fatalf("%s: text %q: %v", name, text, err)
	}
	return value
}

func TestMCPListsExactlySixTools(t *testing.T) {
	session := newMCPSession(t)
	reply := session.rpc("tools/list", nil, false)
	result, ok := reply["result"].(map[string]any)
	if !ok {
		t.Fatalf("tools/list: %+v", reply)
	}
	tools, _ := result["tools"].([]any)
	want := []string{"memory_add", "memory_context", "memory_recall", "memory_trace", "watch_manage", "inbox_manage"}
	if len(tools) != len(want) {
		t.Fatalf("tool count %d, want %d: %+v", len(tools), len(want), tools)
	}
	for i, tool := range tools {
		entry, _ := tool.(map[string]any)
		if entry["name"] != want[i] {
			t.Fatalf("tool %d = %v, want %s", i, entry["name"], want[i])
		}
		schema, ok := entry["inputSchema"].(map[string]any)
		if !ok || schema["type"] != "object" {
			t.Fatalf("tool %s has no object input schema: %+v", want[i], entry)
		}
		if description, _ := entry["description"].(string); len([]rune(description)) < 10 {
			t.Fatalf("tool %s has no description", want[i])
		}
	}
}

func TestMCPHandshakeAndProtocolErrors(t *testing.T) {
	session := newMCPSession(t)
	reply := session.rpc("initialize", map[string]any{"protocolVersion": mcpProtocolVersion,
		"capabilities": map[string]any{}, "clientInfo": map[string]string{"name": "test"}}, false)
	result, ok := reply["result"].(map[string]any)
	if !ok || result["protocolVersion"] != mcpProtocolVersion {
		t.Fatalf("initialize: %+v", reply)
	}
	info, _ := result["serverInfo"].(map[string]any)
	if info["name"] != mcpServerName {
		t.Fatalf("server info: %+v", info)
	}
	// The initialized notification gets no reply at all.
	if reply := session.rpc("notifications/initialized", nil, true); reply != nil {
		t.Fatalf("notification was answered: %+v", reply)
	}
	if reply := session.rpc("ping", nil, false); reply["result"] == nil {
		t.Fatalf("ping: %+v", reply)
	}
	unknown := session.rpc("tools/nope", nil, false)
	rpcErr, _ := unknown["error"].(map[string]any)
	if rpcErr["code"] != float64(mcpMethodNotFound) {
		t.Fatalf("unknown method: %+v", unknown)
	}
	// A malformed line answers with a parse error and a null id.
	malformed := session.raw(`{"jsonrpc":"2.0","method":`)
	rpcErr, _ = malformed["error"].(map[string]any)
	if rpcErr["code"] != float64(mcpParseError) {
		t.Fatalf("parse error: %+v", malformed)
	}
	if id, ok := malformed["id"]; ok && id != nil {
		t.Fatalf("parse error reply must carry a null id: %+v", malformed)
	}
	// An unknown tool is a tool error, not a protocol error: the model reads it.
	reply = session.rpc("tools/call", map[string]any{"name": "nope", "arguments": map[string]any{}}, false)
	result, _ = reply["result"].(map[string]any)
	if isErr, _ := result["isError"].(bool); !isErr {
		t.Fatalf("unknown tool: %+v", reply)
	}
	// A failing memory_add reports through isError too.
	reply = session.rpc("tools/call", map[string]any{"name": "memory_add",
		"arguments": map[string]any{"text": "   "}}, false)
	result, _ = reply["result"].(map[string]any)
	if isErr, _ := result["isError"].(bool); !isErr {
		t.Fatalf("empty text accepted: %+v", reply)
	}
}

func TestMCPWriteAndReadPathEndToEnd(t *testing.T) {
	session := newMCPSession(t)
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "repo"), "git@github.com:tsukisic/agents.git")
	added := session.call("memory_add", map[string]any{
		"text": "把 FTS5 索引当成可重建的派生数据，删除后能重建", "title": "派生索引",
		"kind": "decision", "cwd": repo, "files": []string{"store.go"}})
	if added["id"] == "" || added["scope"] != "project:github.com/tsukisic/agents" {
		t.Fatalf("memory_add: %+v", added)
	}
	if added["kind"] != "decision" || !strings.HasPrefix(added["path"].(string), "daily/") {
		t.Fatalf("memory_add: %+v", added)
	}
	var source, scope string
	if err := session.engine.store.db.QueryRow(`SELECT source, scope FROM events WHERE id = ?`,
		added["id"]).Scan(&source, &scope); err != nil {
		t.Fatal(err)
	}
	if source != "mcp" || scope != added["scope"] {
		t.Fatalf("mcp source not recorded: %q %q", source, scope)
	}
	// The daily file is real and readable.
	if _, err := os.Stat(filepath.Join(session.engine.root, added["path"].(string))); err != nil {
		t.Fatal(err)
	}

	contextResult := session.call("memory_context", map[string]any{"cwd": repo})
	if contextResult["scope"] != added["scope"] {
		t.Fatalf("memory_context: %+v", contextResult)
	}

	// The seeded memory proves the double index: an English failure signature
	// resolves to the active revision.
	seedMemory(t, session.engine.store, "m_mcp", []seedRevision{
		{id: "mc1", scope: added["scope"].(string), title: "缓存", status: "superseded",
			content: "用惰性 map", from: "2026-11-27T01:00:00Z"},
		{id: "mc2", parent: "mc1", scope: added["scope"].(string), title: "缓存", status: "active",
			content: "在构造函数里初始化 map", from: "2026-11-27T02:00:00Z"},
	}, []MemoryAnchor{{ID: "a_mcp", RevisionID: "mc1", Scope: added["scope"].(string),
		Type: "failed_hypothesis", Signature: "nil map panic in cache.go",
		Files: []string{"cache.go"}, Weight: 1.4}})
	recalled := session.call("memory_recall", map[string]any{
		"query": "nil map panic", "files": []string{"cache.go"}, "cwd": repo})
	hits, _ := recalled["hits"].([]any)
	if len(hits) != 1 {
		t.Fatalf("memory_recall: %+v", recalled)
	}
	hit, _ := hits[0].(map[string]any)
	if hit["headRevisionId"] != "mc2" || hit["matchedRevisionId"] != "mc1" {
		t.Fatalf("recall resolved wrong revision: %+v", hit)
	}
	if hint, _ := hit["promptHint"].(string); !strings.Contains(hint, "构造函数") {
		t.Fatalf("prompt hint: %q", hint)
	}

	trace := session.call("memory_trace", map[string]any{"memory_id": "m_mcp"})
	revisions, _ := trace["revisions"].([]any)
	if len(revisions) != 2 {
		t.Fatalf("memory_trace: %+v", trace)
	}
	if read := session.call("memory_trace", map[string]any{"target": added["path"].(string)}); !strings.Contains(read["content"].(string), "派生索引") {
		t.Fatalf("memory_trace read: %+v", read)
	}
	// A bare target that is a memory id is read as one and reports the chain.
	if chain := session.call("memory_trace", map[string]any{"target": "m_mcp"}); len(chain["revisions"].([]any)) != 2 {
		t.Fatalf("memory_trace by target: %+v", chain)
	}

	watch := session.call("watch_manage", map[string]any{"action": "add",
		"condition": "阶段三验收完成后提醒复盘", "kind": "notify", "scope": added["scope"].(string)})
	if watch["id"] == nil || watch["enabled"] != true {
		t.Fatalf("watch_manage add: %+v", watch)
	}
	watchers := session.callList("watch_manage", map[string]any{"action": "list"})
	if len(watchers) != 1 {
		t.Fatalf("watch_manage list: %+v", watchers)
	}
	// A check goes through the same engine. With no Jev endpoint configured in
	// this test it is a tool error, never a made-up verdict.
	reply := session.rpc("tools/call", map[string]any{"name": "watch_manage",
		"arguments": map[string]any{"action": "check", "dryRun": true}}, false)
	result, _ := reply["result"].(map[string]any)
	if isErr, _ := result["isError"].(bool); !isErr {
		t.Fatalf("watch_manage check without a Jev endpoint answered: %+v", reply)
	}
	if removed := session.call("watch_manage", map[string]any{"action": "remove", "id": watch["id"]}); removed["deleted"] != true {
		t.Fatalf("watch_manage remove: %+v", removed)
	}

	pushed := session.call("inbox_manage", map[string]any{"action": "push",
		"title": "复盘阶段三", "body": "看一下验收标准", "source": "mcp"})
	if pushed["id"] == nil || pushed["status"] != "pending" {
		t.Fatalf("inbox_manage push: %+v", pushed)
	}
	inbox := session.callList("inbox_manage", map[string]any{"action": "list"})
	if len(inbox) != 1 {
		t.Fatalf("inbox_manage list: %+v", inbox)
	}
	if acked := session.call("inbox_manage", map[string]any{"action": "ack", "id": pushed["id"]}); acked["updated"] != true {
		t.Fatalf("inbox_manage ack: %+v", acked)
	}
	if left := session.callList("inbox_manage", map[string]any{"action": "list"}); len(left) != 0 {
		t.Fatalf("acked item still listed: %+v", left)
	}

	// An unknown action is reported, not silently ignored.
	for _, bad := range []map[string]any{
		{"action": "nonsense"},
		{"action": ""},
	} {
		reply := session.rpc("tools/call", map[string]any{"name": "inbox_manage", "arguments": bad}, false)
		result, _ := reply["result"].(map[string]any)
		if isErr, _ := result["isError"].(bool); !isErr {
			t.Fatalf("bad action accepted: %+v", reply)
		}
	}
}

// The stdio loop itself: newline-delimited requests, replies in order, and a
// clean exit on EOF.
func TestMCPStdioLoopAnswersEachLine(t *testing.T) {
	engine, _, _ := testEngine(t)
	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"memory_context","arguments":{"scope":"global"}}}`,
		``,
	}, "\n")
	var out bytes.Buffer
	server := &mcpServer{access: &memoryAccess{engine: engine},
		in: bufio.NewReader(strings.NewReader(input)), out: &out}
	if err := server.serve(context.Background()); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("replies: %d\n%s", len(lines), out.String())
	}
	for i, want := range []string{"protocolVersion", "memory_add", "scope"} {
		var reply map[string]any
		if err := json.Unmarshal([]byte(lines[i]), &reply); err != nil {
			t.Fatalf("line %d: %v", i, err)
		}
		if _, ok := reply["result"]; !ok {
			t.Fatalf("line %d: %+v", i, reply)
		}
		if !strings.Contains(lines[i], want) {
			t.Fatalf("line %d misses %q: %s", i, want, lines[i])
		}
	}
}

// The socket transport and the offline transport must answer identically: the
// CLI reads one and the app serves the other.
func TestMemoryDispatchAnswersSameOnSocketAndOffline(t *testing.T) {
	engine, _, _ := testEngine(t)
	body, err := json.Marshal(MemoryAddInput{Text: "两个通道行为一致", Scope: "global"})
	if err != nil {
		t.Fatal(err)
	}
	direct, err := engine.memoryDispatch(context.Background(), "/memory/add", body)
	if err != nil {
		t.Fatal(err)
	}
	access := &memoryAccess{engine: engine}
	var viaAccess MemoryAddResult
	if err := access.call(context.Background(), "/memory/add", MemoryAddInput{Text: "两个通道行为一致", Scope: "global"}, &viaAccess); err != nil {
		t.Fatal(err)
	}
	if direct.(MemoryAddResult).Scope != viaAccess.Scope || viaAccess.Scope != "global" {
		t.Fatalf("dispatch %+v vs access %+v", direct, viaAccess)
	}
}

func TestMemoryAddToolDescriptionOmitsRemovedSensitiveRefusal(t *testing.T) {
	for _, tool := range memoryTools() {
		if tool.Name != "memory_add" {
			continue
		}
		if strings.Contains(tool.Description, "会被拒绝") {
			t.Fatalf("memory_add description still promises sensitive refusal: %q", tool.Description)
		}
		return
	}
	t.Fatal("memory_add tool not found in memoryTools()")
}
