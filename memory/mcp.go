package memory

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

// The MCP server is deliberately six tools. Each harness gets the same six and
// nothing else: an agent's context is expensive, and a memory facade that grows
// to forty tools is the failure this design avoids. Everything an agent needs
// to do exists as an action inside one of them.

const (
	mcpProtocolVersion = "2024-11-05"
	mcpServerName      = "control-memory"
	mcpServerVersion   = "2.0.0"
)

// mcpTool is one entry of tools/list.
type mcpTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"inputSchema"`
}

func memoryTools() []mcpTool {
	return []mcpTool{
		{Name: "memory_add",
			Description: "记住一条值得跨会话、跨场景保留的信息（不限于代码：个人目标与主线、项目定位与亮点、VPS/代理运维、健身与生活偏好、协作要求、关键踩坑等）。立即写入 daily/ 并生效，后台总编也会同步归并到全局总览。",
			InputSchema: json.RawMessage(`{
	"type":"object",
	"properties":{
		"text":{"type":"string","description":"要记住的内容，说清事实、结论或决定"},
		"title":{"type":"string","description":"可选的一行短标题"},
		"kind":{"type":"string","enum":["note","decision","fact","preference","pitfall","rule","procedure","failure","success","task","hint"],"description":"记忆类型，默认 note"},
		"scope":{"type":"string","description":"显式 scope，如 global 或 project:github.com/owner/repo；个人/运维/生活/跨项目优先用 global，留空则按 cwd 自动判定"},
		"cwd":{"type":"string","description":"当前工作目录，默认进程 cwd"},
		"session":{"type":"string","description":"上游会话 id"},
		"turn":{"type":"integer","description":"会话轮次"},
		"files":{"type":"array","items":{"type":"string"},"description":"相关文件路径"}
	},
	"required":["text"]
}`)},
		{Name: "memory_context",
			Description: "读取当前全局常驻薄核（memory_summary.md）、按当前工作区自动匹配的主题记忆卡（core/topics/）与当前目录补充记忆。",
			InputSchema: json.RawMessage(`{
	"type":"object",
	"properties":{
		"cwd":{"type":"string","description":"当前工作目录"},
		"scope":{"type":"string","description":"显式 scope，留空按 cwd 自动判定"}
	}
}`)},
		{Name: "memory_recall",
			Description: "跨全库检索历史记忆、主题记忆卡（topics/）、会话档案（summaries/）与失败避坑锚点（anchors）。不限当前目录，可随时查任何项目、VPS/代理运维、健身生活、面经或历史报错。",
			InputSchema: json.RawMessage(`{
	"type":"object",
	"properties":{
		"query":{"type":"string","description":"想查的主题、症状、报错或关键词"},
		"files":{"type":"array","items":{"type":"string"},"description":"可选，当前涉及的文件路径"},
		"scope":{"type":"string","description":"可选，显式 scope（用于加权优先）"},
		"cwd":{"type":"string","description":"当前工作目录"},
		"mode":{"type":"string","enum":["all","anchor"],"description":"all（默认）跨全库检索活跃记忆、主题卡、会话档案与失败锚点；anchor 只按失败轨迹匹配"},
		"limit":{"type":"integer","description":"最多返回条数，默认 5"}
	},
	"required":["query"]
}`)},
		{Name: "memory_trace",
			Description: "溯源或下钻原文：给 memory_id 返回完整修订链（v1 被推翻 → v2 生效）与关联锚点；给 target 读取 summary、topics、topics/<slug>.md、summaries/<文件名>.md、profile、index、head 或 daily/YYYY-MM-DD.md。",
			InputSchema: json.RawMessage(`{
	"type":"object",
	"properties":{
		"memory_id":{"type":"string","description":"要溯源的记忆 id"},
		"target":{"type":"string","description":"读取目标：summary、topics、topics/<slug>.md、summaries/<文件名>.md、profile、index、head、daily/YYYY-MM-DD.md 或某条记忆 id"}
	}
}`)},
		{Name: "watch_manage",
			Description: "管理延迟语义哨兵：action=add 用自然语言条件登记一条（如“项目一阶段完成后提醒复盘”），list 列出，remove 删除，check 立刻用 Jev 批量判别（可选 dryRun 只看结果）。",
			InputSchema: json.RawMessage(`{
	"type":"object",
	"properties":{
		"action":{"type":"string","enum":["add","list","remove","check"],"description":"要执行的动作"},
		"condition":{"type":"string","description":"自然语言条件，add 必填"},
		"name":{"type":"string","description":"短名称"},
		"kind":{"type":"string","enum":["remember","notify","inbox"],"description":"哨兵类型，默认 notify"},
		"scope":{"type":"string","description":"限定 scope"},
		"once":{"type":"boolean","description":"命中一次后失效"},
		"cooldownSec":{"type":"integer","description":"冷却秒数"},
		"id":{"type":"string","description":"remove 时的哨兵 id"},
		"dryRun":{"type":"boolean","description":"check 时只判别，不改库不发通知"},
		"threshold":{"type":"number","description":"check 时命中所需置信度，默认 0.75"}
	},
	"required":["action"]
}`)},
		{Name: "inbox_manage",
			Description: "操作下游收件箱：action=list 拉取待办（pending，按新到旧），ack 标记完成，dismiss 丢弃，push 写入一条供更重的 agent 执行。",
			InputSchema: json.RawMessage(`{
	"type":"object",
	"properties":{
		"action":{"type":"string","enum":["list","ack","dismiss","push"],"description":"要执行的动作"},
		"id":{"type":"string","description":"ack/dismiss 的条目 id"},
		"status":{"type":"string","enum":["pending","acked","dismissed","all"],"description":"list 的状态过滤，默认 pending"},
		"limit":{"type":"integer","description":"list 的最多条数，默认 50"},
		"title":{"type":"string","description":"push 的标题"},
		"body":{"type":"string","description":"push 的正文"},
		"source":{"type":"string","description":"push 的来源标记"},
		"scope":{"type":"string","description":"push 的 scope"},
		"payload":{"type":"object","description":"push 附带的 JSON 载荷"}
	},
	"required":["action"]
}`)},
	}
}

// mcpServer speaks newline-delimited JSON-RPC 2.0 over stdio. Every method that
// works does so by calling the same engine the CLI uses, so an agent talking
// MCP and an agent shelling out see one memory.
type mcpServer struct {
	access *memoryAccess
	in     *bufio.Reader
	out    io.Writer
}

type mcpRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type mcpError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type mcpResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *mcpError       `json:"error,omitempty"`
}

const (
	mcpParseError     = -32700
	mcpInvalidRequest = -32600
	mcpMethodNotFound = -32601
	mcpInvalidParams  = -32602
	mcpInternalError  = -32603
)

// RunMCP serves the 6-tool memory MCP protocol over stdio until stdin closes.
func RunMCP(ctx context.Context, in io.Reader, out io.Writer) error {
	return runMCP(ctx, in, out)
}

// RunMCPCommand handles `dura mcp` CLI invocation including -h/--help.
func RunMCPCommand(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	if len(args) > 0 && args[0] != "-h" && args[0] != "--help" {
		return fmt.Errorf("未知参数 %q", args[0])
	}
	if len(args) > 0 {
		_, _ = fmt.Fprintln(out, "usage: dura mcp\n\n以换行分隔的 JSON-RPC 2.0 在 stdio 上提供 6 个记忆工具。")
		return nil
	}
	return runMCP(ctx, in, out)
}

// runMCP serves the protocol until stdin closes.
func runMCP(ctx context.Context, in io.Reader, out io.Writer) error {
	access, err := openMemoryAccess()
	if err != nil {
		return err
	}
	defer access.close()
	server := &mcpServer{access: access, in: bufio.NewReader(in), out: out}
	return server.serve(ctx)
}

func (s *mcpServer) serve(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return nil //nolint:nilerr // graceful MCP stdio shutdown on context cancellation
		}
		line, err := s.in.ReadBytes('\n')
		trimmed := strings.TrimSpace(string(line))
		if trimmed != "" {
			s.handleLine(ctx, trimmed)
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

// handleLine answers one message. A notification (no id) never gets a reply,
// and a parse failure answers with a null id as the protocol requires.
func (s *mcpServer) handleLine(ctx context.Context, line string) {
	var request mcpRequest
	if err := json.Unmarshal([]byte(line), &request); err != nil {
		s.reply(mcpResponse{JSONRPC: "2.0", Error: &mcpError{Code: mcpParseError, Message: "无法解析 JSON-RPC 消息"}})
		return
	}
	if request.JSONRPC != "2.0" || strings.TrimSpace(request.Method) == "" {
		s.reply(mcpResponse{JSONRPC: "2.0", ID: request.ID,
			Error: &mcpError{Code: mcpInvalidRequest, Message: "需要 JSON-RPC 2.0 与方法名"}})
		return
	}
	notification := len(request.ID) == 0 || string(request.ID) == "null"
	result, err := s.dispatch(ctx, request)
	if notification {
		return
	}
	if err != nil {
		code := mcpInternalError
		var protocol *mcpRPCError
		if errors.As(err, &protocol) {
			code = protocol.code
		}
		s.reply(mcpResponse{JSONRPC: "2.0", ID: request.ID, Error: &mcpError{Code: code, Message: err.Error()}})
		return
	}
	s.reply(mcpResponse{JSONRPC: "2.0", ID: request.ID, Result: result})
}

type mcpRPCError struct {
	code    int
	message string
}

func (e *mcpRPCError) Error() string { return e.message }

func (s *mcpServer) dispatch(ctx context.Context, request mcpRequest) (any, error) {
	switch request.Method {
	case "initialize":
		return map[string]any{
			"protocolVersion": mcpProtocolVersion,
			"capabilities": map[string]any{
				"tools": map[string]any{"listChanged": false},
			},
			"serverInfo": map[string]string{"name": mcpServerName, "version": mcpServerVersion},
			"instructions": "Control 记忆门面。开局用 memory_context，卡住或报错时用 memory_recall，" +
				"值得长期保留的结论用 memory_add，溯源用 memory_trace。",
		}, nil
	case "notifications/initialized", "initialized":
		return nil, nil
	case "ping":
		return map[string]any{}, nil
	case "tools/list":
		return map[string]any{"tools": memoryTools()}, nil
	case "tools/call":
		var params struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(request.Params, &params); err != nil {
			return nil, &mcpRPCError{code: mcpInvalidParams, message: "tools/call 缺少 name 与 arguments"}
		}
		value, err := s.callTool(ctx, params.Name, params.Arguments)
		if err != nil {
			// A tool failure is a result with isError, not a protocol error:
			// the model reads it and can correct itself.
			return map[string]any{ //nolint:nilerr // MCP protocol reports tool errors via isError=true result payload
				"content": []map[string]string{{"type": "text", "text": err.Error()}},
				"isError": true,
			}, nil
		}
		data, err := json.MarshalIndent(value, "", "  ")
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"content": []map[string]string{{"type": "text", "text": string(data)}},
			"isError": false,
		}, nil
	}
	return nil, &mcpRPCError{code: mcpMethodNotFound, message: fmt.Sprintf("不支持的方法 %s", request.Method)}
}

func decodeMCPArgs[T any](arguments json.RawMessage, tool string) (T, error) {
	var in T
	if err := json.Unmarshal(arguments, &in); err != nil {
		return in, errors.New(tool + " 参数不是有效的 JSON 对象")
	}
	return in, nil
}

func callMCP[Out any](ctx context.Context, access *memoryAccess, path string, in any) (any, error) {
	var out Out
	if err := access.call(ctx, path, in, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *mcpServer) callTool(ctx context.Context, name string, arguments json.RawMessage) (any, error) {
	if trimmed := bytes.TrimSpace(arguments); len(trimmed) == 0 || string(trimmed) == "null" {
		arguments = json.RawMessage(`{}`)
	}
	switch name {
	case "memory_add":
		in, err := decodeMCPArgs[MemoryAddInput](arguments, name)
		if err != nil {
			return nil, err
		}
		in.Source = "mcp"
		in.Cwd = resolveClientCwd(in.Cwd)
		return callMCP[MemoryAddResult](ctx, s.access, "/memory/add", in)
	case "memory_context":
		in, err := decodeMCPArgs[struct {
			Cwd   string `json:"cwd"`
			Scope string `json:"scope"`
		}](arguments, name)
		if err != nil {
			return nil, err
		}
		in.Cwd = resolveClientCwd(in.Cwd)
		return callMCP[MemoryContextResult](ctx, s.access, "/memory/context", in)
	case "memory_recall":
		in, err := decodeMCPArgs[MemoryRecallInput](arguments, name)
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(in.Mode) == "" {
			in.Mode = "all"
		}
		in.Cwd = resolveClientCwd(in.Cwd)
		return callMCP[MemoryRecallResult](ctx, s.access, "/memory/recall", in)
	case "memory_trace":
		in, err := decodeMCPArgs[struct {
			MemoryID string `json:"memory_id"`
			Target   string `json:"target"`
		}](arguments, name)
		if err != nil {
			return nil, err
		}
		memoryID := strings.TrimSpace(in.MemoryID)
		target := strings.TrimSpace(in.Target)
		// A bare target that looks like an id is a memory id: the two
		// readings share one tool, so the shape decides.
		if memoryID == "" && strings.HasPrefix(target, "m_") {
			memoryID, target = target, ""
		}
		switch {
		case memoryID != "" && target != "":
			return nil, errors.New("memory_trace 的 memory_id 与 target 只能给一个")
		case memoryID != "":
			return callMCP[MemoryTraceResult](ctx, s.access, "/memory/trace", map[string]string{"memoryId": memoryID})
		case target != "":
			return callMCP[MemoryReadResult](ctx, s.access, "/memory/read", map[string]string{"target": target})
		}
		return nil, errors.New("memory_trace 需要 memory_id 或 target")
	case "watch_manage":
		in, err := decodeMCPArgs[struct {
			Action      string  `json:"action"`
			ID          string  `json:"id"`
			Condition   string  `json:"condition"`
			Name        string  `json:"name"`
			Kind        string  `json:"kind"`
			Scope       string  `json:"scope"`
			Once        bool    `json:"once"`
			CooldownSec int     `json:"cooldownSec"`
			DryRun      bool    `json:"dryRun"`
			Threshold   float64 `json:"threshold"`
		}](arguments, name)
		if err != nil {
			return nil, err
		}
		switch strings.ToLower(strings.TrimSpace(in.Action)) {
		case "add":
			return callMCP[Watcher](ctx, s.access, "/watch/add", WatcherInput{
				Kind: in.Kind, Scope: in.Scope, Name: in.Name, Condition: in.Condition,
				Once: in.Once, Cooldown: in.CooldownSec})
		case "list":
			return callMCP[[]Watcher](ctx, s.access, "/watch/list", map[string]string{"scope": in.Scope})
		case "remove":
			return callMCP[map[string]bool](ctx, s.access, "/watch/delete", map[string]string{"id": in.ID})
		case "check":
			request := WatcherCheckInput{DryRun: in.DryRun, Threshold: in.Threshold}
			if in.Scope != "" {
				request.Scopes = []string{in.Scope}
			}
			return callMCP[WatcherCheckReport](ctx, s.access, "/watch/check", request)
		}
		return nil, fmt.Errorf("watch_manage 的 action 只能是 add、list、remove 或 check，收到 %q", in.Action)
	case "inbox_manage":
		in, err := decodeMCPArgs[struct {
			Action  string          `json:"action"`
			ID      string          `json:"id"`
			Status  string          `json:"status"`
			Limit   int             `json:"limit"`
			Title   string          `json:"title"`
			Body    string          `json:"body"`
			Source  string          `json:"source"`
			Scope   string          `json:"scope"`
			Payload json.RawMessage `json:"payload"`
		}](arguments, name)
		if err != nil {
			return nil, err
		}
		switch act := strings.ToLower(strings.TrimSpace(in.Action)); act {
		case "list":
			return callMCP[[]InboxItem](ctx, s.access, "/inbox/list", map[string]any{"status": in.Status, "limit": in.Limit})
		case "ack", "dismiss":
			return callMCP[map[string]bool](ctx, s.access, "/inbox/"+act, map[string]string{"id": in.ID})
		case "push":
			return callMCP[InboxItem](ctx, s.access, "/inbox/push", InboxInput{
				Source: in.Source, Scope: in.Scope, Title: in.Title, Body: in.Body, Payload: in.Payload})
		}
		return nil, fmt.Errorf("inbox_manage 的 action 只能是 list、ack、dismiss 或 push，收到 %q", in.Action)
	}
	return nil, fmt.Errorf("没有名为 %s 的工具", name)
}

// reply writes one response line. A broken stdout ends the session, so the
// error is swallowed: the reader loop reports it on the next read.
func (s *mcpServer) reply(response mcpResponse) {
	response.JSONRPC = "2.0"
	data, err := json.Marshal(response)
	if err != nil {
		return
	}
	_, _ = s.out.Write(append(data, '\n'))
}
