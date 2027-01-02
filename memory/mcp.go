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

// The MCP server exposes the Markdown memory surface over stdio.

const (
	mcpProtocolVersion = "2024-11-05"
	mcpServerName      = "dura-memory"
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
			Description: "记住一条值得跨会话、跨场景保留的信息（不限于代码：长期目标与主线、项目定位与设计取舍、服务器运维、个人工作偏好、协作要求、关键踩坑等）。立即写入 daily/ 并生效，后台总编也会同步归并到全局总览。",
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
			Description: "读取当前全局常驻薄核（memory_summary.md）与按当前工作区自动匹配的主题卡。",
			InputSchema: json.RawMessage(`{
	"type":"object",
	"properties":{
		"cwd":{"type":"string","description":"当前工作目录"},
		"scope":{"type":"string","description":"显式 scope，留空按 cwd 自动判定"}
	}
}`)},
		{Name: "memory_recall",
			Description: "用 query 检索主题卡、会话摘要和日记，或用 target 读取 readKey 指向的全文。",
			InputSchema: json.RawMessage(`{
	"type":"object",
	"properties":{
		"query":{"type":"string","description":"想查的主题、症状、报错或关键词"},
		"target":{"type":"string","description":"检索结果中的 readKey"},
		"useJev":{"type":"boolean","description":"可选，用 Jev 重排候选"},
		"files":{"type":"array","items":{"type":"string"},"description":"可选，当前涉及的文件路径"},
		"scope":{"type":"string","description":"可选，显式 scope（用于加权优先）"},
		"cwd":{"type":"string","description":"当前工作目录"},
		"limit":{"type":"integer","description":"最多返回条数，默认 5"},
		"layer":{"type":"string","enum":["topics","summaries","daily"],"description":"可选，限定检索层：topics、summaries 或 daily"},
		"after":{"type":"string","description":"可选，起始日期或时间（YYYY-MM-DD 或 RFC3339）"},
		"before":{"type":"string","description":"可选，截止日期或时间（YYYY-MM-DD 或 RFC3339）"},
		"agent":{"type":"string","description":"可选，按来源 agent/origin 过滤"},
		"allProjects":{"type":"boolean","description":"可选，跨项目检索全部主题卡（默认在项目工作区仅检索当前项目、常驻域卡与匹配的个人卡）"}
	},
	"oneOf":[{"required":["query"]},{"required":["target"]}]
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

// RunMCP serves the three-tool memory MCP protocol over stdio until stdin closes.
func RunMCP(ctx context.Context, in io.Reader, out io.Writer) error {
	return runMCP(ctx, in, out)
}

// RunMCPCommand handles `dura mcp` CLI invocation including -h/--help.
func RunMCPCommand(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	if len(args) > 0 && args[0] != "-h" && args[0] != "--help" {
		return fmt.Errorf("未知参数 %q", args[0])
	}
	if len(args) > 0 {
		_, _ = fmt.Fprintln(out, "usage: dura mcp\n\n以换行分隔的 JSON-RPC 2.0 在 stdio 上提供 3 个记忆工具。")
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
			"instructions": "Dura 记忆门面。开局用 memory_context，卡住或报错时用 memory_recall，" +
				"长期结论用 memory_add 保存。memory_recall 支持检索和读取全文。",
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
		in.Cwd = resolveClientCwd(in.Cwd)
		return callMCP[MemoryRecallResult](ctx, s.access, "/memory/recall", in)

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
