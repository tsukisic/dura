package mcpclient

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"slices"
	"strings"

	"github.com/tsukisic/dura/agent"
)

const (
	// DefaultDeferredMaxEagerTools is the maximum number of tools a named MCP
	// server may expose eagerly before all of that server's tools are folded
	// behind the deferred MCP proxy.
	DefaultDeferredMaxEagerTools = 8

	// DefaultDeferredMaxEagerSchemaBytes is the maximum combined schema byte
	// budget (Spec Name + Description + compacted Parameters JSON) a named MCP
	// server may consume eagerly before its tools are folded behind the proxy.
	DefaultDeferredMaxEagerSchemaBytes = 8 * 1024

	// DeferredToolSearchName is the fixed meta-tool name used to discover
	// schemas for deferred MCP tools.
	DeferredToolSearchName = "mcp_tool_search"

	// DeferredToolCallName is the fixed meta-tool name used to invoke deferred
	// MCP tools.
	DeferredToolCallName = "mcp_tool_call"

	defaultDeferredSearchLimit    = 10
	maxDeferredSearchLimit        = 25
	defaultDeferredSearchMaxBytes = 32 * 1024
)

var (
	deferredSearchParameters = json.RawMessage(`{"type":"object","properties":{"server":{"type":"string","description":"Optional exact MCP server name to filter results (case-insensitive)."},"query":{"type":"string","description":"Optional keywords matched case-insensitively across server name, tool name, and description. Omit or leave empty to list deferred tools."},"limit":{"type":"integer","description":"Maximum number of matching tools to return (default 10, max 25)."}}}`)
	deferredCallParameters   = json.RawMessage(`{"type":"object","properties":{"server":{"type":"string","description":"MCP server name hosting the deferred tool. Optional when tool is an unambiguous bare remote name or full <server>__<tool> name."},"tool":{"type":"string","description":"Deferred tool name (remote tool name or full <server>__<tool> name). Call mcp_tool_search first to inspect its inputSchema."},"arguments":{"type":"object","description":"JSON object arguments matching the target tool's inputSchema (defaults to {} when omitted)."}},"required":["tool"]}`)
)

// DeferredToolNames returns the reserved meta-tool names owned by the deferred
// MCP proxy so external MCP servers cannot shadow them.
func DeferredToolNames() []string {
	return []string{DeferredToolSearchName, DeferredToolCallName}
}

// DeferredOptions configures threshold-based partitioning for the deferred MCP
// proxy. Non-positive values fall back to DefaultDeferredMaxEagerTools and
// DefaultDeferredMaxEagerSchemaBytes.
type DeferredOptions struct {
	MaxEagerTools       int
	MaxEagerSchemaBytes int
}

func (o DeferredOptions) normalized() (maxTools, maxBytes int) {
	maxTools = o.MaxEagerTools
	if maxTools <= 0 {
		maxTools = DefaultDeferredMaxEagerTools
	}
	maxBytes = o.MaxEagerSchemaBytes
	if maxBytes <= 0 {
		maxBytes = DefaultDeferredMaxEagerSchemaBytes
	}
	return maxTools, maxBytes
}

// DeferredToolSummary identifies one deferred MCP tool in the static
// session-open bare-name catalog rendered into the system prompt.
type DeferredToolSummary struct {
	Server     string
	RemoteName string
	FullName   string
}

// DeferredCatalogProvider is implemented by mcp_tool_search so prompt builders
// can render a compact, deterministic bare-name catalog without injecting full
// JSON schemas into the system prompt.
type DeferredCatalogProvider interface {
	DeferredCatalog() []DeferredToolSummary
}

// DeferredTargetResolver is implemented by mcp_tool_call so PreToolUse approval
// gates can resolve the inner deferred MCP tool and its trusted read-only status
// before prompting or executing.
type DeferredTargetResolver interface {
	ResolveDeferredTarget(args json.RawMessage) (fullName string, isReadOnly bool, ok bool)
}

func toolSchemaBytes(t agent.Tool) int {
	spec := t.Spec()
	return len(spec.Name) + len(spec.Description) + len(compactSchema(spec.Parameters))
}

// PartitionDeferredTools partitions tools into eager and deferred pools using
// per-server tool count and total schema byte thresholds.
//
// Tools that do not implement RemoteToolInfo or report an empty ServerName()
// remain eager untouched (preserving legacy single-endpoint --mcp-url behavior
// and durable checkpoint fingerprints).
//
// Each named MCP server is evaluated independently:
//   - If toolCount <= maxEagerTools && schemaBytes <= maxEagerSchemaBytes,
//     all tools from that server remain eager in their original relative order.
//   - Otherwise, all tools from that server are folded into the deferred pool,
//     sorted deterministically by (ServerName, RemoteName, Spec().Name).
func PartitionDeferredTools(tools []agent.Tool, opts DeferredOptions) (eager []agent.Tool, deferred []agent.Tool) {
	maxTools, maxBytes := opts.normalized()

	type serverStats struct {
		count       int
		schemaBytes int
	}
	statsByServer := make(map[string]serverStats)
	for _, t := range tools {
		info, ok := t.(RemoteToolInfo)
		if !ok {
			continue
		}
		srv := strings.TrimSpace(info.ServerName())
		if srv == "" {
			continue
		}
		st := statsByServer[srv]
		st.count++
		st.schemaBytes += toolSchemaBytes(t)
		statsByServer[srv] = st
	}

	for _, t := range tools {
		if t == nil {
			continue
		}
		if info, ok := t.(RemoteToolInfo); ok {
			srv := strings.TrimSpace(info.ServerName())
			st := statsByServer[srv]
			if st.count > maxTools || st.schemaBytes > maxBytes {
				deferred = append(deferred, t)
				continue
			}
		}
		eager = append(eager, t)
	}

	slices.SortStableFunc(deferred, func(a, b agent.Tool) int {
		ai := a.(RemoteToolInfo)
		bi := b.(RemoteToolInfo)
		if c := strings.Compare(strings.TrimSpace(ai.ServerName()), strings.TrimSpace(bi.ServerName())); c != 0 {
			return c
		}
		if c := strings.Compare(strings.TrimSpace(ai.RemoteName()), strings.TrimSpace(bi.RemoteName())); c != 0 {
			return c
		}
		return strings.Compare(a.Spec().Name, b.Spec().Name)
	})
	return eager, deferred
}

// ApplyDeferredProxy partitions MCP tools into eager and deferred pools,
// enforces read-only filtering when readOnly is true, and replaces any
// remaining deferred tools with the two fixed meta-tools (mcp_tool_search and
// mcp_tool_call) so the active tool catalog remains static across turns.
//
// Read-only invariant: when readOnly is true, both eager and deferred pools are
// filtered through FilterReadOnlyTools before constructing the proxy. If no
// read-only deferred tools remain, neither mcp_tool_search nor mcp_tool_call is
// exposed. When read-only deferred tools remain, mcp_tool_call also verifies
// ReadOnlyTool.IsReadOnly() at Execute time (defense in depth), and reports
// IsReadOnly() == true only for read-only proxy instances.
//
// Explicit Hook boundary: durablesession fires PreToolUse and PostToolUse hooks
// on the outer mcp_tool_call invocation (whose arguments carry
// {"server": "...", "tool": "...", "arguments": {...}}), NOT on the inner
// delegated <server>__<tool> execution.
func ApplyDeferredProxy(tools []agent.Tool, readOnly bool, opts DeferredOptions) []agent.Tool {
	eager, deferred := PartitionDeferredTools(tools, opts)
	if readOnly {
		eager = FilterReadOnlyTools(eager)
		deferred = FilterReadOnlyTools(deferred)
	}
	if len(deferred) == 0 {
		return eager
	}

	reg := newDeferredRegistry(deferred)
	out := make([]agent.Tool, 0, len(eager)+2)
	out = append(out, eager...)
	out = append(out,
		deferredSearchTool{reg: reg, readOnly: readOnly},
		deferredCallTool{reg: reg, readOnly: readOnly},
	)
	return out
}

// FormatDeferredCatalogBlock collects DeferredCatalogProvider entries from
// tools and formats a compact, deterministic <deferred_mcp_tools> XML block
// containing only sorted server names and bare tool names (zero schemas and
// zero descriptions). Returns "" when no deferred tools are present.
func FormatDeferredCatalogBlock(tools []agent.Tool) string {
	byServer := make(map[string][]string)
	for _, tl := range tools {
		provider, ok := tl.(DeferredCatalogProvider)
		if !ok {
			continue
		}
		for _, summary := range provider.DeferredCatalog() {
			server := strings.TrimSpace(summary.Server)
			name := strings.TrimSpace(summary.RemoteName)
			if name == "" {
				name = strings.TrimSpace(summary.FullName)
			}
			if server != "" && name != "" {
				byServer[server] = append(byServer[server], name)
			}
		}
	}
	if len(byServer) == 0 {
		return ""
	}

	servers := make([]string, 0, len(byServer))
	for srv := range byServer {
		servers = append(servers, srv)
	}
	slices.Sort(servers)

	var b strings.Builder
	b.WriteString(deferredCatalogOpen + "\n")
	for i, srv := range servers {
		names := byServer[srv]
		slices.Sort(names)
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString("- ")
		b.WriteString(html.EscapeString(srv))
		b.WriteString(": ")
		b.WriteString(html.EscapeString(strings.Join(slices.Compact(names), ", ")))
	}
	b.WriteString("\n" + deferredCatalogClose)
	return b.String()
}

const (
	deferredCatalogOpen       = "<deferred_mcp_tools>"
	deferredCatalogClose      = "</deferred_mcp_tools>"
	deferredCatalogHintText   = "For tools listed above, call mcp_tool_search first to inspect their input schemas, then mcp_tool_call to execute them."
	deferredCatalogLegacyHint = "Use mcp_tool_search to inspect input schemas and mcp_tool_call to execute tools listed in <deferred_mcp_tools>."
	deferredCatalogHint       = "\n" + deferredCatalogHintText
)

func isGeneratedDeferredCatalogBody(body string) bool {
	count := 0
	for _, raw := range strings.Split(body, "\n") {
		line := strings.TrimSuffix(raw, "\r")
		if line == "" {
			continue
		}
		if !strings.HasPrefix(line, "- ") || !strings.Contains(line, ": ") {
			return false
		}
		count++
	}
	return count > 0
}

func stripDeferredCatalogHint(after string) string {
	for _, nl := range []string{"\r\n", "\n"} {
		for _, hint := range []string{deferredCatalogHintText, deferredCatalogLegacyHint} {
			if rest, ok := strings.CutPrefix(after, nl+hint); ok {
				return rest
			}
		}
	}
	return after
}

// WithDeferredCatalog replaces any generated catalog with one derived from
// the effective tools. Unclosed or non-catalog tags leave surrounding prompt
// text intact, and a child with no deferred tools gets no catalog.
func WithDeferredCatalog(prompt string, tools []agent.Tool) string {
	var out strings.Builder
	rest := prompt
	for {
		idx := strings.Index(rest, deferredCatalogOpen)
		if idx < 0 {
			out.WriteString(rest)
			break
		}
		afterOpen := rest[idx+len(deferredCatalogOpen):]
		var nlLen int
		switch {
		case strings.HasPrefix(afterOpen, "\r\n"):
			nlLen = 2
		case strings.HasPrefix(afterOpen, "\n"):
			nlLen = 1
		default:
			out.WriteString(rest[:idx+len(deferredCatalogOpen)])
			rest = afterOpen
			continue
		}
		body := afterOpen[nlLen:]
		inner, afterClose, closed := strings.Cut(body, deferredCatalogClose)
		if !closed {
			out.WriteString(rest)
			break
		}
		if !isGeneratedDeferredCatalogBody(inner) {
			end := idx + len(deferredCatalogOpen) + nlLen + len(inner) + len(deferredCatalogClose)
			out.WriteString(rest[:end])
			rest = afterClose
			continue
		}
		out.WriteString(rest[:idx])
		rest = stripDeferredCatalogHint(afterClose)
	}
	prompt = out.String()
	block := FormatDeferredCatalogBlock(tools)
	if block == "" {
		return prompt
	}
	if prompt != "" {
		prompt = strings.TrimRight(prompt, "\r\n") + "\n\n"
	}
	return prompt + block + deferredCatalogHint
}

type deferredEntry struct {
	server      string
	remoteName  string
	fullName    string
	description string
	inputSchema json.RawMessage
	readOnly    bool
	tool        agent.Tool
}

type deferredRegistry struct {
	entries []deferredEntry
	digest  string
}

type durableVersionedTool interface {
	DurableToolVersion() string
}

// tools is the sorted deferred partition. Keep the hash encoding stable for
// requests pinned before the registry implementation changed.
func newDeferredRegistry(tools []agent.Tool) *deferredRegistry {
	reg := &deferredRegistry{entries: make([]deferredEntry, 0, len(tools))}
	h := sha256.New()
	for _, tl := range tools {
		spec := tl.Spec()
		info := tl.(RemoteToolInfo)
		srv, remote := strings.TrimSpace(info.ServerName()), strings.TrimSpace(info.RemoteName())
		if remote == "" {
			if srv != "" && strings.HasPrefix(spec.Name, srv+"__") {
				remote = strings.TrimPrefix(spec.Name, srv+"__")
			} else {
				remote = spec.Name
			}
		}
		isRO := false
		if ro, ok := tl.(ReadOnlyTool); ok && ro.IsReadOnly() {
			isRO = true
		}
		schema := bytes.Clone(compactSchema(spec.Parameters))
		var innerVer string
		if v, ok := tl.(durableVersionedTool); ok {
			innerVer = v.DurableToolVersion()
		}
		_, _ = fmt.Fprintf(h, "%s\x00%s\x00%s\x00%t\x00%s\x00", srv, remote, spec.Name, isRO, innerVer)
		_, _ = h.Write(schema)
		_, _ = h.Write([]byte{'\n'})
		reg.entries = append(reg.entries, deferredEntry{
			server:      srv,
			remoteName:  remote,
			fullName:    spec.Name,
			description: spec.Description,
			inputSchema: schema,
			readOnly:    isRO,
			tool:        tl,
		})
	}
	reg.digest = hex.EncodeToString(h.Sum(nil))[:16]
	return reg
}

func (r *deferredRegistry) resolve(server, tool string) (deferredEntry, error) {
	server, tool = strings.TrimSpace(server), strings.TrimSpace(tool)
	if tool == "" {
		return deferredEntry{}, errors.New(`mcp_tool_call: "tool" is required`)
	}

	// Prefer exact public or remote names. Accept the conventional server
	// prefix as a fallback for explicitly scoped calls to custom prefixes.
	remote, prefixed := strings.CutPrefix(tool, server+"__")
	var exact, fallback []int
	foundServer := server == ""
	for i, entry := range r.entries {
		if server != "" && entry.server != server {
			continue
		}
		foundServer = true
		switch {
		case entry.fullName == tool || entry.remoteName == tool:
			exact = append(exact, i)
		case server != "" && prefixed && entry.remoteName == remote:
			fallback = append(fallback, i)
		}
	}
	if !foundServer {
		return deferredEntry{}, fmt.Errorf("mcp_tool_call: unknown deferred MCP server %q (use %s to discover available tools)", server, DeferredToolSearchName)
	}
	if len(exact) == 0 {
		exact = fallback
	}
	switch len(exact) {
	case 0:
		return deferredEntry{}, fmt.Errorf("mcp_tool_call: unknown deferred tool %q (use %s to discover available tools)", tool, DeferredToolSearchName)
	case 1:
		return r.entries[exact[0]], nil
	default:
		return deferredEntry{}, fmt.Errorf("mcp_tool_call: tool %q is ambiguous (use %s to find an unambiguous server and tool name)", tool, DeferredToolSearchName)
	}
}

type deferredSearchTool struct {
	reg      *deferredRegistry
	readOnly bool
}

func (t deferredSearchTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        DeferredToolSearchName,
		Description: "Search deferred MCP tools by optional server and query to inspect their descriptions, read-only status, and full JSON inputSchema before calling mcp_tool_call.",
		Parameters:  bytes.Clone(deferredSearchParameters),
	}
}

func (t deferredSearchTool) IsReadOnly() bool { return t.readOnly }
func (t deferredSearchTool) ReplaySafe() bool { return true }
func (t deferredSearchTool) DurableToolVersion() string {
	digest := ""
	if t.reg != nil {
		digest = t.reg.digest
	}
	if t.readOnly {
		return "1/mcp/tool_search/ro/" + digest
	}
	return "1/mcp/tool_search/" + digest
}

func (t deferredSearchTool) DeferredCatalog() []DeferredToolSummary {
	if t.reg == nil {
		return nil
	}
	summaries := make([]DeferredToolSummary, 0, len(t.reg.entries))
	for _, entry := range t.reg.entries {
		summaries = append(summaries, DeferredToolSummary{Server: entry.server, RemoteName: entry.remoteName, FullName: entry.fullName})
	}
	return summaries
}

type deferredSearchArgs struct {
	Server string `json:"server,omitempty"`
	Query  string `json:"query,omitempty"`
	Limit  int    `json:"limit,omitempty"`
}

type deferredSearchToolHit struct {
	Name          string          `json:"name,omitempty"`
	Server        string          `json:"server,omitempty"`
	Tool          string          `json:"tool,omitempty"`
	Description   string          `json:"description,omitempty"`
	ReadOnly      bool            `json:"readOnly"`
	InputSchema   json.RawMessage `json:"inputSchema,omitempty"`
	SchemaOmitted bool            `json:"schemaOmitted,omitempty"`
	Note          string          `json:"note,omitempty"`
}

type deferredSearchResult struct {
	TotalMatches int               `json:"totalMatches"`
	Returned     int               `json:"returned"`
	Truncated    bool              `json:"truncated,omitempty"`
	Tools        []json.RawMessage `json:"tools"`
}

func encodeFirstSearchHit(hit deferredSearchToolHit, budget int) ([]byte, error) {
	hit.Description = ""
	raw, err := json.Marshal(hit)
	if err != nil || len(raw) <= budget {
		return raw, err
	}

	hit.InputSchema = nil
	hit.SchemaOmitted = true
	hit.Note = "inputSchema exceeded 32 KiB search response budget and was omitted"
	raw, err = json.Marshal(hit)
	if err != nil || len(raw) <= budget {
		return raw, err
	}

	// Even the tool identity can exceed the budget. Return a diagnostic
	// without presenting an incomplete name as a callable tool.
	return json.Marshal(deferredSearchToolHit{
		SchemaOmitted: true,
		Note:          "tool metadata and inputSchema omitted to fit 32 KiB search response budget",
	})
}

func (t deferredSearchTool) Execute(ctx context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var in deferredSearchArgs
	if trimmed := bytes.TrimSpace(args); len(trimmed) > 0 {
		if err := json.Unmarshal(trimmed, &in); err != nil {
			return nil, fmt.Errorf("mcp_tool_search: invalid arguments: %w", err)
		}
	}
	limit := in.Limit
	if limit <= 0 {
		limit = defaultDeferredSearchLimit
	} else if limit > maxDeferredSearchLimit {
		limit = maxDeferredSearchLimit
	}

	serverFilter := strings.TrimSpace(in.Server)
	queryRaw := strings.TrimSpace(in.Query)
	query := strings.ToLower(queryRaw)
	tokens := strings.Fields(query)

	var matches []deferredSearchMatch
	if t.reg != nil {
		for _, e := range t.reg.entries {
			if serverFilter != "" && !strings.EqualFold(e.server, serverFilter) {
				continue
			}
			rank := 2
			if len(tokens) > 0 {
				full, remote := strings.ToLower(e.fullName), strings.ToLower(e.remoteName)
				haystack := strings.ToLower(e.server) + " " + remote + " " + full + " " + strings.ToLower(e.description)
				if slices.ContainsFunc(tokens, func(token string) bool { return !strings.Contains(haystack, token) }) {
					continue
				}
				switch {
				case strings.EqualFold(e.fullName, queryRaw) || strings.EqualFold(e.remoteName, queryRaw):
					rank = 0
				case strings.Contains(full, query) || strings.Contains(remote, query):
					rank = 1
				}
			}
			matches = append(matches, deferredSearchMatch{rank: rank, entry: e})
		}
	}
	slices.SortStableFunc(matches, func(a, b deferredSearchMatch) int { return a.rank - b.rank })

	out, err := encodeDeferredSearch(matches[:min(len(matches), limit)], len(matches))
	if err != nil {
		return nil, fmt.Errorf("mcp_tool_search: encode result: %w", err)
	}
	return []agent.Block{{Type: "text", Text: string(out)}}, nil
}

type deferredSearchMatch struct {
	rank  int
	entry deferredEntry
}

func encodeDeferredSearch(matches []deferredSearchMatch, total int) ([]byte, error) {
	result := deferredSearchResult{TotalMatches: total, Tools: make([]json.RawMessage, 0, len(matches))}
	itemBytes := 0
	for _, match := range matches {
		e := match.entry
		hit := deferredSearchToolHit{
			Name: e.fullName, Server: e.server, Tool: e.remoteName,
			Description: e.description, ReadOnly: e.readOnly, InputSchema: e.inputSchema,
		}
		// Marshal the empty envelope with the candidate's counts and flag.
		// Each accepted item contributes its encoded size and one comma
		// before the next item. Stopping later fits the reserved flag.
		returned := len(result.Tools)
		envelope, err := json.Marshal(deferredSearchResult{
			TotalMatches: total, Returned: returned + 1, Truncated: returned+1 < total,
			Tools: result.Tools[:0],
		})
		if err != nil {
			return nil, err
		}
		budget := defaultDeferredSearchMaxBytes - len(envelope) - itemBytes
		raw, err := json.Marshal(hit)
		if err != nil {
			return nil, err
		}
		if len(raw) > budget {
			if returned == 0 {
				if total == 1 {
					budget -= len(`,"truncated":true`)
				}
				raw, err = encodeFirstSearchHit(hit, budget)
				if err != nil {
					return nil, err
				}
				result.Tools = append(result.Tools, raw)
				result.Truncated = true
			}
			break
		}
		result.Tools = append(result.Tools, raw)
		itemBytes += len(raw) + 1
	}
	result.Returned = len(result.Tools)
	result.Truncated = result.Truncated || result.Returned < total
	return json.Marshal(result)
}

type deferredCallTool struct {
	reg      *deferredRegistry
	readOnly bool
}

func (t deferredCallTool) Spec() agent.ToolSpec {
	desc := "Execute a deferred MCP tool by server and tool name with JSON object arguments. Use mcp_tool_search first to inspect its inputSchema."
	if t.readOnly {
		desc = "Execute a read-only deferred MCP tool by server and tool name with JSON object arguments. Use mcp_tool_search first to inspect its inputSchema."
	}
	return agent.ToolSpec{
		Name:        DeferredToolCallName,
		Description: desc,
		Parameters:  bytes.Clone(deferredCallParameters),
	}
}

func (t deferredCallTool) IsReadOnly() bool { return t.readOnly }
func (t deferredCallTool) ReplaySafe() bool { return false }

func (t deferredCallTool) DurableToolVersion() string {
	digest := ""
	if t.reg != nil {
		digest = t.reg.digest
	}
	if t.readOnly {
		return "1/mcp/tool_call/ro/" + digest
	}
	return "1/mcp/tool_call/" + digest
}

// ResolveDeferredTarget resolves the inner MCP tool targeted by mcp_tool_call
// arguments using the exact same registry resolution as Execute, and reports
// whether that inner tool is a trusted read-only MCP tool.
func (t deferredCallTool) ResolveDeferredTarget(args json.RawMessage) (fullName string, isReadOnly bool, ok bool) {
	trimmed := bytes.TrimSpace(args)
	if len(trimmed) == 0 || t.reg == nil {
		return "", false, false
	}
	var in deferredCallArgs
	if err := json.Unmarshal(trimmed, &in); err != nil {
		return "", false, false
	}
	entry, err := t.reg.resolve(in.Server, in.Tool)
	if err != nil {
		return "", false, false
	}
	return entry.fullName, IsReadOnlyTool(entry.tool), true
}

// HookTargetAliases resolves the canonical public name and remote tool name
// from the deferred registry for a mcp_tool_call invocation so PreToolUse and
// PostToolUse tool filters cannot be bypassed via omitted server names or
// custom public-name prefixes.
func (t deferredCallTool) HookTargetAliases(args json.RawMessage) []string {
	var in deferredCallArgs
	if err := json.Unmarshal(bytes.TrimSpace(args), &in); err != nil {
		return nil
	}
	server := strings.TrimSpace(in.Server)
	tool := strings.TrimSpace(in.Tool)
	if tool == "" {
		return nil
	}
	var out []string
	add := func(name string) {
		name = strings.TrimSpace(name)
		if name == "" || slices.Contains(out, name) {
			return
		}
		out = append(out, name)
	}
	if t.reg != nil {
		if entry, err := t.reg.resolve(server, tool); err == nil {
			add(entry.fullName)
			add(entry.remoteName)
			if entry.server != "" && entry.remoteName != "" {
				add(entry.server + "__" + entry.remoteName)
			}
			add(tool)
			return out
		}
	}
	add(tool)
	if server != "" && !strings.HasPrefix(tool, server+"__") {
		add(server + "__" + tool)
	}
	return out
}

type deferredCallArgs struct {
	Server    string          `json:"server,omitempty"`
	Tool      string          `json:"tool"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
}

func (t deferredCallTool) Execute(ctx context.Context, args json.RawMessage, progress func(string)) ([]agent.Block, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	trimmedTop := bytes.TrimSpace(args)
	if len(trimmedTop) == 0 {
		return nil, errors.New(`mcp_tool_call: "tool" is required`)
	}
	var in deferredCallArgs
	if err := json.Unmarshal(trimmedTop, &in); err != nil {
		return nil, fmt.Errorf("mcp_tool_call: invalid arguments: %w", err)
	}

	if t.reg == nil {
		return nil, errors.New("mcp_tool_call: no deferred MCP tools registered")
	}
	entry, err := t.reg.resolve(in.Server, in.Tool)
	if err != nil {
		return nil, err
	}

	// Defense in depth: verify read-only capability at Execute time even though
	// the registry was pre-filtered during ApplyDeferredProxy.
	if t.readOnly {
		ro, ok := entry.tool.(ReadOnlyTool)
		if !ok || !ro.IsReadOnly() {
			return nil, fmt.Errorf("mcp_tool_call: tool %q is not read-only and is blocked in read-only mode", entry.fullName)
		}
	}

	callArgs := bytes.TrimSpace(in.Arguments)
	if len(callArgs) == 0 || bytes.Equal(callArgs, []byte("null")) {
		callArgs = json.RawMessage("{}")
	} else {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(callArgs, &obj); err != nil || obj == nil {
			return nil, errors.New(`mcp_tool_call: "arguments" must be a JSON object`)
		}
	}

	return entry.tool.Execute(ctx, bytes.Clone(callArgs), progress)
}
