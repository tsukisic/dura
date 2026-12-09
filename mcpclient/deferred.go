package mcpclient

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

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
// Named MCP servers are evaluated in deterministic sorted server-name order:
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
	statsByServer := make(map[string]*serverStats)
	for _, t := range tools {
		if t == nil {
			continue
		}
		info, ok := t.(RemoteToolInfo)
		if !ok {
			continue
		}
		srv := strings.TrimSpace(info.ServerName())
		if srv == "" {
			continue
		}
		st := statsByServer[srv]
		if st == nil {
			st = &serverStats{}
			statsByServer[srv] = st
		}
		st.count++
		st.schemaBytes += toolSchemaBytes(t)
	}

	serverNames := make([]string, 0, len(statsByServer))
	for srv := range statsByServer {
		serverNames = append(serverNames, srv)
	}
	slices.Sort(serverNames)

	deferredServers := make(map[string]bool, len(serverNames))
	for _, srv := range serverNames {
		st := statsByServer[srv]
		if st.count > maxTools || st.schemaBytes > maxBytes {
			deferredServers[srv] = true
		}
	}

	for _, t := range tools {
		if t == nil {
			continue
		}
		if info, ok := t.(RemoteToolInfo); ok {
			srv := strings.TrimSpace(info.ServerName())
			if srv != "" && deferredServers[srv] {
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
	var summaries []DeferredToolSummary
	for _, tl := range tools {
		if tl == nil {
			continue
		}
		if provider, ok := tl.(DeferredCatalogProvider); ok {
			summaries = append(summaries, provider.DeferredCatalog()...)
		}
	}
	if len(summaries) == 0 {
		return ""
	}

	byServer := make(map[string][]string)
	seenByServer := make(map[string]map[string]bool)
	for _, s := range summaries {
		srv := strings.TrimSpace(s.Server)
		name := strings.TrimSpace(s.RemoteName)
		if name == "" {
			name = strings.TrimSpace(s.FullName)
		}
		if srv == "" || name == "" {
			continue
		}
		seen := seenByServer[srv]
		if seen == nil {
			seen = make(map[string]bool)
			seenByServer[srv] = seen
		}
		if seen[name] {
			continue
		}
		seen[name] = true
		byServer[srv] = append(byServer[srv], name)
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
	b.WriteString("<deferred_mcp_tools>\n")
	for i, srv := range servers {
		names := byServer[srv]
		slices.Sort(names)
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString("- ")
		b.WriteString(srv)
		b.WriteString(": ")
		b.WriteString(strings.Join(names, ", "))
	}
	b.WriteString("\n</deferred_mcp_tools>")
	return b.String()
}

type deferredEntry struct {
	server      string
	remoteName  string
	fullName    string
	description string
	inputSchema json.RawMessage
	readOnly    bool
	tool        agent.Tool
	haystack    string
}

type deferredRegistry struct {
	entries        []deferredEntry
	summaries      []DeferredToolSummary
	byServerRemote map[string]map[string]int
	byFullName     map[string]int
	byRemote       map[string][]int
	digest         string
}

type durableVersionedTool interface {
	DurableToolVersion() string
}

func newDeferredRegistry(tools []agent.Tool) *deferredRegistry {
	reg := &deferredRegistry{
		entries:        make([]deferredEntry, 0, len(tools)),
		summaries:      make([]DeferredToolSummary, 0, len(tools)),
		byServerRemote: make(map[string]map[string]int),
		byFullName:     make(map[string]int, len(tools)),
		byRemote:       make(map[string][]int),
	}
	h := sha256.New()
	for _, tl := range tools {
		if tl == nil {
			continue
		}
		spec := tl.Spec()
		var srv, remote string
		if info, ok := tl.(RemoteToolInfo); ok {
			srv = strings.TrimSpace(info.ServerName())
			remote = strings.TrimSpace(info.RemoteName())
		}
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
		entry := deferredEntry{
			server:      srv,
			remoteName:  remote,
			fullName:    spec.Name,
			description: spec.Description,
			inputSchema: schema,
			readOnly:    isRO,
			tool:        tl,
			haystack:    strings.ToLower(srv + " " + remote + " " + spec.Name + " " + spec.Description),
		}
		idx := len(reg.entries)
		reg.entries = append(reg.entries, entry)
		reg.summaries = append(reg.summaries, DeferredToolSummary{
			Server:     entry.server,
			RemoteName: entry.remoteName,
			FullName:   entry.fullName,
		})
		if reg.byServerRemote[entry.server] == nil {
			reg.byServerRemote[entry.server] = make(map[string]int)
		}
		reg.byServerRemote[entry.server][entry.remoteName] = idx
		reg.byFullName[entry.fullName] = idx
		reg.byRemote[entry.remoteName] = append(reg.byRemote[entry.remoteName], idx)
	}
	reg.digest = hex.EncodeToString(h.Sum(nil))[:16]
	return reg
}

func (r *deferredRegistry) resolve(server, tool string) (deferredEntry, error) {
	server = strings.TrimSpace(server)
	tool = strings.TrimSpace(tool)
	if tool == "" {
		return deferredEntry{}, errors.New(`mcp_tool_call: "tool" is required`)
	}

	if server != "" {
		srvTools, ok := r.byServerRemote[server]
		if !ok {
			return deferredEntry{}, fmt.Errorf("mcp_tool_call: unknown deferred MCP server %q (use %s to discover available tools)", server, DeferredToolSearchName)
		}
		idxRemote, hasRemote := srvTools[tool]
		idxFull, hasFull := r.byFullName[tool]
		if hasFull && r.entries[idxFull].server != server {
			hasFull = false
		}
		if hasRemote && hasFull && idxRemote != idxFull {
			return deferredEntry{}, fmt.Errorf(
				"mcp_tool_call: tool %q on server %q is ambiguous between remote %q (full %q) and public %q (remote %q); use the unambiguous remote or full name",
				tool, server, r.entries[idxRemote].remoteName, r.entries[idxRemote].fullName, r.entries[idxFull].fullName, r.entries[idxFull].remoteName,
			)
		}
		if hasRemote {
			return r.entries[idxRemote], nil
		}
		if hasFull {
			return r.entries[idxFull], nil
		}
		if trimmed, ok := strings.CutPrefix(tool, server+"__"); ok {
			if idx, found := srvTools[trimmed]; found {
				return r.entries[idx], nil
			}
		}
		return deferredEntry{}, fmt.Errorf("mcp_tool_call: unknown deferred tool %q on server %q (use %s to discover available tools)", tool, server, DeferredToolSearchName)
	}

	idxFull, hasFull := r.byFullName[tool]
	remoteMatches := r.byRemote[tool]
	if hasFull {
		for _, idx := range remoteMatches {
			if idx != idxFull {
				return deferredEntry{}, fmt.Errorf(
					"mcp_tool_call: tool %q is ambiguous between public name %q (server %q) and remote name %q (server %q); specify \"server\" and the exact full name",
					tool, r.entries[idxFull].fullName, r.entries[idxFull].server, r.entries[idx].remoteName, r.entries[idx].server,
				)
			}
		}
		return r.entries[idxFull], nil
	}
	if len(remoteMatches) == 1 {
		return r.entries[remoteMatches[0]], nil
	} else if len(remoteMatches) > 1 {
		servers := make([]string, 0, len(remoteMatches))
		for _, idx := range remoteMatches {
			servers = append(servers, r.entries[idx].server)
		}
		slices.Sort(servers)
		return deferredEntry{}, fmt.Errorf("mcp_tool_call: tool %q is ambiguous across servers %v; specify \"server\"", tool, servers)
	}
	return deferredEntry{}, fmt.Errorf("mcp_tool_call: unknown deferred tool %q (use %s to discover available tools)", tool, DeferredToolSearchName)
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
	return slices.Clone(t.reg.summaries)
}

type deferredSearchArgs struct {
	Server string `json:"server,omitempty"`
	Query  string `json:"query,omitempty"`
	Limit  int    `json:"limit,omitempty"`
}

type deferredSearchToolHit struct {
	Name          string          `json:"name"`
	Server        string          `json:"server"`
	Tool          string          `json:"tool"`
	Description   string          `json:"description,omitempty"`
	ReadOnly      bool            `json:"readOnly"`
	InputSchema   json.RawMessage `json:"inputSchema,omitempty"`
	SchemaOmitted bool            `json:"schemaOmitted,omitempty"`
	Note          string          `json:"note,omitempty"`
}

type deferredSearchResult struct {
	TotalMatches int                     `json:"totalMatches"`
	Returned     int                     `json:"returned"`
	Truncated    bool                    `json:"truncated,omitempty"`
	Tools        []deferredSearchToolHit `json:"tools"`
}

func marshalSearchResult(total int, hits []deferredSearchToolHit, truncated bool) ([]byte, error) {
	return json.Marshal(deferredSearchResult{
		TotalMatches: total,
		Returned:     len(hits),
		Truncated:    truncated,
		Tools:        hits,
	})
}

func truncateUTF8Prefix(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func fitDescriptionToBudget(total int, base deferredSearchToolHit, fullDesc string, maxBytes int) (deferredSearchToolHit, bool, error) {
	probe := base
	probe.Description = ""
	rawEmpty, err := marshalSearchResult(total, []deferredSearchToolHit{probe}, true)
	if err != nil {
		return deferredSearchToolHit{}, false, err
	}
	if len(rawEmpty) > maxBytes {
		return deferredSearchToolHit{}, false, nil
	}
	if fullDesc == "" {
		return probe, true, nil
	}
	probe.Description = fullDesc
	rawFull, err := marshalSearchResult(total, []deferredSearchToolHit{probe}, true)
	if err != nil {
		return deferredSearchToolHit{}, false, err
	}
	if len(rawFull) <= maxBytes {
		return probe, true, nil
	}
	best := base
	best.Description = ""
	lo, hi := 1, len(fullDesc)
	for lo <= hi {
		mid := lo + (hi-lo)/2
		prefix := truncateUTF8Prefix(fullDesc, mid)
		cand := base
		if prefix != "" {
			cand.Description = prefix + "..."
		} else {
			cand.Description = ""
		}
		raw, err := marshalSearchResult(total, []deferredSearchToolHit{cand}, true)
		if err != nil {
			return deferredSearchToolHit{}, false, err
		}
		if len(raw) <= maxBytes {
			best = cand
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	return best, true, nil
}

func fitOversizedFirstHit(total int, hit deferredSearchToolHit, maxBytes int) (deferredSearchToolHit, bool, error) {
	// 1. Prefer keeping full inputSchema intact and trimming description.
	descTrimmed := hit
	descTrimmed.Note = "description truncated to fit 32 KiB search response budget"
	if fitted, ok, err := fitDescriptionToBudget(total, descTrimmed, hit.Description, maxBytes); err != nil {
		return deferredSearchToolHit{}, false, err
	} else if ok {
		return fitted, true, nil
	}

	// 2. inputSchema itself exceeds the budget: omit inputSchema and mark explicitly.
	schemaOmitted := hit
	schemaOmitted.InputSchema = nil
	schemaOmitted.SchemaOmitted = true
	schemaOmitted.Note = "inputSchema exceeded 32 KiB search response budget and was omitted"
	if fitted, ok, err := fitDescriptionToBudget(total, schemaOmitted, hit.Description, maxBytes); err != nil {
		return deferredSearchToolHit{}, false, err
	} else if ok {
		if fitted.Description != hit.Description {
			schemaOmitted.Note = "inputSchema omitted and description truncated to fit 32 KiB search response budget"
			if refitted, ok2, err2 := fitDescriptionToBudget(total, schemaOmitted, hit.Description, maxBytes); err2 != nil {
				return deferredSearchToolHit{}, false, err2
			} else if ok2 {
				return refitted, true, nil
			}
		}
		return fitted, true, nil
	}

	// 3. Even metadata without schema/description does not fit: omit the hit.
	return deferredSearchToolHit{}, false, nil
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
	queryLower := strings.ToLower(queryRaw)
	tokens := strings.Fields(queryLower)

	type scoredMatch struct {
		rank  int
		index int
		entry deferredEntry
	}
	var matches []scoredMatch
	if t.reg != nil {
		for idx, e := range t.reg.entries {
			if serverFilter != "" && !strings.EqualFold(e.server, serverFilter) {
				continue
			}
			rank := 2
			if len(tokens) > 0 {
				matched := true
				for _, tok := range tokens {
					if !strings.Contains(e.haystack, tok) {
						matched = false
						break
					}
				}
				if !matched {
					continue
				}
				switch {
				case strings.EqualFold(e.fullName, queryRaw) || strings.EqualFold(e.remoteName, queryRaw):
					rank = 0
				case strings.Contains(strings.ToLower(e.fullName), queryLower) || strings.Contains(strings.ToLower(e.remoteName), queryLower):
					rank = 1
				}
			}
			matches = append(matches, scoredMatch{rank: rank, index: idx, entry: e})
		}
	}

	slices.SortStableFunc(matches, func(a, b scoredMatch) int {
		if a.rank != b.rank {
			if a.rank < b.rank {
				return -1
			}
			return 1
		}
		if a.index < b.index {
			return -1
		}
		if a.index > b.index {
			return 1
		}
		return 0
	})

	total := len(matches)
	truncated := false
	if len(matches) > limit {
		matches = matches[:limit]
		truncated = true
	}

	hits := make([]deferredSearchToolHit, 0, len(matches))
	for i, m := range matches {
		hit := deferredSearchToolHit{
			Name:        m.entry.fullName,
			Server:      m.entry.server,
			Tool:        m.entry.remoteName,
			Description: m.entry.description,
			ReadOnly:    m.entry.readOnly,
			InputSchema: bytes.Clone(m.entry.inputSchema),
		}
		candidate := append(hits, hit)
		// Reserve space for `"truncated":true` whenever additional matches remain
		// or the result is already truncated by limit, so stopping on a later hit
		// cannot push the serialized response past defaultDeferredSearchMaxBytes.
		checkTruncated := truncated || i+1 < len(matches)
		encoded, err := marshalSearchResult(total, candidate, checkTruncated)
		if err != nil {
			return nil, fmt.Errorf("mcp_tool_search: encode result: %w", err)
		}
		if len(encoded) > defaultDeferredSearchMaxBytes {
			truncated = true
			if len(hits) == 0 {
				fitted, ok, fitErr := fitOversizedFirstHit(total, hit, defaultDeferredSearchMaxBytes)
				if fitErr != nil {
					return nil, fmt.Errorf("mcp_tool_search: encode result: %w", fitErr)
				}
				if ok {
					hits = append(hits, fitted)
				}
			}
			break
		}
		hits = candidate
	}

	out, err := marshalSearchResult(total, hits, truncated)
	if err != nil {
		return nil, fmt.Errorf("mcp_tool_search: encode result: %w", err)
	}
	return []agent.Block{{Type: "text", Text: string(out)}}, nil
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
