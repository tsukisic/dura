// Package codemode exposes a bounded script interpreter over a host-supplied
// snapshot of agent tools.
package codemode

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
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
)

const (
	name           = "codemode"
	maxSourceBytes = 16 * 1024
	maxToolCalls   = 32
	maxTextBytes   = 50 * 1024
	maxValueBytes  = 8 * 1024 * 1024
	maxTimeoutMS   = 300_000
)

type toolEntry struct {
	tool      agent.Tool
	spec      agent.ToolSpec
	schema    *jsonschema.Resolved
	replay    durable.ReplayPolicy
	discovery discoveryTool
}

type scriptTool struct {
	tools   map[string]toolEntry
	names   []string
	store   Store
	models  Models
	version string
	inline  string
}

// New builds a codemode tool with an immutable catalog of callable tools.
// The host chooses which tools the script can discover and invoke.
func New(tools []agent.Tool) (agent.Tool, error) {
	return NewWithStore(tools, NewMemoryStore())
}

// NewWithStore reuses conversation state across catalog rebuilds. Pass a
// separate Store for each conversation or branch.
func NewWithStore(tools []agent.Tool, store Store) (agent.Tool, error) {
	return NewWithModels(tools, store, nil)
}

// NewWithModels supplies the optional model namespace for the JavaScript tool.
func NewWithModels(tools []agent.Tool, store Store, models Models) (agent.Tool, error) {
	if store == nil {
		return nil, errors.New("codemode: nil session store")
	}
	t := &scriptTool{tools: make(map[string]toolEntry, len(tools)), store: store, models: models}
	for _, tool := range tools {
		if tool == nil {
			return nil, errors.New("codemode: nil tool")
		}
		spec := tool.Spec().Clone()
		if strings.TrimSpace(spec.Name) == "" || spec.Name == name || models != nil && strings.HasPrefix(spec.Name, modelJournalPrefix) {
			return nil, fmt.Errorf("codemode: invalid nested tool name %q", spec.Name)
		}
		if _, exists := t.tools[spec.Name]; exists {
			return nil, fmt.Errorf("codemode: duplicate tool %q", spec.Name)
		}
		if len(spec.Parameters) == 0 {
			spec.Parameters = json.RawMessage(`{"type":"object"}`)
		}
		var schema bytes.Buffer
		if err := json.Compact(&schema, spec.Parameters); err != nil || schema.Bytes()[0] != '{' {
			return nil, fmt.Errorf("codemode: tool %q requires a JSON object schema", spec.Name)
		}
		spec.Parameters = schema.Bytes()
		var schemaDefinition jsonschema.Schema
		if err := json.Unmarshal(spec.Parameters, &schemaDefinition); err != nil {
			return nil, fmt.Errorf("codemode: invalid schema for %q: %w", spec.Name, err)
		}
		resolved, err := schemaDefinition.Resolve(nil)
		if err != nil {
			return nil, fmt.Errorf("codemode: resolve schema for %q: %w", spec.Name, err)
		}
		policy := replayPolicy(tool)
		t.tools[spec.Name] = toolEntry{tool: tool, spec: spec, schema: resolved, replay: policy, discovery: newDiscoveryTool(tool, spec)}
		t.names = append(t.names, spec.Name)
	}
	slices.Sort(t.names)
	t.inline = t.inlineCatalog()
	t.version = t.catalogVersion()
	if models != nil {
		modelVersion := fmt.Sprintf("%T", models)
		if versioned, ok := models.(interface{ ModelCatalogVersion() string }); ok {
			modelVersion += "/" + versioned.ModelCatalogVersion()
		}
		fingerprint := sha256.Sum256([]byte(modelVersion))
		t.version += "/models/" + hex.EncodeToString(fingerprint[:])
	}
	return t, nil
}

func (t *scriptTool) Spec() agent.ToolSpec {
	spec := agent.ToolSpec{
		Name: name,
		Description: `Run JavaScript in a sandbox with top-level await and return.
Use await tools.name({arg: "value"}) to invoke a tool from the provided catalog.
Use ALL_TOOLS or await searchTools(query, {limit: 8, namespace: "server"}) to find tools. Both return {name, description} entries with TypeScript declarations. Use await describeTool(name) for one declaration or await describeNamespace(name) for a server's tools.
Tool results may be structured JSON, text, or an image block.
Use text(value), image(block or data URL), console.log(...), and return to emit output. Use exit() to finish early.
Start the script with // @options: {"max_output_tokens": 2000, "timeout_ms": 60000} to set output and time limits.
Use Promise.allSettled([...]) to gather concurrent calls.
Use store(key, value) and load(key) for small JSON values across calls. Pass undefined to delete a key.
Example: return await tools.read({path: "README.md"});`,
		Parameters:        json.RawMessage(`{"type":"object","properties":{"code":{"type":"string","description":"JavaScript source (async function body)"},"timeout_ms":{"type":"integer","minimum":1,"maximum":300000,"description":"Whole script timeout (default 30000ms)"}},"required":["code"]}`),
		OpenAILarkGrammar: sourceGrammar,
		RawInputProperty:  "code",
	}
	if t.models != nil {
		spec.Description += "\nUse await models.getAvailableOfType(\"classifier\") or models.getAvailableOfType(\"image\") to discover models. Call classify(model, {state, questions}) or generateImages(model, {input}) on models and check result.stopReason."
	}
	spec.Description += t.inline
	return spec
}

func replayPolicy(tool agent.Tool) durable.ReplayPolicy {
	if declared, ok := tool.(interface{ ReplayPolicy() durable.ReplayPolicy }); ok && declared.ReplayPolicy() == durable.ReplaySafe {
		return durable.ReplaySafe
	}
	return durable.ReplayUnsafe
}

// ReplayPolicy preserves the legacy outer intent and receipt contract.
func (t *scriptTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplayUnsafe }

// DurableNestedEffects opts the durable session into per-call recovery.
func (t *scriptTool) DurableNestedEffects() bool { return true }

func (t *scriptTool) DurableToolVersion() string { return t.version }

func (t *scriptTool) catalogVersion() string {
	type identity struct {
		Spec    agent.ToolSpec
		Type    string
		Version string
		Replay  durable.ReplayPolicy
	}
	entries := make([]identity, 0, len(t.names))
	for _, name := range t.names {
		entry := t.tools[name]
		var version string
		if v, ok := entry.tool.(interface{ DurableToolVersion() string }); ok {
			version = v.DurableToolVersion()
		}
		entries = append(entries, identity{entry.spec, fmt.Sprintf("%T", entry.tool), version, entry.replay})
	}
	data, _ := json.Marshal(entries)
	hash := sha256.Sum256(data)
	return "quickjs-wasi-3.6.2/2/" + hex.EncodeToString(hash[:])
}

func (t *scriptTool) Execute(ctx context.Context, raw json.RawMessage, _ func(string)) ([]agent.Block, error) {
	started := time.Now()
	var args struct {
		Code    *string `json:"code"`
		Timeout *int    `json:"timeout_ms"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	if args.Code == nil {
		return nil, errors.New("codemode: code must be a string")
	}
	if len(*args.Code) > maxSourceBytes {
		return nil, fmt.Errorf("codemode: source exceeds %d bytes", maxSourceBytes)
	}
	code, options, err := parseSource(*args.Code)
	if err != nil {
		return nil, err
	}
	timeout := options.timeout
	if args.Timeout != nil {
		if *args.Timeout < 1 || *args.Timeout > maxTimeoutMS {
			return nil, fmt.Errorf("codemode: timeout_ms must be between 1 and %d", maxTimeoutMS)
		}
		if options.explicitTimeout && *args.Timeout != timeout {
			return nil, errors.New("codemode: timeout_ms differs between the tool arguments and @options")
		}
		timeout = *args.Timeout
	}
	ctx, cancel := context.WithDeadline(ctx, started.Add(time.Duration(timeout)*time.Millisecond))
	defer cancel()
	vm, err := newVM(ctx)
	if err != nil {
		return nil, err
	}
	defer vm.close()
	effects, _ := durable.NestedEffectsFromContext(ctx)
	run := execution{
		ctx: ctx, tool: t, effects: effects, callID: agent.ToolCallID(ctx),
		replies: make(chan nestedReply, maxToolCalls),
	}
	if t.models != nil {
		run.modelSlots = make(chan struct{}, maxModelParallel)
	}
	if effects != nil {
		run.buffered = make(map[int]nestedReply)
	}
	defer run.stopChildren()
	err = run.execute(vm, code)
	run.stopChildren()
	if vm.output.err != nil {
		err = vm.output.err
	}
	blocks, err := vm.output.result(time.Since(started), options.maxTokens, err, run.unsafeCalls)
	if err == nil {
		blocks = agent.WithToolState(blocks, run.toolState)
	}
	return blocks, err
}

type bridgeState struct {
	Done     bool               `json:"done"`
	Error    *string            `json:"error"`
	Requests []nestedRequest    `json:"requests"`
	Writes   map[string]*string `json:"writes"`
}

type nestedRequest struct {
	ID    int    `json:"id"`
	Name  string `json:"name"`
	Args  string `json:"args"`
	Model bool   `json:"model,omitempty"`
}

type nestedReply struct {
	Op    string  `json:"op"`
	ID    int     `json:"id"`
	Value any     `json:"value,omitempty"`
	Error *string `json:"error,omitempty"`
	fatal error
}

type execution struct {
	ctx             context.Context
	tool            *scriptTool
	effects         *durable.NestedEffects
	callID          string
	deliveries      []int
	buffered        map[int]nestedReply
	replies         chan nestedReply
	cancel          context.CancelFunc
	calls           int
	running         int
	unsafeCalls     int
	valueBytes      int
	modelSlots      chan struct{}
	modelCalls      int
	modelInputBytes int
	toolState       json.RawMessage
}

func (r *execution) execute(vm *vm, code string) error {
	snapshot, err := r.loadStore()
	if err != nil {
		return fmt.Errorf("load codemode store: %w", err)
	}
	if r.effects != nil {
		r.deliveries, err = r.effects.Deliveries(r.ctx)
		if err != nil {
			return err
		}
	}
	snapshot, err = mergeValues(snapshot, nil)
	if err != nil {
		return err
	}
	storeJSON := make(map[string]string, len(snapshot))
	for key, value := range snapshot {
		storeJSON[key] = string(value)
	}
	catalog := make([]discoveryTool, 0, len(r.tool.names))
	for _, name := range r.tool.names {
		catalog = append(catalog, r.tool.tools[name].discovery)
	}
	childCtx, cancel := context.WithCancel(nestedContext{Context: r.ctx})
	r.cancel = cancel
	var message any = map[string]any{"op": "start", "code": code, "catalog": catalog, "store": storeJSON, "modelsEnabled": r.tool.models != nil}
	for {
		state, err := vm.dispatch(message)
		if err != nil {
			return err
		}
		if vm.output.err != nil {
			return vm.output.err
		}
		if state.Done {
			if r.effects != nil {
				if err := r.effects.Verify(r.ctx, r.calls); err != nil {
					return err
				}
				if len(r.deliveries) != 0 {
					return fmt.Errorf("%w: script ended before recorded delivery of call %d", durable.ErrConflict, r.deliveries[0])
				}
			}
			if state.Error != nil {
				return errors.New(*state.Error)
			}
			if err := r.ctx.Err(); err != nil {
				return err
			}
			writes := make(map[string]json.RawMessage, len(state.Writes))
			for key, value := range state.Writes {
				if value == nil {
					writes[key] = nil
				} else {
					writes[key] = json.RawMessage(*value)
				}
			}
			if _, err := mergeValues(snapshot, writes); err != nil {
				return err
			}
			if store, ok := r.tool.store.(*transcriptStore); ok {
				r.toolState, err = store.delta(r.ctx, snapshot, writes)
				if err != nil {
					return err
				}
			}
			return r.applyStore(writes)
		}
		if err := r.startCalls(childCtx, state.Requests); err != nil {
			return err
		}
		ranJobs, err := vm.drainJobs()
		if err != nil {
			return err
		}
		message = map[string]string{"op": "poll"}
		if !ranJobs && r.running == 0 {
			if r.effects != nil {
				if err := r.effects.Verify(r.ctx, r.calls); err != nil {
					return err
				}
			}
			return errors.New("script is waiting for a promise with no pending tool calls")
		}
		reply, ready, err := r.nextReply(!ranJobs)
		if err != nil {
			return err
		}
		if ready {
			message = reply
		}
	}
}

func (r *execution) stopChildren() {
	if r.cancel != nil {
		r.cancel()
	}
}

// Nested calls share the outer request's cancellation and deadline. The host
// context's values, including its single durable intent ID, belong to the
// outer call. Children use the invocation's fixed allowlist as their scope.
type nestedContext struct{ context.Context }

func (nestedContext) Value(any) any { return nil }
