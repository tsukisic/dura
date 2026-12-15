package codingtools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/internal/procmanager"
)

type ProcessScope struct {
	Manager      *procmanager.Manager
	RootID       func() string
	RootAlias    string
	Owner        string
	WorkDir      string
	Sandbox      string
	Network      bool
	AcquireWrite func(context.Context) (func() error, error)
	CheckStart   func(context.Context) error
}

func (s ProcessScope) rootID(ctx context.Context) string {
	if s.RootAlias != "" {
		return s.RootAlias
	}
	if id := procmanager.RootIDFromContext(ctx); id != "" {
		return id
	}
	if s.RootID != nil {
		return s.RootID()
	}
	return ""
}

// WithBackground extends the bash tool already selected by the policy.
func WithBackground(tools []agent.Tool, backend *RestrictedHostBackend, scope ProcessScope) []agent.Tool {
	if scope.Manager == nil {
		return tools
	}
	for i, tool := range tools {
		if tool.Spec().Name == "bash" {
			tools[i] = backgroundBash{sync: tool, backend: backend, scope: scope}
			return append(tools, bashIO{scope: scope})
		}
	}
	return tools
}

type backgroundBash struct {
	sync    agent.Tool
	backend *RestrictedHostBackend
	scope   ProcessScope
}

func (b backgroundBash) Spec() agent.ToolSpec {
	spec := b.sync.Spec()
	spec.Parameters = json.RawMessage(strings.Replace(string(spec.Parameters), `"command":`, `"background":{"type":"boolean","default":false,"description":"Start explicitly in the background"},"command":`, 1))
	return spec
}

func (b backgroundBash) DurableToolVersion() string {
	if v, ok := b.sync.(interface{ DurableToolVersion() string }); ok {
		return v.DurableToolVersion() + "/background"
	}
	return "background"
}

func (backgroundBash) ReplayPolicy() durable.ReplayPolicy { return durable.ReplayUnsafe }

func (b backgroundBash) Execute(ctx context.Context, raw json.RawMessage, update func(string)) ([]agent.Block, error) {
	var intent struct{ Background bool }
	if err := json.Unmarshal(raw, &intent); err != nil || !intent.Background {
		return b.sync.Execute(ctx, raw, update)
	}
	args, err := decodeBashArgs(raw)
	if err != nil {
		return nil, err
	}
	root := b.scope.rootID(ctx)
	if root == "" {
		return nil, errors.New("background bash requires an attached root session")
	}
	var release func() error
	if b.scope.AcquireWrite != nil {
		release, err = b.scope.AcquireWrite(ctx)
		if err != nil {
			return nil, err
		}
	}
	var timeout time.Duration
	if args.Timeout != nil {
		timeout = args.effectiveTimeout()
	}
	result, err := b.scope.Manager.Start(ctx, procmanager.Info{
		Root: root, Owner: b.scope.Owner, WorkDir: b.scope.WorkDir,
		Sandbox: b.scope.Sandbox, Network: b.scope.Network, Command: *args.Command,
	}, func(ctx context.Context) (*exec.Cmd, func() error, error) {
		if b.scope.CheckStart != nil {
			if err := b.scope.CheckStart(ctx); err != nil {
				return nil, nil, err
			}
		}
		if b.backend == nil {
			cmd, err := prepareHostCommand(ctx, b.scope.WorkDir, *args.Command)
			return cmd, nil, err
		}
		runner, ok := b.backend.runner.(BackgroundCommandRunner)
		if !ok {
			return nil, nil, errors.New("background commands require a compatible OS sandbox runner")
		}
		return runner.PrepareCommand(ctx, b.scope.WorkDir, *args.Command)
	}, release, timeout)
	return processResultBlocks(result, err)
}

type bashIO struct{ scope ProcessScope }

func (bashIO) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name: "bash_io", Description: "Poll, kill, or list background bash processes in your session.",
		Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"properties":{"action":{"type":"string","enum":["poll","kill","list"],"default":"poll"},"proc_id":{"type":"string"},"wait_ms":{"type":"integer","minimum":0,"maximum":30000,"default":5000}}}`),
	}
}

func (bashIO) ReplayPolicy() durable.ReplayPolicy { return durable.ReplayUnsafe }

func (b bashIO) Execute(ctx context.Context, raw json.RawMessage, _ func(string)) ([]agent.Block, error) {
	raw, err := validateObjectArgs(ctx, raw)
	if err != nil {
		return nil, err
	}
	args := struct {
		Action string `json:"action"`
		ID     string `json:"proc_id"`
		Wait   int    `json:"wait_ms"`
	}{Action: "poll", Wait: 5000}
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&args); err != nil {
		return nil, err
	}
	if args.Wait < 0 || args.Wait > 30000 {
		return nil, errors.New("wait_ms must be between 0 and 30000")
	}
	root := b.scope.rootID(ctx)
	if root == "" {
		return nil, errors.New("bash_io requires an attached root session")
	}
	if args.Action == "list" {
		lost, err := b.scope.Manager.Lost(ctx, root)
		return processResultBlocks(append(b.scope.Manager.Snapshot(root, false), lost...), err)
	}
	if args.ID == "" {
		return nil, errors.New("proc_id is required")
	}
	switch args.Action {
	case "poll":
		result, err := b.scope.Manager.Poll(ctx, root, args.ID, time.Duration(args.Wait)*time.Millisecond)
		return processResultBlocks(result, err)
	case "kill":
		result, err := b.scope.Manager.Kill(ctx, root, args.ID)
		return processResultBlocks(result, err)
	default:
		return nil, fmt.Errorf("unknown bash_io action %q", args.Action)
	}
}

// CloseSessionProcesses releases process-owned leases before SQLite closes.
func (b bashIO) CloseSessionProcesses(ctx context.Context, sessionID string) error {
	if b.scope.RootAlias != "" {
		sessionID = b.scope.RootAlias
	}
	if sessionID == "" {
		return nil
	}
	return b.scope.Manager.Stop(ctx, sessionID, nil)
}

// ModelContext is read only at an already admitted model step.
func (b bashIO) ModelContext(ctx context.Context) string {
	root := b.scope.rootID(ctx)
	if root == "" {
		return ""
	}
	var output strings.Builder
	for _, info := range b.scope.Manager.TakeNotifications(root, b.scope.Owner) {
		fmt.Fprintf(&output, "\nBackground process %s exited with code %d. Use bash_io to read its output.", info.ID, *info.ExitCode)
	}
	return output.String()
}

func processResultBlocks(result any, err error) ([]agent.Block, error) {
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return nil, err
	}
	return textResult(string(raw)), nil
}
