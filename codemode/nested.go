package codemode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
)

type preparedCall struct {
	req    nestedRequest
	entry  toolEntry
	model  *modelCall
	replay durable.ReplayPolicy
	args   any
	err    error
}

func (r *execution) prepareCall(req nestedRequest) preparedCall {
	call := preparedCall{req: req, args: json.RawMessage(req.Args)}
	if req.Model {
		return r.prepareModelCall(call)
	}
	call.entry = r.tool.tools[req.Name]
	call.replay = call.entry.replay
	switch {
	case call.entry.tool == nil:
		call.err = fmt.Errorf("tool %q is unavailable", req.Name)
	case len(req.Args) > maxTextBytes:
		call.err = errors.New("nested tool arguments exceed the byte limit")
	default:
		var args map[string]any
		if err := json.Unmarshal([]byte(req.Args), &args); err != nil || args == nil {
			call.err = errors.New("nested tool arguments must be a JSON object")
		} else {
			call.args = args
			if err := call.entry.schema.Validate(args); err != nil {
				call.err = fmt.Errorf("invalid arguments for %s: %w", req.Name, err)
			}
		}
	}
	return call
}

func (r *execution) startCalls(ctx context.Context, requests []nestedRequest) error {
	if len(requests) == 0 {
		return nil
	}
	if len(requests) > maxToolCalls-r.calls {
		return errors.New("nested call limit exceeded")
	}
	first := r.calls + 1
	calls := make([]preparedCall, 0, len(requests))
	for i, req := range requests {
		if req.ID != first+i {
			return errors.New("invalid nested call sequence")
		}
		calls = append(calls, r.prepareCall(req))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var effects []*durable.NestedEffect
	if r.effects != nil {
		specs := make([]durable.ToolCall, 0, len(calls))
		for _, call := range calls {
			policy := call.replay
			if call.err != nil {
				policy = durable.ReplaySafe
			}
			name := call.req.Name
			if call.model != nil {
				name = modelJournalPrefix + name
			}
			specs = append(specs, durable.ToolCall{Name: name, Arguments: call.args, Replay: policy})
		}
		var err error
		effects, err = r.effects.Admit(ctx, first, specs)
		if err != nil {
			return err
		}
	}
	r.calls += len(calls)
	r.running += len(calls)
	for i, call := range calls {
		if call.err == nil && call.replay != durable.ReplaySafe {
			r.unsafeCalls++
		}
		childCtx := ctx
		if r.callID != "" {
			childCtx = agent.WithToolCallID(ctx, r.callID+"/"+strconv.Itoa(call.req.ID))
		}
		if effects != nil {
			effect := effects[i]
			go func() { r.replies <- r.invokeDurableNested(childCtx, effect, call) }()
		} else if call.err != nil && call.model == nil {
			r.replies <- errorReply(call.req.ID, call.err)
		} else {
			go func() { r.replies <- r.invokeNested(childCtx, call) }()
		}
	}
	return nil
}

func (r *execution) invokeNested(ctx context.Context, call preparedCall) (reply nestedReply) {
	id := call.req.ID
	defer func() {
		if recovered := recover(); recovered != nil {
			reply = errorReply(id, fmt.Errorf("tool %q panicked: %v", call.req.Name, recovered))
		}
	}()
	value, err := r.executeNested(ctx, call, json.RawMessage(call.req.Args))
	if err != nil {
		return errorReply(id, err)
	}
	return value.reply(id)
}

type nestedValue struct {
	Text  string          `json:"text,omitempty"`
	Image *agent.Block    `json:"image,omitempty"`
	JSON  json.RawMessage `json:"json,omitempty"`
}

func (v nestedValue) reply(id int) nestedReply {
	value := any(v.Text)
	if v.Image != nil {
		value = &scriptImage{Block: *v.Image, Note: v.Image.Text}
	}
	if v.JSON != nil {
		value = v.JSON
	}
	return nestedReply{Op: "settle", ID: id, Value: value}
}

type scriptImage struct {
	agent.Block
	Note string `json:"note"`
}

// StructuredTool supplies a JSON result for calls made by codemode. Its
// ordinary Execute method remains the direct model-facing entry point.
// A valid value can carry an operation-level error such as an exit code or
// MCP isError. Return a Go error to reject the script's promise.
type StructuredTool = agent.StructuredTool

func (r *execution) invokeDurableNested(ctx context.Context, effect *durable.NestedEffect, call preparedCall) nestedReply {
	outcome, err := effect.Run(ctx, func(ctx context.Context, intent durable.ToolIntent) (any, error) {
		return r.executeNested(ctx, call, intent.Arguments)
	})
	id := call.req.ID
	if err != nil {
		return nestedReply{ID: id, fatal: err}
	}
	if outcome.Status != durable.ToolCompleted {
		err := errors.New(outcome.Error)
		if call.model != nil && outcome.Status == durable.ToolInterrupted {
			result, resultErr := modelFailure(call.model.method, call.model.ref, err)
			if resultErr == nil {
				return result.reply(id)
			}
		}
		return errorReply(id, err)
	}
	var value nestedValue
	if err := json.Unmarshal(outcome.Result, &value); err != nil {
		return nestedReply{ID: id, fatal: fmt.Errorf("decode nested receipt %s: %w", outcome.Intent.ID, err)}
	}
	return value.reply(id)
}

func (r *execution) executeNested(ctx context.Context, call preparedCall, args json.RawMessage) (nestedValue, error) {
	if call.model != nil {
		return r.executeModel(ctx, call, args)
	}
	if call.err != nil {
		return nestedValue{}, call.err
	}
	if err := ctx.Err(); err != nil {
		return nestedValue{}, err
	}
	if tool, ok := call.entry.tool.(StructuredTool); ok {
		result, err := tool.ExecuteStructured(ctx, args)
		if err != nil {
			return nestedValue{}, fmt.Errorf("tool %q: %w", call.req.Name, err)
		}
		if len(result) > maxValueBytes {
			return nestedValue{}, errors.New("nested tool result exceeds the script byte limit")
		}
		if !json.Valid(result) {
			return nestedValue{}, fmt.Errorf("tool %q returned invalid structured JSON", call.req.Name)
		}
		return nestedValue{JSON: result}, nil
	}
	blocks, err := call.entry.tool.Execute(ctx, args, nil)
	if err != nil {
		return nestedValue{}, fmt.Errorf("tool %q: %w", call.req.Name, err)
	}
	var text strings.Builder
	var picture *agent.Block
	size := 0
	for _, block := range blocks {
		size += len(block.Text) + len(block.Data) + len(block.MIMEType)
		if size > maxValueBytes {
			return nestedValue{}, errors.New("nested tool result exceeds the script byte limit")
		}
		switch block.Type {
		case "text":
			if text.Len() > 0 {
				text.WriteByte('\n')
			}
			text.WriteString(block.Text)
		case "image":
			if picture == nil {
				value := agent.Block{Type: "image", MIMEType: block.MIMEType, Data: block.Data}
				picture = &value
			}
		}
	}
	if picture != nil {
		picture.Text = text.String()
		return nestedValue{Image: picture}, nil
	}
	return nestedValue{Text: text.String()}, nil
}

func errorReply(id int, err error) nestedReply {
	message := err.Error()
	if len(message) > 4096 {
		message = message[:4096] + "..."
	}
	return nestedReply{Op: "settle", ID: id, Error: &message}
}

// nextReply replays the known delivery order, buffering replies that reach
// this attempt early. After the recorded prefix, delivery follows arrival.
func (r *execution) nextReply(wait bool) (nestedReply, bool, error) {
	for {
		expected := 0
		if len(r.deliveries) > 0 {
			expected = r.deliveries[0]
			if wait && expected > r.calls {
				return nestedReply{}, false, fmt.Errorf("%w: script did not issue nested call %d before waiting", durable.ErrConflict, expected)
			}
		}
		var reply nestedReply
		if saved, ok := r.buffered[expected]; ok {
			reply = saved
			delete(r.buffered, expected)
		} else if expected == 0 && len(r.buffered) != 0 {
			first := maxToolCalls + 1
			for id := range r.buffered {
				first = min(first, id)
			}
			reply = r.buffered[first]
			delete(r.buffered, first)
		} else if wait {
			select {
			case reply = <-r.replies:
			case <-r.ctx.Done():
				return nestedReply{}, false, r.ctx.Err()
			}
		} else {
			select {
			case reply = <-r.replies:
			default:
				return nestedReply{}, false, nil
			}
		}
		if reply.fatal != nil {
			return nestedReply{}, false, reply.fatal
		}
		if expected != 0 && reply.ID != expected {
			r.buffered[reply.ID] = reply
			continue
		}
		reply, err := r.receive(reply)
		if err != nil {
			return nestedReply{}, false, err
		}
		if expected != 0 {
			r.deliveries = r.deliveries[1:]
		} else if r.effects != nil {
			if err := r.effects.Delivered(r.ctx, reply.ID); err != nil {
				return nestedReply{}, false, err
			}
		}
		return reply, true, nil
	}
}

func (r *execution) receive(reply nestedReply) (nestedReply, error) {
	r.running--
	switch value := reply.Value.(type) {
	case string:
		r.valueBytes += len(value)
	case *scriptImage:
		r.valueBytes += len(value.Data) + len(value.Text) + len(value.MIMEType)
	case json.RawMessage:
		r.valueBytes += len(value)
	}
	if r.valueBytes > maxValueBytes {
		return reply, errors.New("nested tool results exceed the script byte limit")
	}
	return reply, nil
}
