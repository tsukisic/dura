// Package trace writes and reads whitelist-only execution trace JSONL logs.
// SQLite receipts remain the source of truth; trace records process observability
// (state transitions, recovery dispositions, and agent DAG edges)
// without ever persisting credentials or raw message/tool payloads.
package trace

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Event is a strictly whitelisted execution-side observability record.
type Event struct {
	SessionID        string    `json:"session_id,omitempty"`
	ConversationID   string    `json:"conversation_id,omitempty"`
	TaskID           int64     `json:"task_id,omitempty"`
	StepID           string    `json:"step_id,omitempty"`
	Attempt          int       `json:"attempt,omitempty"`
	GatewayRequestID string    `json:"gateway_request_id,omitempty"`
	Time             time.Time `json:"time"`
	Kind             string    `json:"kind"`
	TraceID          string    `json:"trace_id,omitempty"`
	AgentID          string    `json:"agent_id,omitempty"`
	ParentAgentID    string    `json:"parent_agent_id,omitempty"`
	ToolCallID       string    `json:"tool_call_id,omitempty"`
	IntentID         string    `json:"intent_id,omitempty"`
	ToolName         string    `json:"tool_name,omitempty"`
	Phase            string    `json:"phase,omitempty"`
	Disposition      string    `json:"disposition,omitempty"`
	Status           string    `json:"status,omitempty"`
	ExitCode         *int      `json:"exit_code,omitempty"`
	KillReason       string    `json:"kill_reason,omitempty"`
	DurationMS       int64     `json:"duration_ms,omitempty"`
	Engine           string    `json:"engine,omitempty"`
	ErrorKind        string    `json:"error_kind,omitempty"`
}

// Filter selects matching trace events.
type Filter struct {
	SessionID  string
	TraceID    string
	AgentID    string
	ToolCallID string
	IntentID   string
	Kind       string
}

func (f Filter) matches(e Event) bool {
	if f.SessionID != "" && e.SessionID != f.SessionID {
		return false
	}
	if f.TraceID != "" && e.TraceID != f.TraceID {
		return false
	}
	if f.AgentID != "" && e.AgentID != f.AgentID {
		return false
	}
	if f.ToolCallID != "" && e.ToolCallID != f.ToolCallID {
		return false
	}
	if f.IntentID != "" && e.IntentID != f.IntentID {
		return false
	}
	if f.Kind != "" && e.Kind != f.Kind {
		return false
	}
	return true
}

// Recorder appends sanitized whitelist events to a JSONL file.
type Recorder struct {
	mu   sync.Mutex
	file *os.File
}

// OpenRecorder opens or creates a JSONL trace file for append.
func OpenRecorder(path string) (*Recorder, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	return &Recorder{file: f}, nil
}

// Record writes one event line. A nil receiver is a safe no-op.
func (r *Recorder) Record(e Event) error {
	if r == nil {
		return nil
	}
	if e.Time.IsZero() {
		e.Time = time.Now().UTC()
	}
	e.ErrorKind = sanitizeToken(e.ErrorKind)
	e.KillReason = sanitizeToken(e.KillReason)
	e.Disposition = sanitizeToken(e.Disposition)
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.file == nil {
		return os.ErrClosed
	}
	_, err = r.file.Write(data)
	return err
}

// Close closes the underlying file.
func (r *Recorder) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.file == nil {
		return nil
	}
	err := r.file.Close()
	r.file = nil
	return err
}

func sanitizeToken(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 64 {
		s = s[:64]
	}
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, s)
}

// ReadFile reads trace events matching filter, tolerating a truncated final line
// (e.g. if the process received SIGKILL mid-write).
func ReadFile(path string, filter Filter) ([]Event, error) {
	return ReadFileContext(context.Background(), path, filter)
}

// ReadFileContext reads matching trace events until EOF or cancellation.
func ReadFileContext(ctx context.Context, path string, filter Filter) ([]Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return read(ctx, f, filter)
}

// Read parses JSONL trace events from r, skipping a corrupt trailing line if any.
func Read(r io.Reader, filter Filter) ([]Event, error) {
	return read(context.Background(), r, filter)
}

func read(ctx context.Context, r io.Reader, filter Filter) ([]Event, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 16*1024), 1<<20)
	var events []Event
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var e Event
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			// Tolerate partial line from abrupt process crash.
			continue
		}
		if filter.matches(e) {
			events = append(events, e)
		}
	}
	return events, scanner.Err()
}

// Format renders a compact human-readable timeline and any parent->child agent DAG edges.
func Format(w io.Writer, events []Event) error {
	if len(events) == 0 {
		_, err := fmt.Fprintln(w, "no matching trace events")
		return err
	}
	var edges []string
	seenEdge := map[string]bool{}
	for _, e := range events {
		ts := e.Time.UTC().Format("15:04:05.000")
		var parts []string
		parts = append(parts, ts, e.Kind)
		if e.TraceID != "" {
			parts = append(parts, "trace="+e.TraceID)
		}
		if e.AgentID != "" {
			agentLabel := e.AgentID
			if e.ParentAgentID != "" {
				agentLabel = e.ParentAgentID + "->" + e.AgentID
				edge := e.ParentAgentID + " -> " + e.AgentID
				if !seenEdge[edge] {
					seenEdge[edge] = true
					edges = append(edges, edge)
				}
			}
			parts = append(parts, "agent="+agentLabel)
		}
		if e.ToolName != "" {
			parts = append(parts, "tool="+e.ToolName)
		}
		if e.ToolCallID != "" {
			parts = append(parts, "call="+e.ToolCallID)
		}
		if e.IntentID != "" {
			parts = append(parts, "intent="+e.IntentID)
		}
		if e.Disposition != "" {
			parts = append(parts, "disp="+e.Disposition)
		}
		if e.Phase != "" {
			parts = append(parts, "phase="+e.Phase)
		}
		if e.Status != "" {
			parts = append(parts, "status="+e.Status)
		}
		if e.ExitCode != nil {
			parts = append(parts, fmt.Sprintf("exit=%d", *e.ExitCode))
		}
		if e.KillReason != "" {
			parts = append(parts, "kill="+e.KillReason)
		}
		if e.DurationMS > 0 {
			parts = append(parts, fmt.Sprintf("ms=%d", e.DurationMS))
		}
		if e.Engine != "" {
			parts = append(parts, "engine="+e.Engine)
		}
		if _, err := fmt.Fprintln(w, strings.Join(parts, " ")); err != nil {
			return err
		}
	}
	if len(edges) > 0 {
		if _, err := fmt.Fprintf(w, "\nagent dag:\n  %s\n", strings.Join(edges, "\n  ")); err != nil {
			return err
		}
	}
	return nil
}
