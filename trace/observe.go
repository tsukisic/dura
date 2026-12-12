package trace

import (
	"context"
	"log/slog"
	"regexp"
	"strings"
	"time"
)

var gatewayRequestIDPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)

type observerKey struct{}

type observer struct {
	rec  *Recorder
	step Event
}

// WithStep scopes observations to one runtime step. Its identity fields are
// copied to each event without changing the outbound request identity.
func WithStep(ctx context.Context, rec *Recorder, step Event) context.Context {
	return context.WithValue(ctx, observerKey{}, observer{rec: rec, step: step})
}

// Observe records an event for the current step, if tracing is enabled.
func Observe(ctx context.Context, kind, status string, started time.Time) {
	o, ok := ctx.Value(observerKey{}).(observer)
	if !ok || o.rec == nil {
		return
	}
	e := o.step
	e.Kind, e.Status = kind, status
	e.DurationMS = time.Since(started).Milliseconds()
	o.record(e)
}

// RecordEvent attaches the current step identity to a detailed event. A
// supplied recorder also permits standalone callers without a runtime step.
func RecordEvent(ctx context.Context, rec *Recorder, e Event) {
	if o, ok := ctx.Value(observerKey{}).(observer); ok {
		if rec == nil {
			rec = o.rec
		}
		step := o.step
		e.SessionID, e.ConversationID = step.SessionID, step.ConversationID
		e.TaskID, e.StepID, e.Attempt = step.TaskID, step.StepID, step.Attempt
		e.TraceID, e.AgentID, e.ParentAgentID = step.TraceID, step.AgentID, step.ParentAgentID
	}
	if rec != nil {
		(observer{rec: rec}).record(e)
	}
}

// GatewayResponse records a response header even when the HTTP response
// subsequently fails protocol decoding or is retried.
func GatewayResponse(ctx context.Context, requestID string) {
	o, ok := ctx.Value(observerKey{}).(observer)
	if !ok || o.rec == nil {
		return
	}
	requestID = strings.TrimSpace(requestID)
	if !gatewayRequestIDPattern.MatchString(requestID) {
		return
	}
	e := o.step
	e.Kind, e.GatewayRequestID = "gateway_response", requestID
	o.record(e)
}

func (o observer) record(e Event) {
	if err := o.rec.Record(e); err != nil {
		slog.Warn("record execution observation", "kind", e.Kind, "task_id", e.TaskID, "error", err)
	}
}
