package trace

import (
	"context"
	"log/slog"
	"strings"
	"time"
)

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

// GatewayResponse records a response header even when the HTTP response
// subsequently fails protocol decoding or is retried.
func GatewayResponse(ctx context.Context, requestID string) {
	o, ok := ctx.Value(observerKey{}).(observer)
	if !ok || o.rec == nil {
		return
	}
	requestID = strings.TrimSpace(requestID)
	if requestID == "" || len(requestID) > 128 || strings.ContainsFunc(requestID, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.')
	}) {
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
