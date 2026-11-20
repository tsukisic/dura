package tui

import (
	"errors"
	"strings"
	"testing"

	"github.com/tsukisic/gopi/agent"
)

func TestRetryDiagnosticsStayInTranscript(t *testing.T) {
	m := &model{transcript: newTranscript()}
	m.event(agent.Event{Type: agent.EventAgentStart})
	m.event(agent.Event{Type: agent.EventAutoRetryStart, Attempt: 1, MaxAttempts: 3, DelayMS: 5300, Error: "upstream unavailable"})
	if status := m.activityLabel(); !strings.Contains(status, "Retry 1/3 in") {
		t.Fatalf("waiting status: %q", status)
	}
	m.event(agent.Event{Type: agent.EventAutoRetryEnd})
	m.event(agent.Event{Type: agent.EventAgentEnd, Error: "upstream unavailable"})
	// Both the engine and the operation report the final failure.
	m.op.cancel = func() {}
	m.finishOperation(errors.New("upstream unavailable"))
	if got := len(m.transcript.rows); got != 2 {
		t.Fatalf("got %d rows, want one retry and one final failure", got)
	}
	if got := m.transcript.rows[1]; got.title != "Error" || textOf(got.message) != "upstream unavailable" {
		t.Fatalf("unexpected final row: %#v", got)
	}
	if !m.retryAt.IsZero() || !m.workStarted.IsZero() {
		t.Fatal("clock remained active")
	}
}
