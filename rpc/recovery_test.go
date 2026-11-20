package rpc_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/rpc"
	"github.com/tsukisic/gopi/session"
)

type recoveryProvider func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error)

func (p recoveryProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return p(ctx, req, emit)
}

func recoverySession(t *testing.T, p recoveryProvider) *session.Session {
	t.Helper()
	s, err := session.New(session.Config{Provider: p, Model: "test", Controls: session.NewControls(true)})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func runRecoveryRPC(t *testing.T, s *session.Session, command string) []rpcRecord {
	t.Helper()
	var output bytes.Buffer
	if err := rpc.Run(t.Context(), s, strings.NewReader(command+"\n"), &output); err != nil {
		t.Fatal(err)
	}
	var records []rpcRecord
	decoder := json.NewDecoder(&output)
	for {
		var record rpcRecord
		if err := decoder.Decode(&record); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		records = append(records, record)
	}
	return records
}

func TestRPCAutoRetryExhaustion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts int
		s := recoverySession(t, func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
			attempts++
			return agent.Reply{}, &provider.APIError{StatusCode: 503, Message: "overloaded"}
		})
		records := runRecoveryRPC(t, s, `{"type":"prompt","message":"hello"}`)
		if attempts != 4 {
			t.Fatalf("provider called %d times", attempts)
		}
		checkRecoveryEvents(t, records, "response", "agent_start", "agent_end", "auto_retry_start",
			"agent_start", "agent_end", "auto_retry_start", "agent_start", "agent_end", "auto_retry_start",
			"agent_start", "agent_end", "auto_retry_end", "agent_settled")
		ends := recordsOf(records, "agent_end")
		for i, end := range ends {
			if end["willRetry"] != (i < 3) {
				t.Fatalf("agent_end %d = %v", i, end)
			}
		}
		retryEnd := recordsOf(records, "auto_retry_end")[0]
		if retryEnd["success"] != false || retryEnd["attempt"] != float64(3) || retryEnd["finalError"] != "provider API HTTP 503: overloaded" {
			t.Fatalf("auto_retry_end = %v", retryEnd)
		}
	})
}

type rpcRecord map[string]any

func recoveryEvents(records []rpcRecord) []string {
	var events []string
	for _, record := range records {
		switch kind := record["type"].(string); kind {
		case "response", "agent_start", "agent_end", "agent_settled", "deferred_poll",
			"auto_retry_start", "auto_retry_end", "compaction_start", "compaction_end",
			"summarization_retry_scheduled", "summarization_retry_attempt_start", "summarization_retry_finished":
			events = append(events, kind)
		}
	}
	return events
}

func recordsOf(records []rpcRecord, kind string) []rpcRecord {
	var matching []rpcRecord
	for _, record := range records {
		if record["type"] == kind {
			matching = append(matching, record)
		}
	}
	return matching
}

func checkRecoveryEvents(t *testing.T, records []rpcRecord, expected ...string) {
	t.Helper()
	if events := recoveryEvents(records); !slices.Equal(events, expected) {
		t.Fatalf("events = %v, want %v", events, expected)
	}
}

func recoveryReply(text string) agent.Reply {
	return agent.Reply{
		Content: []agent.Block{{Type: "text", Text: text}}, StopReason: "stop",
	}
}

func TestRPCDeferredPollRetriesTheAcceptedRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var submissions, polls, cancellations int
		handle := &agent.DeferredResponse{PollAfter: time.Second}
		handle.Cancel = func(context.Context) error {
			cancellations++
			return nil
		}
		handle.Poll = func(_ context.Context, emit func(agent.Block) error) (agent.Reply, error) {
			polls++
			switch polls {
			case 1:
				if time.Since(start) < time.Second {
					return agent.Reply{}, fmt.Errorf("polled early")
				}
				return agent.Reply{StopReason: "deferred", Deferred: handle}, nil
			case 2:
				_ = emit(agent.Block{Type: "text", Text: "partial"})
				return agent.Reply{}, io.ErrUnexpectedEOF
			default:
				return recoveryReply("completed"), nil
			}
		}
		s := recoverySession(t, func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
			submissions++
			return agent.Reply{StopReason: "deferred", Deferred: handle}, nil
		})
		records := runRecoveryRPC(t, s, `{"id":"p","type":"prompt","message":"hello"}`)
		checkRecoveryEvents(t, records, "response", "agent_start", "deferred_poll", "deferred_poll",
			"agent_end", "auto_retry_start", "agent_start", "auto_retry_end", "agent_end", "agent_settled")
		if submissions != 1 || polls != 3 || cancellations != 0 {
			t.Fatalf("submitted %d, polled %d, canceled %d", submissions, polls, cancellations)
		}
		for i, event := range recordsOf(records, "deferred_poll") {
			if want := float64(start.Add(time.Duration(i+1) * time.Second).UnixMilli()); event["pollAt"] != want {
				t.Fatalf("deferred_poll = %v, want pollAt %v", event, want)
			}
		}
		ends := recordsOf(records, "agent_end")
		failed := ends[0]["messages"].([]any)[1].(map[string]any)
		if ends[0]["willRetry"] != true || ends[1]["willRetry"] != false || failed["stopReason"] != "error" ||
			failed["content"].([]any)[0].(map[string]any)["text"] != "partial" {
			t.Fatalf("agent_end = %v", ends)
		}
		if retry := recordsOf(records, "auto_retry_start")[0]; retry["attempt"] != float64(1) ||
			retry["maxAttempts"] != float64(3) || retry["delayMs"] != float64(2000) || retry["errorMessage"] != io.ErrUnexpectedEOF.Error() {
			t.Fatalf("auto_retry_start = %v", retry)
		}
		if end := recordsOf(records, "auto_retry_end")[0]; end["success"] != true || end["attempt"] != float64(1) {
			t.Fatalf("auto_retry_end = %v", end)
		}
		if messages := s.Messages(); len(messages) != 2 || messages[1].Content[0].Text != "completed" {
			t.Fatalf("committed messages = %v", messages)
		}
	})
}

func TestRPCAbortWhileWaiting(t *testing.T) {
	for _, test := range []struct {
		name, event, command string
	}{
		{"retry", "auto_retry_start", "abort_retry"},
		{"poll", "deferred_poll", "abort"},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var submissions, polls, cancellations int
				s := recoverySession(t, func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
					submissions++
					if test.name == "retry" {
						return agent.Reply{}, &provider.APIError{StatusCode: 503, Message: "overloaded"}
					}
					return agent.Reply{StopReason: "deferred", Deferred: &agent.DeferredResponse{
						Poll: func(context.Context, func(agent.Block) error) (agent.Reply, error) {
							polls++
							return recoveryReply("polled"), nil
						},
						Cancel: func(context.Context) error { cancellations++; return nil },
					}}, nil
				})
				in, commands := io.Pipe()
				events, out := io.Pipe()
				done := make(chan error, 1)
				go func() {
					done <- rpc.Run(context.Background(), s, in, out)
					out.Close()
				}()
				go func() { _, _ = fmt.Fprintln(commands, `{"type":"prompt","message":"hello"}`) }()
				defer commands.Close()
				defer events.Close()
				decoder := json.NewDecoder(events)
				var records []rpcRecord
				for {
					var record rpcRecord
					if err := decoder.Decode(&record); err != nil {
						t.Fatal(err)
					}
					records = append(records, record)
					if record["type"] == test.event {
						go func() { _, _ = fmt.Fprintf(commands, "{\"id\":\"abort\",\"type\":%q}\n", test.command) }()
					}
					if len(recordsOf(records, "response")) == 2 && len(recordsOf(records, "agent_settled")) == 1 {
						break
					}
				}
				commands.Close()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				if submissions != 1 || polls != 0 || !(cancellations == 1 && test.name == "poll" || cancellations == 0 && test.name == "retry") {
					t.Fatalf("submitted %d, polled %d, canceled %d", submissions, polls, cancellations)
				}
				if count := len(recordsOf(records, "agent_end")); count != 1 {
					t.Fatalf("got %d agent_end events", count)
				}
				if test.name == "retry" {
					end := recordsOf(records, "auto_retry_end")[0]
					if end["success"] != false || end["finalError"] != "Retry cancelled" {
						t.Fatalf("auto_retry_end = %v", end)
					}
				}
				if settled := recordsOf(records, "agent_settled")[0]; settled["aborted"] != (test.name == "poll") {
					t.Fatalf("agent_settled = %v", settled)
				}
			})
		})
	}
}

func TestRPCOverflowCompactionAndSummaryRetry(t *testing.T) {
	for _, kind := range []string{"explicit", "length", "completed", "repeated"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var attempts, summaries int
				s := recoverySession(t, func(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
					if req.System != "" {
						summaries++
						if summaries == 1 {
							return agent.Reply{}, &provider.APIError{StatusCode: 529, Message: "overloaded"}
						}
						return recoveryReply("summary"), nil
					}
					attempts++
					switch {
					case attempts == 1:
						return recoveryReply("previous answer"), nil
					case attempts == 2 || kind == "repeated":
						switch kind {
						case "length":
							return agent.Reply{StopReason: "length", MaxOutputTokens: 20, Usage: agent.Usage{Output: 5}}, nil
						case "completed":
							reply := recoveryReply("completed answer")
							reply.ContextWindow, reply.Usage.Input = 90, 100
							return reply, nil
						default:
							return agent.Reply{}, &provider.APIError{StatusCode: 503, Message: "maximum context length exceeded"}
						}
					default:
						if len(req.Messages) != 2 || !strings.HasSuffix(req.Messages[0].Content[0].Text, "summary") {
							return agent.Reply{}, fmt.Errorf("retry used uncompressed input: %v", req.Messages)
						}
						return recoveryReply("retried answer"), nil
					}
				})
				if err := s.Prompt(t.Context(), "previous question"); err != nil {
					t.Fatal(err)
				}
				records := runRecoveryRPC(t, s, `{"id":"p","type":"prompt","message":"hello"}`)
				expected := []string{"response", "agent_start", "agent_end", "compaction_start",
					"summarization_retry_scheduled", "summarization_retry_attempt_start", "summarization_retry_finished", "compaction_end"}
				wantAttempts := 2
				if kind != "completed" {
					expected = append(expected, "agent_start", "agent_end")
					wantAttempts++
				}
				if kind == "repeated" {
					expected = append(expected, "compaction_end")
				}
				checkRecoveryEvents(t, records, append(expected, "agent_settled")...)
				if attempts != wantAttempts || summaries != 2 {
					t.Fatalf("model calls = %d, summary calls = %d", attempts, summaries)
				}
				if event := recordsOf(records, "summarization_retry_attempt_start")[0]; event["source"] != "compaction" || event["reason"] != "overflow" {
					t.Fatalf("summarization_retry_attempt_start = %v", event)
				}
				ends := recordsOf(records, "compaction_end")
				result := ends[0]["result"].(map[string]any)
				if ends[0]["willRetry"] != (kind != "completed") || result["summary"] != "summary" ||
					result["firstKeptEntryId"] == "" || result["tokensBefore"].(float64) <= 0 ||
					result["estimatedTokensAfter"].(float64) <= 0 {
					t.Fatalf("compaction_end = %v", ends)
				}
				if kind == "completed" && s.Messages()[1].Content[0].Text != "completed answer" {
					t.Fatalf("completed answer was lost: %v", s.Messages())
				}
				if kind == "repeated" && (ends[1]["willRetry"] != false || ends[1]["errorMessage"] == nil || ends[1]["result"] != nil) {
					t.Fatalf("second compaction_end = %v", ends[1])
				}
			})
		})
	}
}
