package rpc_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/rpc"
	"github.com/tsukisic/gopi/session"
	"github.com/tsukisic/gopi/workspace"
)

func runRecoveryPrompt(t *testing.T, w *workspace.Workspace, abortOn, abortCommand string) []rpcRecord {
	t.Helper()
	in, commands := io.Pipe()
	events, out := io.Pipe()
	defer commands.Close()
	defer events.Close()
	done := make(chan error, 1)
	go func() {
		err := rpc.Run(t.Context(), w, in, out)
		out.CloseWithError(err)
		in.Close()
		done <- err
	}()
	if _, err := io.WriteString(commands, "{\"id\":\"prompt\",\"type\":\"prompt\",\"message\":\"recover\"}\n"); err != nil {
		t.Fatal(err)
	}
	if abortOn == "" {
		commands.Close()
	}
	decoder := json.NewDecoder(events)
	var records []rpcRecord
	for {
		var record rpcRecord
		err := decoder.Decode(&record)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		records = append(records, record)
		if record["type"] == abortOn {
			if err := json.NewEncoder(commands).Encode(rpcRecord{"type": abortCommand, "id": "abort"}); err != nil {
				t.Fatal(err)
			}
			commands.Close()
			abortOn = ""
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// The abort reply and the terminal event can race each other.
	abortReplied := false
	for i, record := range records {
		if record["id"] == "abort" {
			if record["success"] != true {
				t.Fatalf("abort reply = %v", record)
			}
			abortReplied = true
			records = append(records[:i], records[i+1:]...)
			break
		}
	}
	if abortOn != "" {
		t.Fatalf("missing event %s", abortOn)
	}
	if abortCommand != "" && !abortReplied {
		t.Fatal("missing abort response")
	}
	response := records[0]
	data, _ := response["data"].(map[string]any)
	if response["id"] != "prompt" || data["disposition"] != "started" {
		t.Fatalf("prompt reply = %v", response)
	}
	return records
}

func TestRPCModelRetryEventPairing(t *testing.T) {
	for _, engine := range []string{"session", "durable"} {
		for _, outcome := range []string{"success", "failure", "abort_retry", "abort_wait", "abort_running"} {
			t.Run(engine+"/"+outcome, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					calls := 0
					p := recoveryProvider(func(ctx context.Context, _ agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
						calls++
						if calls == 1 {
							return agent.Reply{}, &provider.APIError{StatusCode: 503, Message: "overloaded"}
						}
						if outcome == "failure" {
							return agent.Reply{}, errors.New("model refused request")
						}
						if outcome == "abort_running" {
							if err := emit(agent.Block{Type: "text", Text: "partial answer"}); err != nil {
								return agent.Reply{}, err
							}
							<-ctx.Done()
							return agent.Reply{}, ctx.Err()
						}
						return recoveryReply("recovered"), nil
					})
					w, err := workspace.Open(t.Context(), "", engine, session.Config{
						Provider: p, Model: "fixture", Controls: session.NewControls(true),
					})
					if err != nil {
						t.Fatal(err)
					}
					defer w.Close()
					var abortOn, abortCommand string
					want := []string{"response", "agent_start", "agent_end", "auto_retry_start"}
					switch outcome {
					case "abort_retry", "abort_wait":
						abortOn, abortCommand = "auto_retry_start", "abort_retry"
						if outcome == "abort_wait" {
							abortCommand = "abort"
						}
						want = append(want, "auto_retry_end")
					case "abort_running":
						abortOn, abortCommand = "message_update", "abort"
						want = append(want, "agent_start", "agent_end", "auto_retry_end")
					case "success":
						want = append(want, "agent_start", "auto_retry_end", "agent_end")
					case "failure":
						want = append(want, "agent_start", "agent_end", "auto_retry_end")
					}
					records := runRecoveryPrompt(t, w, abortOn, abortCommand)
					checkRecoveryEvents(t, records, append(want, "agent_settled")...)
					end := recordsOf(records, "auto_retry_end")[0]
					settled := recordsOf(records, "agent_settled")[0]
					ends := recordsOf(records, "agent_end")
					if ends[0]["willRetry"] != true || end["attempt"] != float64(1) ||
						end["success"] != (outcome == "success") || settled["aborted"] != (abortCommand == "abort") ||
						calls != len(ends) {
						t.Fatalf("calls=%d, ends=%v, retry=%v, settled=%v", calls, ends, end, settled)
					}
					switch outcome {
					case "abort_wait", "abort_running", "abort_retry":
						if end["finalError"] != "Retry cancelled" {
							t.Fatalf("retry end = %v", end)
						}
					case "failure":
						if end["finalError"] != "model refused request" || !strings.Contains(settled["error"].(string), "model refused request") {
							t.Fatalf("retry end = %v, settled = %v", end, settled)
						}
					}
				})
			})
		}
	}
}

func TestRPCOverflowEventPairing(t *testing.T) {
	for _, engine := range []string{"session", "durable"} {
		for _, outcome := range []string{"success", "summary_failure", "repeated_overflow", "abort", "abort_retry"} {
			t.Run(engine+"/"+outcome, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					calls, summaries := 0, 0
					p := recoveryProvider(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
						if req.System != "" {
							summaries++
							switch outcome {
							case "abort":
								<-ctx.Done()
								return agent.Reply{}, ctx.Err()
							case "abort_retry":
								return agent.Reply{}, &provider.APIError{StatusCode: 503, Message: "summary overloaded"}
							case "summary_failure":
								return agent.Reply{}, errors.New("summary rejected")
							default:
								return recoveryReply("prior context"), nil
							}
						}
						calls++
						if calls == 2 || calls == 3 && outcome == "repeated_overflow" {
							return agent.Reply{}, session.ErrContextOverflow
						}
						if calls == 3 && (len(req.Messages) != 2 || !strings.HasSuffix(req.Messages[0].Content[0].Text, "prior context")) {
							return agent.Reply{}, errors.New("retry used uncompressed context")
						}
						return recoveryReply("answer"), nil
					})
					w, err := workspace.Open(t.Context(), "", engine, session.Config{
						Provider: p, Model: "fixture", Controls: session.NewControls(true),
					})
					if err != nil {
						t.Fatal(err)
					}
					defer w.Close()
					if err := w.Prompt(t.Context(), "earlier prompt"); err != nil {
						t.Fatal(err)
					}
					var abortOn, abortCommand string
					want := []string{"response", "agent_start", "agent_end", "compaction_start"}
					switch outcome {
					case "abort":
						abortOn, abortCommand = "compaction_start", "abort"
					case "abort_retry":
						abortOn, abortCommand = "summarization_retry_scheduled", "abort_retry"
						want = append(want, "summarization_retry_scheduled", "summarization_retry_finished")
					}
					want = append(want, "compaction_end")
					retried := outcome == "success" || outcome == "repeated_overflow"
					if retried {
						want = append(want, "agent_start", "agent_end")
					}
					if outcome == "repeated_overflow" {
						want = append(want, "compaction_end")
					}
					records := runRecoveryPrompt(t, w, abortOn, abortCommand)
					checkRecoveryEvents(t, records, append(want, "agent_settled")...)
					compactions := recordsOf(records, "compaction_end")
					end := compactions[0]
					settled := recordsOf(records, "agent_settled")[0]
					if end["reason"] != "overflow" || end["willRetry"] != retried ||
						end["aborted"] != (outcome == "abort") || settled["aborted"] != (outcome == "abort") ||
						(settled["error"] == nil) != (outcome == "success") || summaries > 1 {
						t.Fatalf("calls=%d, summaries=%d, compaction=%v, settled=%v", calls, summaries, end, settled)
					}
					if retried {
						result, _ := end["result"].(map[string]any)
						if calls != 3 || summaries != 1 || result["summary"] != "prior context" {
							t.Fatalf("calls=%d, summaries=%d, result=%v", calls, summaries, result)
						}
					} else if calls != 2 {
						t.Fatalf("calls=%d", calls)
					}
					if outcome == "repeated_overflow" && (compactions[1]["errorMessage"] == nil || compactions[1]["willRetry"] != false) {
						t.Fatalf("final overflow = %v", compactions[1])
					}
				})
			})
		}
	}
}
