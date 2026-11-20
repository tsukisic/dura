package cli

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/resources"
	"github.com/tsukisic/gopi/rpc"
	"github.com/tsukisic/gopi/session"
	"github.com/tsukisic/gopi/workspace"
)

func TestRPCSlashPromptLifecycle(t *testing.T) {
	for _, engine := range []string{"session", "durable"} {
		for _, outcome := range []string{"template", "skill", "failure", "abort", "handled"} {
			t.Run(engine+"/"+outcome, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				wantPrompt := "Review patch"
				if outcome == "skill" {
					wantPrompt = "<skill name=\"diff\" location=\"/fixture/diff/SKILL.md\">\nReferences are relative to /fixture/diff.\n\nReview a diff\n</skill>\n\npatch"
				}
				calls := 0
				streaming := make(chan struct{})
				p := hookTestProvider(func(ctx context.Context, req agent.Request) (agent.Reply, error) {
					calls++
					if got := req.Messages[0].Content[0].Text; got != wantPrompt {
						t.Errorf("model prompt = %q, want %q", got, wantPrompt)
					}
					switch outcome {
					case "failure":
						return agent.Reply{}, errors.New("generation failed")
					case "abort":
						close(streaming)
						<-ctx.Done()
						return agent.Reply{}, ctx.Err()
					default:
						return hookTextReply(), nil
					}
				})
				w, err := workspace.Open(ctx, "", engine, session.Config{Provider: p, Model: "fixture"})
				if err != nil {
					t.Fatal(err)
				}
				defer w.Close()
				cmds := &commandSet{session: w, res: &resources.Resources{
					Prompts: []resources.Prompt{{Name: "review", Content: "Review $1"}},
					Skills:  []resources.Skill{{Name: "diff", Path: "/fixture/diff/SKILL.md", Content: "Review a diff"}},
				}}
				in, commands := io.Pipe()
				events, out := io.Pipe()
				defer commands.Close()
				defer events.Close()
				stopIO := context.AfterFunc(ctx, func() { commands.Close(); events.Close() })
				defer stopIO()
				done := make(chan error, 1)
				go func() {
					err := rpc.Run(ctx, w, in, out, cmds)
					out.CloseWithError(err)
					in.Close()
					done <- err
				}()
				send := json.NewEncoder(commands)
				message := "/review patch"
				switch outcome {
				case "skill":
					message = "/skill:diff patch"
				case "handled":
					message = "/session"
				}
				if err := send.Encode(map[string]string{"id": "prompt", "type": "prompt", "message": message}); err != nil {
					t.Fatal(err)
				}
				if outcome != "abort" {
					commands.Close()
				}
				next := json.NewDecoder(events)
				var order []string
				var abortOK bool
				for {
					var record struct {
						ID      string
						Type    string
						Success bool
						Error   string
						Aborted bool
						Data    struct{ Disposition string }
					}
					err := next.Decode(&record)
					if err == io.EOF {
						break
					}
					if err != nil {
						t.Fatal(err)
					}
					switch record.Type {
					case "response":
						if record.ID == "abort" {
							abortOK = record.Success
							continue
						}
						want := "started"
						if outcome == "handled" {
							want = "handled"
						}
						if record.ID != "prompt" || !record.Success || record.Data.Disposition != want {
							t.Fatalf("prompt response = %+v, want %q", record, want)
						}
					case "agent_start", "agent_end":
						if outcome == "abort" && record.Type == "agent_start" {
							// Send abort after the provider enters Stream, while
							// the client continues to drain the message events.
							go func() {
								select {
								case <-ctx.Done():
								case <-streaming:
									_ = send.Encode(map[string]string{"id": "abort", "type": "abort"})
								}
								commands.Close()
							}()
						}
					case "agent_settled":
						if record.Aborted != (outcome == "abort") || (record.Error != "") != (outcome == "abort" || outcome == "failure") {
							t.Fatalf("settled = %+v", record)
						}
					default:
						continue
					}
					order = append(order, record.Type)
				}
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				want := []string{"response", "agent_start", "agent_end", "agent_settled"}
				if outcome == "handled" {
					want = []string{"response"}
				}
				if !slices.Equal(order, want) || abortOK != (outcome == "abort") ||
					(outcome == "handled" && calls != 0) || (outcome != "handled" && calls != 1) {
					t.Fatalf("events = %v, expected %v, abort reply = %v, model calls = %d", order, want, abortOK, calls)
				}
			})
		}
	}
}
