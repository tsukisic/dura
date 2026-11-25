package durablesession_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/sdk/durabletool"
)

func TestAbortKeepsSuccessfulToolResults(t *testing.T) {
	for _, replay := range []durable.ReplayPolicy{durable.ReplaySafe, durable.ReplayUnsafe} {
		for _, round := range []string{"ordinary-only", "with-park"} {
			t.Run(string(replay)+"/"+round, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				started := make(chan string, 3)
				dir := t.TempDir()
				execute := func(ctx context.Context, name string) ([]agent.Block, error) {
					if err := appendAttempt(filepath.Join(dir, name+".attempts"), name); err != nil {
						return nil, err
					}
					started <- name
					<-ctx.Done()
					return []agent.Block{{Type: "text", Text: name + " effect completed"}}, nil
				}
				names := []string{"ordinary", "second"}
				tools := []agent.Tool{batchTool{
					spec: agent.ToolSpec{Name: "ordinary"}, replay: replay,
					run: func(ctx context.Context) ([]agent.Block, error) {
						return execute(ctx, "ordinary")
					},
				}}
				if round == "with-park" {
					names = append(names, "park")
					tools = append(tools, durabletool.ToolRegistration{
						Definition: agent.ToolSpec{Name: "second"}, Replay: replay,
						OutputSchema: json.RawMessage(`{"type":"boolean"}`),
						Run: func(ctx context.Context, _ durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
							output, err := execute(ctx, "second")
							return durabletool.ToolExecution{Result: &durabletool.ToolResult{
								Output: output, StructuredOutput: json.RawMessage("true"),
							}}, err
						},
					}, durabletool.ToolRegistration{
						Definition: agent.ToolSpec{Name: "park"},
						Run: func(context.Context, durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
							return durabletool.ToolExecution{Park: &durabletool.ToolPark{Signals: []string{"resume"}}}, nil
						},
					})
				} else {
					tools = append(tools, batchTool{
						spec: agent.ToolSpec{Name: "second"}, replay: replay,
						run: func(ctx context.Context) ([]agent.Block, error) {
							return execute(ctx, "second")
						},
					})
				}
				continuations := make(chan []agent.Message, 1)
				cfg := sdk.Config{Provider: batchModel(names, continuations), Model: "fixture", Tools: tools,
					ToolExecution: agent.ToolExecutionParallel}
				db := filepath.Join(dir, "session.sqlite")
				s, err := durablesession.Open(ctx, db, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				done := make(chan error, 1)
				go func() { done <- s.Prompt(ctx, "run") }()
				awaitBatch(t, ctx, started)
				awaitBatch(t, ctx, started)
				var toolsAPI durabletool.DurableTools = s.DurableTools()
				if round == "with-park" {
					for {
						receipts, err := toolsAPI.ToolTasks(ctx)
						if err != nil {
							t.Fatal(err)
						}
						if len(receipts) == 3 && receipts[2].Status == durable.Sleeping {
							break
						}
						select {
						case <-time.After(time.Millisecond):
						case <-ctx.Done():
							t.Fatal("tool did not park")
						}
					}
				}
				s.Abort()
				if err := awaitBatch(t, ctx, done); !errors.Is(err, context.Canceled) {
					t.Fatalf("abort = %v", err)
				}
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				reopened, err := durablesession.Open(ctx, db, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer reopened.Close()
				var messages []agent.Message
				for _, message := range reopened.Messages() {
					if message.Role == "tool" {
						messages = append(messages, message)
					}
				}
				if len(messages) != len(names) {
					t.Fatalf("tool results = %+v", messages)
				}
				for i, name := range names[:2] {
					got := messages[i]
					if got.ToolCallID != name+"-call" || got.IsError || len(got.Content) != 1 || got.Content[0].Text != name+" effect completed" {
						t.Errorf("result for %s = %+v", name, got)
					}
					attempts, err := os.ReadFile(filepath.Join(dir, name+".attempts"))
					if err != nil || string(attempts) != name+"\n" {
						t.Errorf("effects for %s = %q, %v", name, attempts, err)
					}
				}
				if round == "with-park" {
					receipts, err := reopened.ToolTasks(ctx)
					if err != nil || len(receipts) != 3 {
						t.Fatalf("SDK receipts = %+v, %v", receipts, err)
					}
					if got := receipts[1]; got.Status != durable.Canceled || got.Result == nil || string(got.Result.StructuredOutput) != "true" {
						t.Errorf("SDK successful receipt = %+v", got)
					}
					if receipts[2].Status != durable.Canceled || !messages[2].IsError {
						t.Errorf("parked tool after abort = %+v, message = %+v", receipts[2], messages[2])
					}
				}
				if len(continuations) != 0 {
					t.Fatalf("model continuations = %d", len(continuations))
				}
			})
		}
	}
}
