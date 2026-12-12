package durablesession

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
)

func TestChildTurnLimitPreservesFollowUpAndDrainsHooks(t *testing.T) {
	for _, mode := range []sdk.QueueMode{sdk.QueueOne, sdk.QueueAll} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			path := filepath.Join(t.TempDir(), "child.sqlite")
			const childID = "worker"
			controls := sdk.NewControls(false)
			if err := controls.SetQueueMode(false, mode); err != nil {
				t.Fatal(err)
			}
			prov := terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
				return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "answer"}}}, nil
			})
			cfg := sdk.Config{CWD: t.TempDir(), Provider: prov, Model: "test", Controls: controls}
			events := make(chan TurnEndEvent, 6)
			leaseReleases := make(chan durable.TaskID, 6)
			evictions := make(chan *Session, 3)
			open := func(limit int) *Session {
				t.Helper()
				var root *Session
				var err error
				root, err = OpenWithOptions(ctx, path, cfg, Options{
					ChildResolver: func(context.Context, *Session, string) (ChildSpec, error) {
						return ChildSpec{Config: cfg, MaxTurns: limit, Hooks: HookFuncs{
							OnTurnEnd: func(ctx context.Context, ev TurnEndEvent) error {
								if agent.IdentityFromContext(ctx).AgentID != childID {
									t.Errorf("hook context belongs to %+v", agent.IdentityFromContext(ctx))
								}
								events <- ev
								return nil
							},
						}}, nil
					},
					OnChildSettleTx: func(tx *durable.Tx, sub durable.TurnSubmission, _ string) error {
						if err := tx.DeleteWriteLeasesByConversation(sub.ConversationID); err != nil {
							return err
						}
						tx.AfterCommit(func() { leaseReleases <- sub.GenerationID })
						return nil
					},
					OnChildSettled: func(sub durable.TurnSubmission, _ string) {
						child := root.loadedConversation(sub.ConversationID)
						if err := root.CloseChild(sub.ConversationID); err != nil {
							t.Error(err)
						}
						evictions <- child
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := root.Close(); err != nil {
						t.Error(err)
					}
				})
				return root
			}
			submit := func(root *Session, key string, queued ...string) {
				t.Helper()
				if err := root.Transaction(ctx, func(tx *durable.Tx) error {
					receipt, err := root.SubmitChildTurnTx(tx, ChildTurnRequest{ConversationID: childID, TurnKey: key, Prompt: key})
					if err != nil {
						return err
					}
					for _, input := range queued {
						if err := EnqueueFollowUpKeepTx(tx, childID, input); err != nil {
							return err
						}
					}
					return tx.PutWriteLease(durable.WriteLease{
						LeaseKey: key, ConversationID: childID, TaskID: receipt.Submission.GenerationID, Path: cfg.CWD,
					})
				}); err != nil {
					t.Fatal(err)
				}
				root.EnsureBackgroundScheduler()
			}
			wait := func(key, want string) TurnRecord {
				t.Helper()
				var result TurnRecord
				pollChildCompaction(t, ctx, func() bool {
					turn, _, found, err := ReadTurn(ctx, path, childID, key)
					if err != nil {
						t.Fatal(err)
					}
					result = turn
					return found && turn.Status == want
				})
				return result
			}

			root := open(1)
			pending := []string{"follow up 1", "follow up 2"}
			submit(root, "first", pending...)
			first := wait("first", "failed")
			if first.Summary != "answer" {
				t.Fatalf("committed answer was lost: %+v", first)
			}
			if err := root.Close(); err != nil {
				t.Fatal(err)
			}
			if len(evictions) != 1 {
				t.Fatal("first child projection was not evicted")
			}
			if child := <-evictions; child == nil || child.notify.started {
				t.Fatal("evicted child owns a notification dispatcher")
			}

			root = open(len(pending) + 1)
			if err := root.Transaction(ctx, func(tx *durable.Tx) error {
				state, err := readStateConv(tx, childID)
				if err != nil {
					return err
				}
				var got []string
				for _, item := range state.Inbox {
					if item.Mode == inboxFollowUp {
						got = append(got, item.Input.Content[0].Text)
					}
				}
				if !slices.Equal(got, pending) {
					return fmt.Errorf("reopened follow-ups = %v, want %v", got, pending)
				}
				queued, err := tx.QueuedSubmissions(childID)
				if err != nil {
					return err
				}
				if len(queued) != len(pending) {
					return fmt.Errorf("maxTurns consumed queued receipts: %+v", queued)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			submit(root, "second")
			second := wait("second", "completed")
			submit(root, "third")
			third := wait("third", "completed")
			if err := root.Transaction(ctx, func(tx *durable.Tx) error {
				leases, err := tx.ListWriteLeases()
				if err != nil {
					return err
				}
				if len(leases) != 0 {
					return fmt.Errorf("child leases survived settlement: %+v", leases)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := root.Close(); err != nil {
				t.Fatal(err)
			}
			for _, turn := range []TurnRecord{first, second, third} {
				select {
				case released := <-leaseReleases:
					if released != turn.GenerationID {
						t.Fatalf("released lease for generation %d, want %d", released, turn.GenerationID)
					}
				default:
					t.Fatalf("missing lease release for generation %d", turn.GenerationID)
				}
				select {
				case event := <-events:
					if event.AgentID != childID || event.GenerationID != turn.GenerationID ||
						event.Status != turn.Status || event.SessionID == "" || event.CWD != cfg.CWD {
						t.Errorf("wrong TurnEnd for %+v: %+v", turn, event)
					}
				default:
					t.Fatal("root closed before delivering TurnEnd")
				}
			}
			if len(events) != 0 || len(leaseReleases) != 0 {
				t.Fatal("duplicate TurnEnd or lease release")
			}
			select {
			case <-root.notify.done:
			default:
				t.Fatal("root notification dispatcher is still running")
			}
			if len(evictions) != 2 {
				t.Fatal("later child projections were not evicted")
			}
			<-evictions
			last := <-evictions
			var consumed []string
			for _, msg := range last.Messages() {
				if msg.Role == "user" && len(msg.Content) > 0 && slices.Contains(pending, msg.Content[0].Text) {
					consumed = append(consumed, msg.Content[0].Text)
				}
			}
			if !slices.Equal(consumed, pending) {
				t.Fatalf("follow-ups consumed = %v, want %v", consumed, pending)
			}
		})
	}
}
