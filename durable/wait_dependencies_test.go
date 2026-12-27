package durable_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/durable"
)

func submitDependencyTask(t *testing.T, ctx context.Context, r *durable.Runtime, kind string) durable.TaskID {
	t.Helper()
	id, err := r.Submit(ctx, durable.Submission{Kind: kind, Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func dependencySleeper() durable.TaskDefinition {
	return durable.TaskDefinition{Kind: "work", Version: 1, InitialPhase: "park", Phases: map[string]durable.PhaseFunc{
		"park": func(ctx context.Context, task *durable.TaskContext) error {
			return task.Commit(ctx, func(tx *durable.Tx) error {
				return tx.Sleep("finish", nil, time.Time{}, "ready")
			})
		},
		"finish": finishTask,
	}}
}

func TestWaitTasksWakesWithTerminalDependencies(t *testing.T) {
	t.Parallel()
	for _, policy := range []durable.WaitPolicy{durable.WaitAny, durable.WaitAllSettled} {
		t.Run(string(policy), func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "dependencies.sqlite")
			r, err := durable.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			register(t, r, dependencySleeper())
			done := submitDependencyTask(t, ctx, r, "work")
			pending := submitDependencyTask(t, ctx, r, "work")
			waiter := durable.TaskDefinition{Kind: "waiter", Version: 1, InitialPhase: "wait",
				Phases: map[string]durable.PhaseFunc{
					"wait": func(ctx context.Context, task *durable.TaskContext) error {
						return task.Commit(ctx, func(tx *durable.Tx) error {
							return tx.WaitTasks("finish", "checkpoint", policy, pending, done)
						})
					},
					"finish": func(ctx context.Context, task *durable.TaskContext) error {
						want := []durable.TaskID{done}
						if policy == durable.WaitAllSettled {
							want = []durable.TaskID{pending, done}
						}
						snapshot := task.Task()
						if snapshot.Wake == nil || snapshot.Wake.Reason != durable.WakeTasks ||
							!slices.Equal(snapshot.Wake.Tasks, want) || string(snapshot.Checkpoint) != "\"checkpoint\"" {
							return fmt.Errorf("unexpected wake: %+v", snapshot.Wake)
						}
						return finishTask(ctx, task)
					},
				},
			}
			register(t, r, waiter)
			if result, err := r.Signal(ctx, done, "ready", nil); err != nil || result != durable.SignalDelivered {
				t.Fatalf("signal first dependency: %q, %v", result, err)
			}
			if err := r.RunUntilIdle(ctx); err != nil {
				t.Fatal(err)
			}
			wait := submitDependencyTask(t, ctx, r, "waiter")
			if err := r.RunUntilIdle(ctx); err != nil {
				t.Fatal(err)
			}
			if policy == durable.WaitAllSettled {
				if err := r.Close(); err != nil {
					t.Fatal(err)
				}
				r = openRuntime(t, path)
				defer r.Close()
				register(t, r, dependencySleeper(), waiter)
				graph, err := r.TaskGraph(ctx)
				node := graph.Tasks[wait]
				if err != nil || node.Status != durable.Waiting || node.Policy != policy ||
					!slices.Equal(node.On, []durable.TaskID{pending, done}) {
					t.Fatalf("parked waiter: %+v, %v", node, err)
				}
				if err := r.Cancel(ctx, pending, "dependency canceled"); err != nil {
					t.Fatal(err)
				}
				if err := r.RunUntilIdle(ctx); err != nil {
					t.Fatal(err)
				}
			}
			receipt, err := r.GetTask(ctx, wait)
			if err != nil || receipt.Status != durable.Completed {
				t.Fatalf("waiter result: %+v, %v", receipt, err)
			}
			if policy == durable.WaitAny {
				dep, err := r.GetTask(ctx, pending)
				if err != nil || dep.Status != durable.Sleeping || dep.CancelRequested {
					t.Fatalf("remaining dependency: %+v, %v", dep, err)
				}
			}
		})
	}
}

func TestWaitTasksChecksCyclesAndOwnership(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r, err := durable.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var first, second, child durable.TaskID
	register(t, r,
		durable.TaskDefinition{Kind: "first", Version: 1, InitialPhase: "wait", Phases: map[string]durable.PhaseFunc{
			"wait": func(ctx context.Context, task *durable.TaskContext) error {
				return task.Commit(ctx, func(tx *durable.Tx) error {
					return tx.WaitTasks("finish", nil, durable.WaitAllSettled, second)
				})
			},
			"finish": finishTask,
		}},
		durable.TaskDefinition{Kind: "second", Version: 1, InitialPhase: "test", Phases: map[string]durable.PhaseFunc{
			"test": func(ctx context.Context, task *durable.TaskContext) error {
				return task.Commit(ctx, func(tx *durable.Tx) error {
					if err := tx.WaitTasks("test", nil, durable.WaitAny, first); !errors.Is(err, durable.ErrWaitCycle) ||
						!strings.Contains(err.Error(), fmt.Sprintf("[%d %d %d]", second, first, second)) {
						return fmt.Errorf("two-task cycle: %w", err)
					}
					if err := tx.WaitTasks("test", nil, durable.WaitAny, second); !errors.Is(err, durable.ErrWaitCycle) {
						return fmt.Errorf("self cycle: %w", err)
					}
					if err := tx.WaitTasks("test", nil, durable.WaitAllSettled, 999); !errors.Is(err, durable.ErrNotFound) {
						return fmt.Errorf("missing dependency: %w", err)
					}
					if err := tx.Wait("test", nil, first); err == nil {
						return errors.New("legacy child wait accepted a root")
					}
					if err := tx.WaitTasks("test", nil, durable.WaitFailFast, first); err == nil {
						return errors.New("failFast accepted a root")
					}
					var err error
					child, err = tx.Child(durable.Submission{Key: "one", Kind: "child", Version: 1})
					if err != nil {
						return err
					}
					return tx.Complete(nil)
				})
			},
		}},
		durable.TaskDefinition{Kind: "child", Version: 1, InitialPhase: "test", Phases: map[string]durable.PhaseFunc{
			"test": func(ctx context.Context, task *durable.TaskContext) error {
				return task.Commit(ctx, func(tx *durable.Tx) error {
					if err := tx.WaitTasks("test", nil, durable.WaitAllSettled, second); !errors.Is(err, durable.ErrWaitCycle) {
						return fmt.Errorf("ownership cycle: %w", err)
					}
					return tx.WaitTasks("finish", nil, durable.WaitAny)
				})
			},
			"finish": func(ctx context.Context, task *durable.TaskContext) error {
				wake := task.Task().Wake
				if wake == nil || wake.Reason != durable.WakeTasks || len(wake.Tasks) != 0 {
					return fmt.Errorf("empty wait wake: %+v", wake)
				}
				return finishTask(ctx, task)
			},
		}},
	)
	first = submitDependencyTask(t, ctx, r, "first")
	second = submitDependencyTask(t, ctx, r, "second")
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	for _, id := range []durable.TaskID{first, second, child} {
		receipt, err := r.GetTask(ctx, id)
		if err != nil || receipt.Status != durable.Completed {
			t.Fatalf("cycle test task %d: %+v, %v", id, receipt, err)
		}
	}
}

func TestCancelWaiterLeavesUnownedDependencyLive(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r, err := durable.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	register(t, r, dependencySleeper())
	dep := submitDependencyTask(t, ctx, r, "work")
	register(t, r, durable.TaskDefinition{Kind: "waiter", Version: 1, InitialPhase: "wait",
		Phases: map[string]durable.PhaseFunc{
			"wait": func(ctx context.Context, task *durable.TaskContext) error {
				return task.Commit(ctx, func(tx *durable.Tx) error {
					return tx.WaitTasks("finish", nil, durable.WaitAllSettled, dep)
				})
			},
			"finish": finishTask,
		},
		Abort: func(ctx context.Context, task *durable.TaskContext) error {
			return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Abort("cleanup") })
		},
	})
	wait := submitDependencyTask(t, ctx, r, "waiter")
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Cancel(ctx, wait, "cancel waiter"); err != nil {
		t.Fatal(err)
	}
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	receipt, err := r.GetTask(ctx, wait)
	if err != nil || receipt.Status != durable.Canceled || string(receipt.Result) != "\"cleanup\"" {
		t.Fatalf("canceled waiter: %+v, %v", receipt, err)
	}
	task, err := r.GetTask(ctx, dep)
	if err != nil || task.Status != durable.Sleeping || task.CancelRequested {
		t.Fatalf("unowned dependency: %+v, %v", task, err)
	}
}

func TestWaitFailFastCancelsOtherOwnedDependencies(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r, err := durable.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var failed, remaining, cleanup durable.TaskID
	register(t, r, dependencySleeper(),
		durable.TaskDefinition{Kind: "fail", Version: 1, InitialPhase: "start", Phases: map[string]durable.PhaseFunc{
			"start": func(ctx context.Context, task *durable.TaskContext) error {
				return task.Commit(ctx, func(tx *durable.Tx) error {
					var err error
					cleanup, err = tx.Child(durable.Submission{Key: "cleanup", Kind: "cleanup", Version: 1})
					if err != nil {
						return err
					}
					return tx.Fail("dependency failed", nil)
				})
			},
		}},
		durable.TaskDefinition{Kind: "cleanup", Version: 1, InitialPhase: "start",
			Phases: map[string]durable.PhaseFunc{"start": finishTask},
			Abort: func(ctx context.Context, task *durable.TaskContext) error {
				return task.Commit(ctx, func(tx *durable.Tx) error {
					failedTask, err := tx.GetTask(failed)
					if err != nil || failedTask.Status != durable.Completing {
						return fmt.Errorf("held failure: %+v, %w", failedTask, err)
					}
					other, err := tx.GetTask(remaining)
					if err != nil || !other.CancelRequested {
						return fmt.Errorf("sibling cancellation before cleanup: %+v, %w", other, err)
					}
					return tx.Abort(nil)
				})
			},
		},
		durable.TaskDefinition{Kind: "owner", Version: 1, InitialPhase: "wait", Phases: map[string]durable.PhaseFunc{
			"wait": func(ctx context.Context, task *durable.TaskContext) error {
				return task.Commit(ctx, func(tx *durable.Tx) error {
					var err error
					failed, err = tx.Child(durable.Submission{Key: "fail", Kind: "fail", Version: 1})
					if err != nil {
						return err
					}
					remaining, err = tx.Child(durable.Submission{Key: "work", Kind: "work", Version: 1})
					if err != nil {
						return err
					}
					return tx.WaitTasks("finish", nil, durable.WaitFailFast, failed, remaining)
				})
			},
			"finish": func(ctx context.Context, task *durable.TaskContext) error {
				wake := task.Task().Wake
				if wake == nil || wake.Reason != durable.WakeTasks || !slices.Equal(wake.Tasks, []durable.TaskID{failed, remaining}) {
					return fmt.Errorf("failFast wake: %+v", wake)
				}
				return finishTask(ctx, task)
			},
		}},
	)
	owner := submitDependencyTask(t, ctx, r, "owner")
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[durable.TaskID]durable.TaskStatus{
		owner: durable.Completed, failed: durable.Failed, remaining: durable.Canceled, cleanup: durable.Canceled,
	} {
		receipt, err := r.GetTask(ctx, id)
		if err != nil || receipt.Status != want {
			t.Fatalf("task %d: %+v, want %s, err %v", id, receipt, want, err)
		}
	}
}

func TestForegroundStopTracksOnlyEffectiveDependencies(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	r := openRuntime(t, filepath.Join(t.TempDir(), "foreground.sqlite"))
	register(t, r, dependencySleeper(), durable.TaskDefinition{
		Kind: "background", Version: 1, InitialPhase: "finish",
		Phases: map[string]durable.PhaseFunc{"finish": finishTask},
		OnTerminal: func(tx *durable.Tx, task durable.Task) error {
			_, _, err := tx.SettleSubmission(task.ID, durable.SubmissionCompleted, "", "")
			return err
		},
	})
	waiter := submitDependencyTask(t, ctx, r, "work")
	dep, err := r.Submit(ctx, durable.Submission{Kind: "background", Version: 1, Background: true})
	if err != nil {
		t.Fatal(err)
	}
	subscribe := func(key string) {
		t.Helper()
		if err := r.Transaction(ctx, func(tx *durable.Tx) error {
			_, err := tx.PutSubmission(durable.TurnSubmission{
				TurnKey: "background-turn", GenerationID: dep, NotifyTaskID: waiter, NotifyKey: key,
			})
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Transaction(ctx, func(tx *durable.Tx) error {
		_, err := tx.PutSubmission(durable.TurnSubmission{
			TurnKey: "attached", Kind: durable.SubmissionKindInput, GenerationID: dep,
			NotifyTaskID: waiter, NotifyKey: "ready",
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	subscribe("unused")
	stop, err := r.RunForegroundUntilBlocked(ctx, waiter)
	if err != nil || stop.Reason != durable.ForegroundExternal || stop.Task.Status != durable.Sleeping || stop.Changed != nil {
		t.Fatalf("unrelated background work changed external park: %+v, %v", stop, err)
	}
	subscribe("ready")
	stop, err = r.RunForegroundUntilBlocked(ctx, waiter)
	if err != nil || stop.Reason != durable.ForegroundInternal || stop.Changed == nil {
		t.Fatalf("expected internal wait with subscription: %+v, %v", stop, err)
	}

	// Complete the dependency before consuming Changed. The foreground retry
	// must see the already-persisted signal and finish without another update.
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stop.Changed:
	default:
		t.Fatal("lost the completion notification")
	}
	stop, err = r.RunForegroundUntilBlocked(ctx, waiter)
	if err != nil || stop.Reason != durable.ForegroundTerminal || stop.Task.Status != durable.Completed {
		t.Fatalf("expected completed target: %+v, %v", stop, err)
	}
}

func TestForegroundStopIgnoresUnrelatedTimers(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	now := time.Now()
	r, err := durable.OpenWithOptions(filepath.Join(t.TempDir(), "timers.sqlite"), durable.Options{
		Now: func() time.Time { return now },
		SetTimer: func(time.Time, func()) func() {
			cancel()
			return func() {}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	register(t, r, dependencySleeper(), durable.TaskDefinition{
		Kind: "timer", Version: 1, InitialPhase: "sleep", Phases: map[string]durable.PhaseFunc{
			"sleep": func(ctx context.Context, task *durable.TaskContext) error {
				return task.Commit(ctx, func(tx *durable.Tx) error {
					return tx.Sleep("finish", nil, now.Add(time.Hour))
				})
			},
			"finish": finishTask,
		},
	}, durable.TaskDefinition{
		Kind: "terminal", Version: 1, InitialPhase: "finish",
		Phases: map[string]durable.PhaseFunc{"finish": finishTask},
	})
	parked := submitDependencyTask(t, ctx, r, "work")
	terminal := submitDependencyTask(t, ctx, r, "terminal")
	timer := submitDependencyTask(t, ctx, r, "timer")
	if err := r.RunForegroundUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[durable.TaskID]durable.ForegroundStopReason{
		parked: durable.ForegroundExternal, terminal: durable.ForegroundTerminal,
	} {
		stop, err := r.RunForegroundUntilBlocked(ctx, id, "timer")
		if err != nil || stop.Reason != want {
			t.Fatalf("stop %d = %+v, want reason %d, err=%v", id, stop, want, err)
		}
	}
	if task, err := r.GetTask(ctx, timer); err != nil || task.Status != durable.Sleeping {
		t.Fatalf("unrelated timer = %+v, %v", task, err)
	}
	if err := r.RunForegroundUntilIdle(ctx, "timer"); !errors.Is(err, context.Canceled) {
		t.Fatalf("whole foreground did not arm its timer: %v", err)
	}
}
