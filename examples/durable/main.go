// Command durable runs an approval workflow and stores its receipt in SQLite.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/tsukisic/gopi/durable"
)

var receipt = durable.DocumentDefinition{Key: "order/42/receipt", Version: 1}

func main() {
	path := flag.String("db", "durable-example.sqlite", "path to the SQLite database")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := run(ctx, *path); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, path string) (err error) {
	runtime, err := durable.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, runtime.Close()) }()

	if err := register(runtime); err != nil {
		return err
	}
	id, err := runtime.Submit(ctx, durable.Submission{
		Key:     "order-42",
		Kind:    "order",
		Version: 1,
		Input:   42,
	})
	if err != nil {
		return err
	}
	if _, err := runtime.Signal(ctx, id, "approved", true); err != nil {
		return err
	}

	changes, err := runtime.WatchDocument(receipt, 0)
	if err != nil {
		return err
	}
	if err := runtime.RunUntilIdle(ctx); err != nil {
		return err
	}
	task, err := runtime.Wait(ctx, id)
	if err != nil {
		return err
	}
	if task.Status == durable.Failed {
		return errors.New(task.Error)
	}
	doc, err := changes.Next(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("task %d %s, receipt revision %d: %s\n", id, task.Status, doc.Revision, doc.Value)
	return nil
}

func register(runtime *durable.Runtime) error {
	if err := runtime.Register(durable.TaskDefinition{
		Kind:         "quote",
		Version:      1,
		InitialPhase: "estimate",
		Phases:       map[string]durable.PhaseFunc{"estimate": estimate},
	}); err != nil {
		return err
	}
	return runtime.Register(durable.TaskDefinition{
		Kind:         "order",
		Version:      1,
		InitialPhase: "approval",
		Phases: map[string]durable.PhaseFunc{
			"approval": waitForApproval,
			"quote":    requestQuote,
			"receipt":  publishReceipt,
		},
	})
}

func waitForApproval(ctx context.Context, task *durable.TaskContext) error {
	return task.Commit(ctx, func(tx *durable.Tx) error {
		return tx.Sleep("quote", nil, time.Time{}, "approved")
	})
}

func requestQuote(ctx context.Context, task *durable.TaskContext) error {
	state := task.Task()
	if state.Wake == nil || state.Wake.Signal != "approved" || string(state.Wake.Value) != "true" {
		return errors.New("order approval required")
	}
	return task.Commit(ctx, func(tx *durable.Tx) error {
		child, err := tx.Child(durable.Submission{
			Key:     "quote",
			Kind:    "quote",
			Version: 1,
			Input:   state.Input,
		})
		if err != nil {
			return err
		}
		return tx.Wait("receipt", child, child)
	})
}

func estimate(ctx context.Context, task *durable.TaskContext) error {
	outcome, err := task.Tool(ctx, durable.ToolCall{
		Key:       "estimate",
		Name:      "standard-quote",
		Arguments: task.Task().Input,
		Replay:    durable.ReplaySafe,
	}, func(_ context.Context, intent durable.ToolIntent) (any, error) {
		return map[string]any{"order": intent.Arguments, "price_cents": 1250}, nil
	})
	if err != nil {
		return err
	}
	if outcome.Status != durable.ToolCompleted {
		return errors.New(outcome.Error)
	}
	return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Complete(outcome.Result) })
}

func publishReceipt(ctx context.Context, task *durable.TaskContext) error {
	var childID durable.TaskID
	if err := json.Unmarshal(task.Task().Checkpoint, &childID); err != nil {
		return err
	}
	child, err := task.GetTask(ctx, childID)
	if err != nil {
		return err
	}
	if child.Status != durable.Completed {
		return fmt.Errorf("quote failed: %s", child.Error)
	}
	return task.Commit(ctx, func(tx *durable.Tx) error {
		if err := tx.PutDocument(receipt, child.Result); err != nil {
			return err
		}
		return tx.Complete(child.Result)
	})
}
