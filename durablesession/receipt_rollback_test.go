package durablesession_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/sdk"
)

func TestContainedToolRewindsAfterReceiptCommitFails(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	workDir, journalDir := t.TempDir(), t.TempDir()
	journal, err := filejournal.Open(workDir, journalDir)
	if err != nil {
		t.Fatal(err)
	}
	tools, err := codingtools.New(workDir, []string{"edit"})
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(workDir, "out")
	if err := os.WriteFile(target, []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	key, err := codingtools.CanonicalMutationKey(target)
	if err != nil {
		t.Fatal(err)
	}
	wrapped := filejournal.Wrap(tools, journal)[0]
	recovery := *wrapped.(interface{ ToolRecovery() *durable.ToolRecovery }).ToolRecovery()

	recoverImage := recovery.Recover
	var taskID durable.TaskID
	recovery.Recover = func(locked context.Context, intent durable.ToolIntent) error {
		taskID = intent.TaskID
		if bound, ok := codingtools.BoundMutationTarget(locked); !ok || bound != key {
			return errors.New("rollback missing mutation lock context")
		}
		probe, stop := context.WithTimeout(ctx, 25*time.Millisecond)
		defer stop()
		if _, release, err := codingtools.LockMutationPath(probe, key); err == nil {
			release()
			return errors.New("path unlocked before rollback")
		} else if !errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		data, err := os.ReadFile(target)
		if err != nil {
			return err
		}
		if string(data) != "changed" {
			return fmt.Errorf("before rollback: %q", data)
		}
		return recoverImage(locked, intent)
	}
	tool := observedContainedTool{Tool: wrapped, recovery: &recovery, resolve: func(json.RawMessage) (string, error) {
		return target, nil
	}}
	provider := &scriptedProvider{handler: func(agent.Request) (agent.Reply, []agent.Block) {
		return toolReply("call", "edit", `{"path":"out","edits":[{"oldText":"original","newText":"changed"}]}`)
	}}
	path := filepath.Join(t.TempDir(), "failed-receipt.sqlite")
	session, err := durablesession.Open(ctx, path, sdk.Config{Provider: provider, Model: "test", Tools: []agent.Tool{tool}})
	if err != nil {
		t.Fatal(err)
	}

	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Fail only settlement, after the actual edit and intent commit.
	if _, err = db.ExecContext(ctx, `CREATE TRIGGER reject_receipt BEFORE UPDATE OF status ON tools
 WHEN NEW.status = 'completed' BEGIN SELECT RAISE(ABORT, 'receipt rejected'); END`); err != nil {
		t.Fatal(err)
	}
	promptErr := session.Prompt(ctx, "edit")
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	if promptErr == nil || !strings.Contains(promptErr.Error(), "receipt rejected") || taskID == 0 {
		t.Fatalf("prompt=%v task=%d", promptErr, taskID)
	}
	owner, err := durable.AcquireOwnership(path)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := owner.InspectRaw(ctx)
	if err := errors.Join(err, owner.Close()); err != nil || len(raw.Tools) != 0 {
		t.Fatalf("intent survived rollback: %v, %v", raw.Tools, err)
	}

	rewound := false
	for _, task := range raw.Tasks {
		if task.ID == taskID {
			rewound = task.Phase == "call"
		}
	}
	if !rewound {
		t.Fatalf("task %d did not rewind to call", taskID)
	}
	entries, err := os.ReadDir(filepath.Join(journalDir, "file-journal"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("preimage survived rollback: %v, %v", entries, err)
	}
	if content, err := os.ReadFile(target); err != nil || string(content) != "original" {
		t.Fatalf("target = %q, %v", content, err)
	}

	_, release, err := codingtools.LockMutationPath(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	err = os.WriteFile(target, []byte("newer"), 0600)
	release()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, "DROP TRIGGER reject_receipt"); err != nil {
		t.Fatal(err)
	}
	// Retrying the conditional edit must see the newer file, so oldText no longer matches.
	provider = &scriptedProvider{handler: func(agent.Request) (agent.Reply, []agent.Block) { return textReply("done") }}
	session, err = durablesession.Open(ctx, path, sdk.Config{Provider: provider, Model: "test", Tools: []agent.Tool{wrapped}})
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(session.Resume(ctx), session.Close()); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != "newer" {
		t.Fatalf("after resume: %q, %v", data, err)
	}
}
