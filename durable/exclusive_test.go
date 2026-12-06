package durable_test

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/durable"
)

func TestDatabaseExclusiveAcrossProcesses(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir := t.TempDir()
	path := filepath.Join(dir, "state.sqlite")
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDatabaseLockProcess$")
	command.Env = append(os.Environ(), "DURA_LOCK_DATABASE="+path)
	command.Stderr = os.Stderr
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = command.Process.Kill()
		_ = command.Wait()
	}()
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(line) != "locked" {
		t.Fatalf("lock process readiness = %q", line)
	}

	second, err := durable.Open(path)
	if err == nil {
		_ = second.Close()
		t.Fatal("second process acquired an exclusively locked database")
	}
	lower := strings.ToLower(err.Error())
	if !strings.Contains(lower, "lock") && !strings.Contains(lower, "busy") {
		t.Fatalf("second Open failed for an unexpected reason: %v", err)
	}
	if err := command.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = command.Wait()

	reopened, err := durable.Open(path)
	if err != nil {
		t.Fatalf("reopen after owner exit: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDatabaseLockProcess(t *testing.T) {
	path := os.Getenv("DURA_LOCK_DATABASE")
	if path == "" {
		t.Skip("subprocess helper")
	}
	runtime, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	os.Stdout.WriteString("locked\n")
	time.Sleep(30 * time.Second)
	t.Fatal("database lock process returned unexpectedly")
}

func TestDatabaseOwnershipAcrossAliases(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "db.sqlite")
	owner, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { owner.Close() })
	def := durable.DocumentDefinition{Key: "answer", Version: 1}
	if err := owner.Transaction(t.Context(), func(tx *durable.Tx) error {
		return tx.PutDocument(def, 42)
	}); err != nil {
		t.Fatal(err)
	}

	symbolic := filepath.Join(dir, "symbolic")
	if err := os.Symlink(path, symbolic); err != nil {
		t.Fatal(err)
	}
	if second, err := durable.Open(symbolic); err == nil {
		second.Close()
		t.Fatal("second runtime acquired the symbolic alias")
	}
	read := func(get func(durable.DocumentDefinition) (durable.Document, error)) error {
		doc, err := get(def)
		if err == nil && string(doc.Value) != "42" {
			t.Fatalf("unexpected stored value %s", doc.Value)
		}
		return err
	}
	if err := durable.ReadSnapshot(t.Context(), symbolic, read); err != nil {
		t.Fatal(err)
	}

	alias := filepath.Join(dir, "hardlink")
	if err := os.Link(path, alias); err != nil {
		t.Fatal(err)
	}
	if second, err := durable.Open(alias); err == nil {
		second.Close()
		t.Fatal("second runtime acquired a hard-linked database")
	}
	if err := durable.ReadSnapshot(t.Context(), alias, read); err == nil || !strings.Contains(err.Error(), "hard links") {
		t.Fatalf("snapshot through hard link returned %v", err)
	}
}
