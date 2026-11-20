package codemode_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/gopi/codemode"
	"github.com/tsukisic/gopi/durable"
)

func TestStoreCommitsOnlySuccessfulScriptsAndReopens(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session.sqlite")
	runtime, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	store, err := codemode.NewDurableStore(runtime, "branch-a")
	if err != nil {
		runtime.Close()
		t.Fatal(err)
	}
	tool, err := codemode.NewWithStore(nil, store)
	if err != nil {
		runtime.Close()
		t.Fatal(err)
	}
	code := `
store("state", { value: 1 });
load("state").value = 9;
store("__proto__", null);
return load("state").value;
`
	if output, err := runScript(t, tool, code, 5000); err != nil || !strings.HasSuffix(output, "1\n") {
		t.Fatalf("initial store: %q, %v", output, err)
	}
	if _, err := runScript(t, tool, `store("state", {value: 2}); throw Error("rollback");`, 5000); err == nil {
		t.Fatal("failing script succeeded")
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}

	runtime, err = durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	store, err = codemode.NewDurableStore(runtime, "branch-a")
	if err != nil {
		t.Fatal(err)
	}
	tool, err = codemode.NewWithStore(nil, store)
	if err != nil {
		t.Fatal(err)
	}
	code = `text([load("state").value, load("__proto__")]); store("state", undefined);`
	if output, err := runScript(t, tool, code, 5000); err != nil || !strings.Contains(output, "[1,null]") {
		t.Fatalf("reopened store: %q, %v", output, err)
	}
	snapshot, err := store.Load(context.Background())
	if err != nil || len(snapshot) != 1 || string(snapshot["__proto__"]) != "null" {
		t.Fatalf("after deletion: %q, %v", snapshot, err)
	}
	other, err := codemode.NewDurableStore(runtime, "branch-b")
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err = other.Load(context.Background())
	if err != nil || len(snapshot) != 0 {
		t.Fatalf("branch isolation: %q, %v", snapshot, err)
	}
}
