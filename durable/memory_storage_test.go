package durable

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
)

func TestMemoryStorageKeepsOnePrivateConnection(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	r, err := OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	for pragma, want := range map[string]string{"journal_mode": "memory", "temp_store": "2", "foreign_keys": "1"} {
		var got string
		if err := r.db.QueryRowContext(ctx, "PRAGMA "+pragma).Scan(&got); err != nil || got != want {
			t.Fatalf("PRAGMA %s = %q, want %q, err %v", pragma, got, want, err)
		}
	}
	var seq int
	var name, file string
	if err := r.db.QueryRowContext(ctx, "PRAGMA database_list").Scan(&seq, &name, &file); err != nil || name != "main" || file != "" {
		t.Fatalf("database file = %q (%q), err %v", file, name, err)
	}

	conn, err := r.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	err = conn.Raw(func(any) error { return driver.ErrBadConn })
	if !errors.Is(err, driver.ErrBadConn) {
		t.Fatal(err)
	}
	if _, err := r.TaskGraph(ctx); err == nil || !strings.Contains(err.Error(), "in-memory database connection lost") {
		t.Fatalf("read after losing the private connection: %v", err)
	}
}
