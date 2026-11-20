package session

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
)

type untouchedProvider struct{}

func (untouchedProvider) Stream(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
	return agent.Reply{}, errors.New("unexpected provider request")
}

func TestJSONLRejectsSQLiteWithoutChangingFile(t *testing.T) {
	for _, name := range []string{"real-database", "header-without-newline"} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "session.sqlite")
			if name == "real-database" {
				rt, err := durable.Open(path)
				if err != nil {
					t.Fatal(err)
				}
				if err := rt.Close(); err != nil {
					t.Fatal(err)
				}
			} else if err := os.WriteFile(path, []byte("SQLite format 3\x00binary data"), 0600); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}

			_, err = Open(t.Context(), path, Config{Provider: untouchedProvider{}, Model: "test"})
			if !errors.Is(err, ErrSQLiteTranscript) {
				t.Fatalf("JSONL Open returned %v", err)
			}

			// A store that already passed its load must also reject a SQLite
			// file at the same path before considering the tail for repair.
			err = (jsonlStore{path: path}).Append(t.Context(), "", Entry{ID: "new", Type: EntryBranch})
			if !errors.Is(err, ErrSQLiteTranscript) {
				t.Fatalf("JSONL Append returned %v", err)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, after) {
				t.Fatalf("SQLite file changed after JSONL access: size before=%d after=%d", len(before), len(after))
			}
		})
	}
}
