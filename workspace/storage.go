package workspace

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

func rejectJSONLSessionPath(path string) error {
	if strings.EqualFold(filepath.Ext(strings.TrimSpace(path)), ".jsonl") {
		return fmt.Errorf("JSONL session files are no longer supported as input (%q); only durable SQLite sessions are accepted", path)
	}
	return nil
}

// DetectEngine reads existing transcript content and verifies it is a durable
// SQLite session. A missing non-JSONL path returns os.ErrNotExist so the caller
// can create a new durable SQLite session. JSONL paths and files are rejected.
func DetectEngine(path string) (string, error) {
	if err := rejectJSONLSessionPath(path); err != nil {
		return "", err
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%s is not a session file", path)
	}
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = file.Close() }()
	const sqliteHeader = "SQLite format 3\x00"
	var header [len(sqliteHeader)]byte
	n, err := io.ReadFull(file, header[:])
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return "", err
	}
	if string(header[:n]) == sqliteHeader {
		return "durable", nil
	}
	return "", fmt.Errorf("%s is not a durable SQLite session (JSONL session input is unsupported)", path)
}

// Clone copies the selected transcript into a new session file.
func (w *Workspace) Clone(ctx context.Context, newPath string) error {
	if err := rejectJSONLSessionPath(newPath); err != nil {
		return err
	}
	return w.perform(ctx, func(ctx context.Context, current *durablesession.Session) error {
		return w.writeTranscript(ctx, newPath, current.Entries())
	})
}

// CloneTranscript copies committed history from a durable SQLite session into
// a new session in the destination workspace.
func CloneTranscript(ctx context.Context, source, dest, engine string, cfg sdk.Config) error {
	if err := rejectJSONLSessionPath(source); err != nil {
		return err
	}
	if err := rejectJSONLSessionPath(dest); err != nil {
		return err
	}
	_, entries, err := readTranscript(ctx, source)
	if err != nil {
		return err
	}
	return writeTranscript(ctx, dest, engine, cfg, entries)
}

// ReadTranscript loads committed entries from a SQLite durable session.
func ReadTranscript(ctx context.Context, path string) (transcript.TranscriptMetadata, []transcript.Entry, error) {
	return readTranscript(ctx, path)
}

func readTranscript(ctx context.Context, path string) (transcript.TranscriptMetadata, []transcript.Entry, error) {
	metadata, _, err := ReadTranscriptMetadata(ctx, path)
	if err != nil {
		return metadata, nil, err
	}
	entries, err := durablesession.ReadTranscript(ctx, path)
	if metadata.Timestamp.IsZero() && len(entries) > 0 {
		metadata.Timestamp = entries[0].Time
	}
	return metadata, entries, err
}

// ReadSavedModel reads an existing durable SQLite transcript without starting its backend.
func ReadSavedModel(ctx context.Context, path string, recoverPending bool) (string, error) {
	if _, err := DetectEngine(path); err != nil {
		return "", err
	}
	return durablesession.ReadSavedModel(ctx, path, recoverPending)
}

// ReadTranscriptMetadata reads identity without loading the conversation.
func ReadTranscriptMetadata(ctx context.Context, path string) (transcript.TranscriptMetadata, string, error) {
	engine, err := DetectEngine(path)
	if err != nil {
		return transcript.TranscriptMetadata{}, "", err
	}
	metadata, err := durablesession.ReadTranscriptMetadata(ctx, path)
	if metadata.ID == "" {
		metadata.ID = transcriptID(path)
	}
	return metadata, engine, err
}

func transcriptID(path string) string {
	return strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
}

func (w *Workspace) writeTranscript(ctx context.Context, path string, entries []transcript.Entry) error {
	w.control.Lock()
	cfg := w.cfg
	engine := w.engine
	w.control.Unlock()
	return writeTranscript(ctx, path, engine, cfg, entries)
}

func prepareTranscript(ctx context.Context, path, engine string, cfg sdk.Config, entries []transcript.Entry) (func() error, error) {
	if err := writeTranscript(ctx, path, engine, cfg, entries); err != nil {
		return nil, err
	}
	return func() error { return os.Remove(path) }, nil
}

func writeTranscript(ctx context.Context, path, engine string, cfg sdk.Config, entries []transcript.Entry) error {
	var metadata transcript.TranscriptMetadata
	if path != "" && cfg.CWD != "" {
		metadata = transcript.TranscriptMetadata{ID: transcriptID(path), CWD: cfg.CWD, Timestamp: time.Now().UTC()}
	}
	return writeTranscriptWithMetadata(ctx, path, engine, metadata, entries)
}

func writeTranscriptWithMetadata(ctx context.Context, path, engine string, metadata transcript.TranscriptMetadata, entries []transcript.Entry) error {
	if engine == "" {
		engine = "durable"
	}
	if engine != "durable" {
		return fmt.Errorf("unsupported workspace engine %q (only durable is supported)", engine)
	}
	if path == "" {
		return errors.New("a new session file path is required")
	}
	if err := rejectJSONLSessionPath(path); err != nil {
		return err
	}
	path, err := canonicalPath(path)
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp(filepath.Dir(path), ".dura-session-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	staged := filepath.Join(dir, "transcript")
	runtime, err := durable.Open(staged)
	if err != nil {
		return err
	}
	err = errors.Join(durablesession.SeedTranscriptWithMetadata(ctx, runtime, entries, metadata), runtime.Close())
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Link publishes a completed file atomically and fails if the path exists.
	return os.Link(staged, path)
}
