package workspace

import (
	"bufio"
	"bytes"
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

// DetectEngine reads existing transcript content. A missing path returns the
// underlying filesystem error so the caller can choose a creation engine.
func DetectEngine(path string) (string, error) {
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
	defer file.Close()
	const sqliteHeader = "SQLite format 3\x00"
	var header [len(sqliteHeader)]byte
	n, err := io.ReadFull(file, header[:])
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return "", err
	}
	if string(header[:n]) == sqliteHeader {
		return "durable", nil
	}
	prefix := bytes.TrimSpace(bytes.TrimPrefix(header[:n], []byte("\xef\xbb\xbf")))
	if len(prefix) > 0 && prefix[0] != '{' {
		return "", fmt.Errorf("%s has an unrecognized session format", path)
	}
	return "jsonl", nil
}

// Clone copies the selected transcript into a new session file.
func (w *Workspace) Clone(ctx context.Context, newPath string) error {
	return w.perform(ctx, func(ctx context.Context, current *durablesession.Session) error {
		return w.writeTranscript(ctx, newPath, current.Entries())
	})
}

// Import copies a transcript into a new file using the selected engine.
func (w *Workspace) Import(ctx context.Context, source, dest string) error {
	return w.perform(ctx, func(ctx context.Context, _ *durablesession.Session) error {
		w.control.Lock()
		cfg, engine := w.cfg, w.engine
		w.control.Unlock()
		return ImportTranscript(ctx, source, dest, engine, cfg)
	})
}

// ImportTranscript copies committed history and source identity into a new file.
func ImportTranscript(ctx context.Context, source, dest, engine string, cfg sdk.Config) error {
	metadata, entries, err := readTranscript(ctx, source)
	if err != nil {
		return err
	}
	if metadata.CWD == "" {
		metadata.CWD = cfg.CWD
	}
	return writeTranscriptWithMetadata(ctx, dest, engine, metadata, entries)
}

// CloneTranscript copies committed history into a new session in the
// destination workspace.
func CloneTranscript(ctx context.Context, source, dest, engine string, cfg sdk.Config) error {
	_, entries, err := readTranscript(ctx, source)
	if err != nil {
		return err
	}
	return writeTranscript(ctx, dest, engine, cfg, entries)
}

// ReadTranscript loads committed entries from a SQLite durable session or an exported JSONL transcript.
func ReadTranscript(ctx context.Context, path string) (transcript.TranscriptMetadata, []transcript.Entry, error) {
	return readTranscript(ctx, path)
}

func readTranscript(ctx context.Context, path string) (transcript.TranscriptMetadata, []transcript.Entry, error) {
	metadata, engine, err := ReadTranscriptMetadata(ctx, path)
	if err != nil {
		return metadata, nil, err
	}
	var entries []transcript.Entry
	if engine == "durable" {
		entries, err = durablesession.ReadTranscript(ctx, path)
	} else {
		entries, err = readJSONLEntries(ctx, path)
	}
	if metadata.Timestamp.IsZero() && len(entries) > 0 {
		metadata.Timestamp = entries[0].Time
	}
	return metadata, entries, err
}

func readJSONLEntries(ctx context.Context, path string) ([]transcript.Entry, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	entries, err := transcript.ReadEntries(ctx, file)
	if err != nil {
		return nil, err
	}
	if err := transcript.ValidateEntries(ctx, entries); err != nil {
		return nil, err
	}
	return entries, nil
}

// ReadSavedModel reads an existing transcript without starting its backend.
func ReadSavedModel(ctx context.Context, path string, recoverPending bool) (string, error) {
	engine, err := DetectEngine(path)
	if err != nil {
		return "", err
	}
	if engine == "durable" {
		return durablesession.ReadSavedModel(ctx, path, recoverPending)
	}
	entries, err := readJSONLEntries(ctx, path)
	if err != nil || len(entries) == 0 {
		return "", err
	}
	return transcript.BranchModel(entries, entries[len(entries)-1].ID), nil
}

// ReadTranscriptMetadata reads identity without loading the conversation.
func ReadTranscriptMetadata(ctx context.Context, path string) (transcript.TranscriptMetadata, string, error) {
	engine, err := DetectEngine(path)
	if err != nil {
		return transcript.TranscriptMetadata{}, "", err
	}
	var metadata transcript.TranscriptMetadata
	if engine == "durable" {
		metadata, err = durablesession.ReadTranscriptMetadata(ctx, path)
	} else {
		metadata, err = readJSONLMetadata(path)
	}
	if metadata.ID == "" {
		metadata.ID = transcriptID(path)
	}
	return metadata, engine, err
}

func transcriptID(path string) string {
	return strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
}

func readJSONLMetadata(path string) (transcript.TranscriptMetadata, error) {
	file, err := os.Open(path)
	if err != nil {
		return transcript.TranscriptMetadata{}, err
	}
	defer file.Close()
	// Skip large message records without loading them during discovery.
	reader := bufio.NewReaderSize(file, 64<<10)
	for {
		line, err := reader.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			return transcript.TranscriptMetadata{}, nil
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return transcript.TranscriptMetadata{}, err
		}
		line = bytes.TrimSpace(bytes.TrimPrefix(line, []byte("\xef\xbb\xbf")))
		if len(line) != 0 || errors.Is(err, io.EOF) {
			metadata, _ := transcript.DecodeTranscriptHeader(line)
			return metadata, nil
		}
	}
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
	path, err := canonicalPath(path)
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp(filepath.Dir(path), ".dura-session-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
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
