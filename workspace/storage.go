package workspace

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tsukisic/gopi/durable"

	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/pisession"
	"github.com/tsukisic/gopi/session"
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
	return "session", nil
}

// Clone copies the selected transcript into a new session file.
func (w *Workspace) Clone(ctx context.Context, newPath string) error {
	return w.perform(ctx, func(ctx context.Context, current backend) error {
		return w.writeTranscript(ctx, newPath, current.Entries())
	})
}

// Import copies a transcript into a new file using the selected engine.
func (w *Workspace) Import(ctx context.Context, source, dest string) error {
	return w.perform(ctx, func(ctx context.Context, _ backend) error {
		w.control.Lock()
		cfg, engine := w.cfg, w.engine
		w.control.Unlock()
		return ImportTranscript(ctx, source, dest, engine, cfg)
	})
}

// ImportTranscript copies committed history and source identity into a new file.
func ImportTranscript(ctx context.Context, source, dest, engine string, cfg session.Config) error {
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
func CloneTranscript(ctx context.Context, source, dest, engine string, cfg session.Config) error {
	_, entries, err := readTranscript(ctx, source)
	if err != nil {
		return err
	}
	return writeTranscript(ctx, dest, engine, cfg, entries)
}

func readTranscript(ctx context.Context, path string) (session.TranscriptMetadata, []session.Entry, error) {
	metadata, engine, err := ReadTranscriptMetadata(ctx, path)
	if err != nil {
		return metadata, nil, err
	}
	var entries []session.Entry
	if engine == "durable" {
		entries, err = durablesession.ReadTranscript(ctx, path)
	} else {
		entries, err = readImport(ctx, path)
	}
	if metadata.Timestamp.IsZero() && len(entries) > 0 {
		metadata.Timestamp = entries[0].Time
	}
	return metadata, entries, err
}

// ReadTranscriptMetadata reads identity without loading the conversation.
func ReadTranscriptMetadata(ctx context.Context, path string) (session.TranscriptMetadata, string, error) {
	engine, err := DetectEngine(path)
	if err != nil {
		return session.TranscriptMetadata{}, "", err
	}
	var metadata session.TranscriptMetadata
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

func readJSONLMetadata(path string) (session.TranscriptMetadata, error) {
	file, err := os.Open(path)
	if err != nil {
		return session.TranscriptMetadata{}, err
	}
	defer file.Close()
	// Skip large message records without loading them during discovery.
	reader := bufio.NewReaderSize(file, 64<<10)
	for {
		line, err := reader.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			return session.TranscriptMetadata{}, nil
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return session.TranscriptMetadata{}, err
		}
		line = bytes.TrimSpace(bytes.TrimPrefix(line, []byte("\xef\xbb\xbf")))
		if len(line) != 0 || errors.Is(err, io.EOF) {
			metadata, _ := session.DecodeTranscriptHeader(line)
			return metadata, nil
		}
	}
}

func readImport(ctx context.Context, path string) ([]session.Entry, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	reader := bufio.NewReader(file)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		line, err := reader.ReadBytes('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		line = bytes.TrimSpace(bytes.TrimPrefix(line, []byte("\xef\xbb\xbf")))
		if len(line) != 0 {
			var header struct{ Type string }
			if json.Unmarshal(line, &header) == nil && header.Type == "session" {
				if _, err := file.Seek(0, io.SeekStart); err != nil {
					return nil, err
				}
				archive, err := pisession.Decode(file)
				return archive.Entries, err
			}
			break
		}
		if errors.Is(err, io.EOF) {
			break
		}
	}
	return session.ReadEntries(ctx, path)
}

func (w *Workspace) writeTranscript(ctx context.Context, path string, entries []session.Entry) error {
	w.control.Lock()
	cfg := w.cfg
	engine := w.engine
	w.control.Unlock()
	return writeTranscript(ctx, path, engine, cfg, entries)
}

func prepareTranscript(ctx context.Context, path, engine string, cfg session.Config, entries []session.Entry) (func() error, error) {
	if err := writeTranscript(ctx, path, engine, cfg, entries); err != nil {
		return nil, err
	}
	return func() error { return os.Remove(path) }, nil
}

func writeTranscript(ctx context.Context, path, engine string, cfg session.Config, entries []session.Entry) error {
	var metadata session.TranscriptMetadata
	if path != "" && cfg.CWD != "" {
		metadata = session.TranscriptMetadata{ID: transcriptID(path), CWD: cfg.CWD, Timestamp: time.Now().UTC()}
	}
	return writeTranscriptWithMetadata(ctx, path, engine, metadata, entries)
}

func writeTranscriptWithMetadata(ctx context.Context, path, engine string, metadata session.TranscriptMetadata, entries []session.Entry) error {
	if path == "" {
		return errors.New("a new session file path is required")
	}
	path, err := canonicalPath(path)
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp(filepath.Dir(path), ".gopi-session-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	staged := filepath.Join(dir, "transcript")
	file, err := os.OpenFile(staged, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	switch engine {
	case "durable":
		if err := file.Close(); err != nil {
			return err
		}
		runtime, openErr := durable.Open(staged)
		if openErr != nil {
			return openErr
		}
		err = errors.Join(durablesession.SeedTranscriptWithMetadata(ctx, runtime, entries, metadata), runtime.Close())
	case "session":
		err = writeJSONL(ctx, file, metadata, entries)
	default:
		return errors.Join(fmt.Errorf("unknown workspace engine %q", engine), file.Close())
	}
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Link publishes a completed file atomically and fails if the path exists.
	return os.Link(staged, path)
}

func writeJSONL(ctx context.Context, file *os.File, metadata session.TranscriptMetadata, entries []session.Entry) (err error) {
	defer func() { err = errors.Join(err, file.Close()) }()
	encoder := json.NewEncoder(file)
	if metadata != (session.TranscriptMetadata{}) {
		if err := session.EncodeTranscriptHeader(encoder, metadata); err != nil {
			return err
		}
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := encoder.Encode(entry); err != nil {
			return err
		}
	}
	return file.Sync()
}
