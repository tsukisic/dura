package session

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
	"syscall"
	"time"
)

type jsonlStore struct {
	path string
}

const sqliteMagic = "SQLite format 3\x00"

// ErrSQLiteTranscript reports that a SQLite database was opened as JSONL.
var ErrSQLiteTranscript = errors.New("SQLite session requires the durable engine")

// Open opens or creates a JSONL transcript. Its parent directory must exist.
func Open(ctx context.Context, path string, config Config) (*Session, error) {
	if path == "" {
		return nil, errors.New("session path is empty")
	}
	absolutePath, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	s, err := OpenStore(ctx, jsonlStore{path: absolutePath}, config)
	if err != nil {
		return nil, err
	}
	s.model = s.branchModel()
	return s, nil
}

func (store jsonlStore) open(ctx context.Context, flags, lock int) (*os.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(store.path, flags, 0600)
	if err != nil {
		return nil, err
	}
	for {
		if err := ctx.Err(); err != nil {
			file.Close()
			return nil, err
		}
		err := syscall.Flock(int(file.Fd()), lock|syscall.LOCK_NB)
		if err == nil {
			if err := checkJSONLHeader(file); err != nil {
				file.Close()
				return nil, err
			}
			return file, nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			file.Close()
			return nil, err
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

// Check under the same lock used to read entries or repair an interrupted append.
func checkJSONLHeader(file *os.File) error {
	var header [len(sqliteMagic)]byte
	_, err := file.ReadAt(header[:], 0)
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return err
	}
	if string(header[:]) == sqliteMagic {
		return ErrSQLiteTranscript
	}
	return nil
}

func (store jsonlStore) Load(ctx context.Context) ([]Entry, error) {
	return store.load(ctx, os.O_CREATE|os.O_RDWR)
}

// ReadEntries reads and validates the transcript in an existing JSONL file.
func ReadEntries(ctx context.Context, path string) ([]Entry, error) {
	store := jsonlStore{path: path}
	entries, err := store.load(ctx, os.O_RDONLY)
	if err != nil {
		return nil, err
	}
	h := history{byID: make(map[string]int)}
	for _, entry := range entries {
		if err := h.add(entry); err != nil {
			return nil, fmt.Errorf("load session entry %q: %w", entry.ID, err)
		}
	}
	return entries, nil
}

func (store jsonlStore) load(ctx context.Context, flags int) ([]Entry, error) {
	file, err := store.open(ctx, flags, syscall.LOCK_SH)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	reader := bufio.NewReader(file)
	var entries []Entry
	for lineNumber := 1; ; lineNumber++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		line, err := reader.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			// A line without its terminating newline was interrupted in flight.
			return entries, nil
		}
		if err != nil {
			return nil, err
		}
		if lineNumber == 1 {
			if _, native := DecodeTranscriptHeader(line); native {
				continue
			}
		}
		var entry Entry
		if err := json.Unmarshal(line, &entry); err != nil {
			return nil, fmt.Errorf("session JSONL line %d: %w", lineNumber, err)
		}
		entries = append(entries, entry)
	}
}

func (store jsonlStore) Append(ctx context.Context, previousID string, entry Entry) error {
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	file, err := store.open(ctx, os.O_CREATE|os.O_RDWR, syscall.LOCK_EX)
	if err != nil {
		return err
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil {
		return err
	}
	offset, lastID, err := journalTail(file, stat.Size())
	if err != nil {
		return err
	}
	if previousID != lastID {
		return ErrStoreConflict
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if offset != stat.Size() {
		if err := file.Truncate(offset); err != nil {
			return err
		}
	}
	if _, err := file.WriteAt(data, offset); err != nil {
		return rollbackAppend(file, offset, err)
	}
	if err := file.Sync(); err != nil {
		return rollbackAppend(file, offset, err)
	}
	return nil
}

func rollbackAppend(file *os.File, offset int64, writeErr error) error {
	if err := file.Truncate(offset); err != nil {
		return errors.Join(writeErr, fmt.Errorf("roll back session append: %w", err))
	}
	if err := file.Sync(); err != nil {
		return errors.Join(writeErr, fmt.Errorf("sync session rollback: %w", err))
	}
	return writeErr
}

func journalTail(file *os.File, size int64) (offset int64, id string, err error) {
	last, err := findNewline(file, size)
	if err != nil || last < 0 {
		return 0, "", err
	}
	previous, err := findNewline(file, last)
	if err != nil {
		return 0, "", err
	}
	line := make([]byte, last-previous)
	if _, err := file.ReadAt(line, previous+1); err != nil {
		return 0, "", err
	}
	if previous == -1 {
		if _, native := DecodeTranscriptHeader(line); native {
			return last + 1, "", nil
		}
	}
	var entry struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(line, &entry); err != nil {
		return 0, "", fmt.Errorf("decode last session entry: %w", err)
	}
	return last + 1, entry.ID, nil
}

func findNewline(file *os.File, before int64) (int64, error) {
	var block [8192]byte
	for before > 0 {
		start := max(0, before-int64(len(block)))
		part := block[:before-start]
		if _, err := file.ReadAt(part, start); err != nil {
			return 0, err
		}
		if i := bytes.LastIndexByte(part, '\n'); i >= 0 {
			return start + int64(i), nil
		}
		before = start
	}
	return -1, nil
}
