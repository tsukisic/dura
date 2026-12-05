package memory

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
)

const writerLockFilename = "memory-writer.lock"

// ErrWriterLocked reports that another process (such as a live durad daemon or
// another offline CLI writer) currently owns <dataDir>/memory-writer.lock.
var ErrWriterLocked = errors.New("memory-writer.lock is held by another process")

// WriterLock holds an exclusive advisory flock on <dataDir>/memory-writer.lock.
// durad acquires it before memory.Open and holds it until after background loops
// drain and Engine.Close completes; offline CLI/hook/MCP fallbacks must acquire
// it before opening memory.db directly so no two processes concurrently write
// memory.db or ~/.agents/memory.
type WriterLock struct {
	mu   sync.Mutex
	path string
	file *os.File
}

// WriterLockPath returns <dataDir>/memory-writer.lock.
func WriterLockPath(dataDir string) string {
	return filepath.Join(dataDir, writerLockFilename)
}

// AcquireWriterLock acquires an exclusive non-blocking lock on
// <dataDir>/memory-writer.lock. It returns ErrWriterLocked immediately if
// another process holds the lock.
func AcquireWriterLock(dataDir string) (*WriterLock, error) {
	return acquireWriterLock(dataDir, false)
}

// AcquireWriterLockBlocking blocks until the exclusive lock on
// <dataDir>/memory-writer.lock can be acquired.
func AcquireWriterLockBlocking(dataDir string) (*WriterLock, error) {
	return acquireWriterLock(dataDir, true)
}

func acquireWriterLock(dataDir string, blocking bool) (*WriterLock, error) {
	dataDir = strings.TrimSpace(dataDir)
	if dataDir == "" {
		var err error
		dataDir, err = dataRoot()
		if err != nil {
			return nil, err
		}
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create data dir for writer lock: %w", err)
	}
	path := WriterLockPath(dataDir)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open writer lock %s: %w", path, err)
	}
	how := syscall.LOCK_EX
	if !blocking {
		how |= syscall.LOCK_NB
	}
	for {
		err = syscall.Flock(int(f.Fd()), how)
		if err == nil {
			return &WriterLock{path: path, file: f}, nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("%s: %w", path, ErrWriterLocked)
		}
		return nil, fmt.Errorf("flock %s: %w", path, err)
	}
}

// Path returns the underlying lock file path.
func (l *WriterLock) Path() string {
	if l == nil {
		return ""
	}
	return l.path
}

// Release unlocks and closes the lock file descriptor. It is safe to call
// multiple times.
func (l *WriterLock) Release() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	f := l.file
	l.file = nil
	l.mu.Unlock()
	if f == nil {
		return nil
	}
	unlockErr := syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	closeErr := f.Close()
	return errors.Join(unlockErr, closeErr)
}

// Close is an alias for Release.
func (l *WriterLock) Close() error {
	return l.Release()
}
