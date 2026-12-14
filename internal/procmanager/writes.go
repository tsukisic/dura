package procmanager

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
)

type writeScope struct {
	root string
	path string
}

type LeaseProbe func(context.Context, string) error

// WatchWriteLeases makes existing session-local leases visible to background
// start admission. The probe runs under the same lock as live lease admission.
func (m *Manager) WatchWriteLeases(sessionKey any, probe LeaseProbe) func() {
	m.writeMu.Lock()
	m.leaseProbes[sessionKey] = probe
	m.writeMu.Unlock()
	return func() {
		m.writeMu.Lock()
		delete(m.leaseProbes, sessionKey)
		m.writeMu.Unlock()
	}
}

// AdmitWrite serializes an ordinary lease transaction with background starts.
// The supplied check rejects overlapping process reservations.
func (m *Manager) AdmitWrite(fn func(check func(root, path string) error) error) error {
	if m == nil {
		return fn(func(string, string) error { return nil })
	}
	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	return fn(m.checkBackgroundWrite)
}

func (m *Manager) checkBackgroundWrite(root, path string) error {
	for _, reserved := range m.writeScopes {
		if root != reserved.root && (containsPath(path, reserved.path) || containsPath(reserved.path, path)) {
			return fmt.Errorf("background write lease conflict on %q with %q", path, reserved.path)
		}
	}
	return nil
}

func containsPath(base, target string) bool {
	rel, err := filepath.Rel(base, target)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func (m *Manager) ReserveWrite(ctx context.Context, root string, sessionKey any, path string, acquire func() (func() error, error)) (func() error, error) {
	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	if err := m.checkBackgroundWrite(root, path); err != nil {
		return nil, err
	}
	for key, probe := range m.leaseProbes {
		if key != sessionKey {
			if err := probe(ctx, path); err != nil {
				return nil, err
			}
		}
	}
	release, err := acquire()
	if err != nil {
		return nil, err
	}
	m.writeSeq++
	id := m.writeSeq
	m.writeScopes[id] = writeScope{root: root, path: path}
	return func() error {
		m.writeMu.Lock()
		defer m.writeMu.Unlock()
		delete(m.writeScopes, id)
		return release()
	}, nil
}
