// Package procmanager owns explicitly detached shell commands and their output.
package procmanager

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	Running       = "running"
	Exited        = "exited"
	Lost          = "lost_on_daemon_restart"
	outputLimit   = 256 * 1024
	retainedLimit = 64
	retainedAge   = time.Hour
)

type Info struct {
	ID       string `json:"proc_id"`
	Root     string `json:"root_session_id"`
	Owner    string `json:"owner_conv_id"`
	WorkDir  string `json:"work_dir"`
	Sandbox  string `json:"sandbox_mode"`
	Network  bool   `json:"network_access"`
	Command  string `json:"command"`
	Status   string `json:"status"`
	ExitCode *int   `json:"exit_code,omitempty"`
}

type Result struct {
	Info
	Output    string `json:"output"`
	Truncated bool   `json:"truncated"`
}

type Store interface {
	RegisterProcess(context.Context, Info) error
	ForgetProcess(context.Context, string) error
	LostProcesses(context.Context, string) ([]Info, error)
}

// Prepare provides the command plus any sandbox resources needed until exit.
type Prepare func(context.Context) (*exec.Cmd, func() error, error)

type process struct {
	info               Info
	done               chan struct{}
	change             chan struct{}
	stop               chan struct{}
	cmd                *exec.Cmd
	drain              func()
	cleanup            func() error
	output             []byte
	written, cursor    int64
	notified, consumed bool
	ended              time.Time
}

type Manager struct {
	writeMu       sync.Mutex
	writeSeq      uint64
	writeScopes   map[uint64]writeScope
	leaseProbes   map[any]LeaseProbe
	mu            sync.Mutex
	prefix        string
	seq           uint64
	processes     map[string]*process
	watchers      map[uint64]watcher
	blockedStarts map[string]int
	watchSeq      uint64
	store         Store
	grace, drain  time.Duration
}

type watcher struct {
	root   string
	update func()
}

func New(store Store) *Manager {
	var entropy [12]byte
	rand.Read(entropy[:])
	return &Manager{
		prefix: hex.EncodeToString(entropy[:]), store: store,
		writeScopes: make(map[uint64]writeScope), leaseProbes: make(map[any]LeaseProbe),
		processes: make(map[string]*process), watchers: make(map[uint64]watcher),
		blockedStarts: make(map[string]int),
		grace:         2 * time.Second, drain: 200 * time.Millisecond,
	}
}

func (m *Manager) Start(ctx context.Context, info Info, prepare Prepare, release func() error, timeout time.Duration) (_ Result, retErr error) {
	if release != nil {
		defer func() {
			if retErr != nil {
				retErr = errors.Join(retErr, release())
			}
		}()
	}
	p, err := m.launch(ctx, info, prepare)
	if err != nil {
		return Result{}, err
	}
	go m.reap(context.WithoutCancel(ctx), p, timeout, release)
	m.changed(info.Root)
	// Once launched, return its identity even if the calling turn is canceled.
	timer := time.NewTimer(300 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-p.done:
	case <-timer.C:
	case <-ctx.Done():
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.read(p), nil
}

func (m *Manager) launch(ctx context.Context, info Info, prepare Prepare) (_ *process, retErr error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.blockedStarts[info.Root] != 0 {
		return nil, errors.New("background starts are blocked while session policy changes")
	}
	m.prune()
	var total, scoped int
	for _, p := range m.processes {
		if p.info.Status == Running {
			total++
			if p.info.Root == info.Root {
				scoped++
			}
		}
	}
	if total >= 32 || scoped >= 8 {
		return nil, errors.New("background process limit reached")
	}
	cmd, cleanup, err := prepare(ctx)
	if err != nil {
		return nil, err
	}
	if cleanup != nil {
		defer func() {
			if retErr != nil {
				retErr = errors.Join(retErr, cleanup())
			}
		}()
	}
	m.seq++
	info.ID = fmt.Sprintf("proc_%s_%d", m.prefix, m.seq)
	info.Status = Running
	p := &process{info: info, cmd: cmd, done: make(chan struct{}), change: make(chan struct{}), stop: make(chan struct{})}
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := w.Close(); err != nil {
			slog.Warn("close background output writer", "proc_id", info.ID, "error", err)
		}
		if retErr != nil {
			retErr = errors.Join(retErr, r.Close())
		}
	}()
	if m.store != nil {
		if err := m.store.RegisterProcess(ctx, info); err != nil {
			return nil, err
		}
	}
	cmd.Stdout, cmd.Stderr = w, w
	if err := startGroup(ctx, cmd); err != nil {
		// No process was started. Roll back the registration even if the turn ended.
		return nil, errors.Join(err, m.forget(context.WithoutCancel(ctx), info.ID))
	}
	pipes := make(chan struct{})
	go func() {
		defer close(pipes)
		_, err := io.Copy(processWriter{m, p}, r)
		if err != nil && !errors.Is(err, os.ErrClosed) {
			slog.Warn("read background output", "proc_id", info.ID, "error", err)
		}
	}()
	p.drain = func() {
		timer := time.NewTimer(m.drain)
		defer timer.Stop()
		select {
		case <-pipes:
		case <-timer.C:
		}
		if err := r.Close(); err != nil {
			slog.Warn("close background output reader", "proc_id", info.ID, "error", err)
		}
		<-pipes
	}
	p.cleanup = cleanup
	m.processes[info.ID] = p
	return p, nil
}

func (m *Manager) forget(ctx context.Context, id string) error {
	if m.store != nil {
		return m.store.ForgetProcess(ctx, id)
	}
	return nil
}

func (m *Manager) reap(ctx context.Context, p *process, timeout time.Duration, release func() error) {
	waited := make(chan error, 1)
	drained := make(chan struct{})
	go func() {
		err := p.cmd.Wait()
		waited <- err
		p.drain()
		close(drained)
	}()
	var deadline <-chan time.Time
	if timeout > 0 {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		deadline = timer.C
	}
	var waitErr error
	select {
	case waitErr = <-waited:
		// Even a successful shell can have remaining descendants in its group.
		stopGroup(p.cmd.Process.Pid, m.grace)
	case <-p.stop:
		stopGroup(p.cmd.Process.Pid, m.grace)
		waitErr = <-waited
	case <-deadline:
		stopGroup(p.cmd.Process.Pid, m.grace)
		waitErr = <-waited
	}
	<-drained
	var exitErr *exec.ExitError
	if waitErr != nil && !errors.As(waitErr, &exitErr) {
		slog.Warn("wait for background process", "proc_id", p.info.ID, "error", waitErr)
	}
	var cleanupErr error
	if p.cleanup != nil {
		cleanupErr = p.cleanup()
	}
	if release != nil {
		cleanupErr = errors.Join(cleanupErr, release())
	}
	if err := errors.Join(cleanupErr, m.forget(ctx, p.info.ID)); err != nil {
		slog.Warn("settle background process", "proc_id", p.info.ID, "error", err)
	}
	code := exitCode(p.cmd.ProcessState)
	m.mu.Lock()
	p.info.ExitCode = &code
	p.info.Status = Exited
	p.ended = time.Now()
	close(p.done)
	close(p.change)
	m.prune()
	root := p.info.Root
	m.mu.Unlock()
	m.changed(root)
}

type processWriter struct {
	manager *Manager
	p       *process
}

func (w processWriter) Write(data []byte) (int, error) {
	w.manager.mu.Lock()
	defer w.manager.mu.Unlock()
	p := w.p
	if p.output == nil {
		p.output = make([]byte, outputLimit)
	}
	n := len(data)
	start := p.written
	p.written += int64(n)
	if n > outputLimit {
		data = data[n-outputLimit:]
		start = p.written - outputLimit
	}
	pos := int(start % outputLimit)
	copied := copy(p.output[pos:], data)
	copy(p.output, data[copied:])
	close(p.change)
	p.change = make(chan struct{})
	return n, nil
}

func (m *Manager) read(p *process) Result {
	start := max(p.cursor, p.written-outputLimit)
	var output string
	if n := int(p.written - start); n > 0 {
		pos := int(start % outputLimit)
		first := min(n, outputLimit-pos)
		output = string(p.output[pos:pos+first]) + string(p.output[:n-first])
	}
	p.cursor = p.written
	if p.info.Status == Exited {
		p.consumed = true
	}
	return Result{Info: p.info, Output: strings.ToValidUTF8(output, "\uFFFD"), Truncated: p.written > outputLimit}
}

func (m *Manager) Poll(ctx context.Context, root, id string, wait time.Duration) (Result, error) {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	m.mu.Lock()
	m.prune()
	p := m.processes[id]
	if p == nil || p.info.Root != root {
		m.mu.Unlock()
		lost, err := m.Lost(ctx, root)
		if err != nil {
			return Result{}, err
		}
		for _, item := range lost {
			if item.ID == id {
				return Result{Info: item}, nil
			}
		}
		return Result{}, errors.New("background process not found")
	}
	if p.written == p.cursor && p.info.Status == Running && wait > 0 {
		change := p.change
		m.mu.Unlock()
		select {
		case <-change:
		case <-timer.C:
		case <-ctx.Done():
			return Result{}, ctx.Err()
		}
		m.mu.Lock()
	}
	notify := p.info.Status == Exited && !p.consumed
	result := m.read(p)
	m.mu.Unlock()
	if notify {
		m.changed(root)
	}
	return result, nil
}

func (m *Manager) Kill(ctx context.Context, root, id string) (Result, error) {
	err := m.stopMatching(ctx, func(i Info) bool { return i.Root == root && i.ID == id })
	if err != nil {
		return Result{}, err
	}
	return m.Poll(ctx, root, id, 0)
}

// BlockStarts prevents new processes until a root policy transition completes.
func (m *Manager) BlockStarts(root string) func() {
	m.mu.Lock()
	m.blockedStarts[root]++
	m.mu.Unlock()
	return func() {
		m.mu.Lock()
		m.blockedStarts[root]--
		if m.blockedStarts[root] == 0 {
			delete(m.blockedStarts, root)
		}
		m.mu.Unlock()
	}
}

func (m *Manager) Stop(ctx context.Context, root string, matches func(Info) bool) error {
	return m.stopMatching(ctx, func(i Info) bool {
		return (root == "" || i.Root == root) && (matches == nil || matches(i))
	})
}

func (m *Manager) stopMatching(ctx context.Context, matches func(Info) bool) error {
	m.mu.Lock()
	var pending []<-chan struct{}
	for _, p := range m.processes {
		if p.info.Status == Running && matches(p.info) {
			select {
			case <-p.stop:
			default:
				close(p.stop)
			}
			pending = append(pending, p.done)
		}
	}
	m.mu.Unlock()
	for _, done := range pending {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (m *Manager) Lost(ctx context.Context, root string) ([]Info, error) {
	if m.store == nil {
		return nil, nil
	}
	return m.store.LostProcesses(ctx, root)
}

func (m *Manager) HasRunning(root string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, p := range m.processes {
		if p.info.Root == root && p.info.Status == Running {
			return true
		}
	}
	return false
}

func (m *Manager) Snapshot(root string, visibleOnly bool) []Info {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.prune()
	result := []Info{}
	for _, p := range m.processes {
		if (root == "" || p.info.Root == root) && (!visibleOnly || !p.consumed) {
			result = append(result, p.info)
		}
	}
	slices.SortFunc(result, func(a, b Info) int { return strings.Compare(a.ID, b.ID) })
	return result
}

// TakeNotifications is only called at an existing generation boundary.
func (m *Manager) TakeNotifications(root, owner string) []Info {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.prune()
	var result []Info
	for _, p := range m.processes {
		if p.info.Root == root && p.info.Owner == owner && p.info.Status == Exited && !p.notified && !p.consumed {
			p.notified = true
			result = append(result, p.info)
		}
	}
	slices.SortFunc(result, func(a, b Info) int { return strings.Compare(a.ID, b.ID) })
	return result
}

func (m *Manager) prune() {
	var exited []*process
	for id, p := range m.processes {
		if p.info.Status != Exited {
			continue
		}
		if time.Since(p.ended) > retainedAge {
			delete(m.processes, id)
		} else {
			exited = append(exited, p)
		}
	}
	slices.SortFunc(exited, func(a, b *process) int { return a.ended.Compare(b.ended) })
	for _, p := range exited[:max(0, len(exited)-retainedLimit)] {
		delete(m.processes, p.info.ID)
	}
}

func (m *Manager) Watch(root string, update func()) func() {
	m.mu.Lock()
	m.watchSeq++
	id := m.watchSeq
	m.watchers[id] = watcher{root, update}
	m.mu.Unlock()
	return func() {
		m.mu.Lock()
		delete(m.watchers, id)
		m.mu.Unlock()
	}
}

func (m *Manager) changed(root string) {
	m.mu.Lock()
	watchers := maps.Clone(m.watchers)
	m.mu.Unlock()
	for _, sub := range watchers {
		if sub.root == root {
			sub.update()
		}
	}
}
