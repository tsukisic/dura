package durablesession

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/trace"
)

const (
	// PartialOutputMaxBytes is the maximum verbatim partial output retained for
	// an in-flight ReplayUnsafe tool intent before head+tail elision applies.
	PartialOutputMaxBytes = 32 * 1024
	// PartialOutputHeadBytes is the maximum prefix retained when eliding output.
	PartialOutputHeadBytes = 8 * 1024
	// PartialOutputTailBytes is the maximum sliding suffix retained when eliding output.
	PartialOutputTailBytes = 24 * 1024

	partialFlushInterval   = 1500 * time.Millisecond
	partialFlushDeltaBytes = 4 * 1024
)

// headTailBuffer captures incremental tool output deltas up to maxBytes
// verbatim, then switches to a UTF-8 rune-safe head (<= headBytes) + sliding
// tail (<= tailBytes) while tracking the exact omitted lines and bytes between
// them. Dura tool Progress/update callbacks deliver incremental chunks (matching
// live_progress.go and codingtools/bash.go), so Append always appends deltas.
type headTailBuffer struct {
	maxBytes     int
	headBytes    int
	tailBytes    int
	inline       []byte
	head         []byte
	tail         []byte
	pending      []byte
	omittedBytes int
	omittedLines int
	totalBytes   int
	truncated    bool
}

func newHeadTailBuffer() headTailBuffer {
	return newHeadTailBufferWithLimits(PartialOutputMaxBytes, PartialOutputHeadBytes, PartialOutputTailBytes)
}

func newHeadTailBufferWithLimits(maxBytes, headBytes, tailBytes int) headTailBuffer {
	return headTailBuffer{
		maxBytes:  maxBytes,
		headBytes: headBytes,
		tailBytes: tailBytes,
	}
}

func (b *headTailBuffer) ensureLimits() {
	if b.maxBytes == 0 && b.headBytes == 0 && b.tailBytes == 0 {
		b.maxBytes = PartialOutputMaxBytes
		b.headBytes = PartialOutputHeadBytes
		b.tailBytes = PartialOutputTailBytes
	}
}

// Append adds one incremental output chunk, carrying any trailing incomplete
// UTF-8 sequence across chunk boundaries before normalizing invalid bytes, and
// returns a positive count when the observable snapshot may have changed.
func (b *headTailBuffer) Append(chunk string) int {
	if chunk == "" {
		return 0
	}
	b.ensureLimits()

	var decoded []byte
	if len(b.pending) > 0 {
		decoded = make([]byte, len(b.pending)+len(chunk))
		copy(decoded, b.pending)
		copy(decoded[len(b.pending):], chunk)
		b.pending = nil
	} else {
		decoded = []byte(chunk)
	}
	// Carry a trailing incomplete UTF-8 rune (at most 3 bytes) into the next chunk.
	start := len(decoded) - 1
	for start >= 0 && !utf8.RuneStart(decoded[start]) {
		start--
	}
	if start >= 0 && !utf8.FullRune(decoded[start:]) {
		b.pending = bytes.Clone(decoded[start:])
		decoded = decoded[:start]
	}
	if len(decoded) == 0 {
		return len(chunk)
	}

	normalized := strings.ToValidUTF8(string(decoded), "\uFFFD")
	b.totalBytes += len(normalized)

	if !b.truncated {
		if len(b.inline)+len(normalized) <= b.maxBytes {
			b.inline = append(b.inline, normalized...)
			return len(normalized)
		}
		b.transitionToHeadTail(normalized)
		return len(normalized)
	}

	b.appendTailString(normalized)
	return len(normalized)
}

func (b *headTailBuffer) transitionToHeadTail(chunk string) {
	b.truncated = true
	if len(b.inline) >= b.headBytes {
		headEnd := utf8PrefixLimitBytes(b.inline, b.headBytes)
		b.head = bytes.Clone(b.inline[:headEnd])
		remInline := b.inline[headEnd:]
		b.inline = nil
		b.appendTailBytes(remInline)
		b.appendTailString(chunk)
		return
	}

	need := b.headBytes - len(b.inline)
	take := utf8PrefixLimitString(chunk, need)
	b.head = make([]byte, 0, len(b.inline)+take)
	b.head = append(b.head, b.inline...)
	b.head = append(b.head, chunk[:take]...)
	b.inline = nil
	b.appendTailString(chunk[take:])
}

func (b *headTailBuffer) appendTailBytes(chunk []byte) {
	if len(chunk) == 0 {
		return
	}
	if b.tailBytes <= 0 {
		b.omittedBytes += len(b.tail) + len(chunk)
		b.omittedLines += bytes.Count(b.tail, []byte{'\n'}) + bytes.Count(chunk, []byte{'\n'})
		b.tail = b.tail[:0]
		return
	}
	if len(chunk) >= b.tailBytes {
		b.omittedBytes += len(b.tail)
		b.omittedLines += bytes.Count(b.tail, []byte{'\n'})
		cut := len(chunk) - b.tailBytes
		for cut < len(chunk) && !utf8.RuneStart(chunk[cut]) {
			cut++
		}
		b.omittedBytes += cut
		b.omittedLines += bytes.Count(chunk[:cut], []byte{'\n'})
		b.tail = append(b.tail[:0], chunk[cut:]...)
		return
	}
	b.tail = append(b.tail, chunk...)
	b.trimTail()
}

func (b *headTailBuffer) appendTailString(chunk string) {
	if chunk == "" {
		return
	}
	if b.tailBytes <= 0 {
		b.omittedBytes += len(b.tail) + len(chunk)
		b.omittedLines += bytes.Count(b.tail, []byte{'\n'}) + strings.Count(chunk, "\n")
		b.tail = b.tail[:0]
		return
	}
	if len(chunk) >= b.tailBytes {
		b.omittedBytes += len(b.tail)
		b.omittedLines += bytes.Count(b.tail, []byte{'\n'})
		cut := len(chunk) - b.tailBytes
		for cut < len(chunk) && !utf8.RuneStart(chunk[cut]) {
			cut++
		}
		b.omittedBytes += cut
		b.omittedLines += strings.Count(chunk[:cut], "\n")
		b.tail = append(b.tail[:0], chunk[cut:]...)
		return
	}
	b.tail = append(b.tail, chunk...)
	b.trimTail()
}

func (b *headTailBuffer) trimTail() {
	extra := len(b.tail) - b.tailBytes
	if extra <= 0 {
		return
	}
	cut := extra
	for cut < len(b.tail) && !utf8.RuneStart(b.tail[cut]) {
		cut++
	}
	b.omittedBytes += cut
	b.omittedLines += bytes.Count(b.tail[:cut], []byte{'\n'})
	copy(b.tail, b.tail[cut:])
	b.tail = b.tail[:len(b.tail)-cut]
}

// String returns the current formatted partial output snapshot.
func (b *headTailBuffer) String() string {
	if !b.truncated {
		if len(b.pending) > 0 {
			return string(b.inline) + "\uFFFD"
		}
		return string(b.inline)
	}
	marker := fmt.Sprintf("[... omitted %d lines, %d bytes ...]", b.omittedLines, b.omittedBytes)
	var sb strings.Builder
	extra := 2
	if len(b.pending) > 0 {
		extra += len("\uFFFD")
	}
	sb.Grow(len(b.head) + len(marker) + len(b.tail) + extra)
	sb.Write(b.head)
	if len(b.head) > 0 && b.head[len(b.head)-1] != '\n' {
		sb.WriteByte('\n')
	}
	sb.WriteString(marker)
	if len(b.tail) > 0 && b.tail[0] != '\n' {
		sb.WriteByte('\n')
	}
	sb.Write(b.tail)
	if len(b.pending) > 0 {
		sb.WriteString("\uFFFD")
	}
	return sb.String()
}

func utf8PrefixLimitBytes(data []byte, maxBytes int) int {
	if maxBytes <= 0 {
		return 0
	}
	if len(data) <= maxBytes {
		return len(data)
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(data[end]) {
		end--
	}
	return end
}

func utf8PrefixLimitString(s string, maxBytes int) int {
	if maxBytes <= 0 {
		return 0
	}
	if len(s) <= maxBytes {
		return len(s)
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return end
}

// unsafePartialFlusher persists bounded head+tail streaming output for a single
// in-flight ReplayUnsafe tool intent via single-flight throttled SQLite writes.
type unsafePartialFlusher struct {
	ctx        context.Context
	flushFn    func(ctx context.Context, snapshot string) error
	onError    func(ctx context.Context, err error)
	interval   time.Duration
	deltaBytes int

	mu          sync.Mutex
	buf         headTailBuffer
	dirty       bool
	dirtyBytes  int
	stopped     bool
	trigger     chan struct{}
	dirtySignal chan struct{}
	stopCh      chan struct{}
	done        chan struct{}
	stopOnce    sync.Once
}

func newUnsafePartialFlusher(
	ctx context.Context,
	interval time.Duration,
	deltaBytes int,
	flushFn func(ctx context.Context, snapshot string) error,
	onError func(ctx context.Context, err error),
) *unsafePartialFlusher {
	if interval <= 0 {
		interval = partialFlushInterval
	}
	if deltaBytes <= 0 {
		deltaBytes = partialFlushDeltaBytes
	}
	f := &unsafePartialFlusher{
		ctx:         ctx,
		flushFn:     flushFn,
		onError:     onError,
		interval:    interval,
		deltaBytes:  deltaBytes,
		buf:         newHeadTailBuffer(),
		trigger:     make(chan struct{}, 1),
		dirtySignal: make(chan struct{}, 1),
		stopCh:      make(chan struct{}),
		done:        make(chan struct{}),
	}
	go f.loop()
	return f
}

func (s *Session) newUnsafePartialFlusher(ctx context.Context, intent durable.ToolIntent, block agent.Block) *unsafePartialFlusher {
	return newUnsafePartialFlusher(
		ctx,
		partialFlushInterval,
		partialFlushDeltaBytes,
		func(flushCtx context.Context, snapshot string) error {
			return s.rt.Transaction(flushCtx, func(tx *durable.Tx) error {
				return tx.UpdateToolPartialOutput(intent.TaskID, intent.Key, snapshot)
			})
		},
		func(flushCtx context.Context, err error) {
			if isBenignPartialFlushError(err) {
				return
			}
			slog.Warn("durablesession: partial tool output flush failed",
				"tool", block.Name, "call_id", block.ID, "task_id", intent.TaskID, "error", err)
			trace.RecordEvent(flushCtx, s.currentTrace(), trace.Event{
				Kind:       "tool_partial_flush_error",
				Phase:      "tool_partial",
				ToolName:   block.Name,
				ToolCallID: block.ID,
				IntentID:   intent.ID,
				Status:     "error",
				ErrorKind:  err.Error(),
			})
		},
	)
}

func isBenignPartialFlushError(err error) bool {
	return errors.Is(err, durable.ErrNotFound) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, durable.ErrClosed)
}

// Append records one incremental output chunk and schedules a throttled flush.
func (f *unsafePartialFlusher) Append(chunk string) {
	if f == nil || chunk == "" {
		return
	}
	f.mu.Lock()
	if f.stopped {
		f.mu.Unlock()
		return
	}
	n := f.buf.Append(chunk)
	if n == 0 {
		f.mu.Unlock()
		return
	}
	wasDirty := f.dirty
	f.dirty = true
	f.dirtyBytes += n
	meetsDelta := f.dirtyBytes >= f.deltaBytes
	f.mu.Unlock()

	if meetsDelta {
		f.signal(f.trigger)
	} else if !wasDirty {
		f.signal(f.dirtySignal)
	}
}

// Stop stops the background flush goroutine and waits for any in-flight flush
// to complete so no partial_output write can race with intent settlement.
func (f *unsafePartialFlusher) Stop() {
	if f == nil {
		return
	}
	f.stopOnce.Do(func() {
		f.mu.Lock()
		f.stopped = true
		f.mu.Unlock()
		close(f.stopCh)
		<-f.done
	})
}

func (f *unsafePartialFlusher) signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (f *unsafePartialFlusher) dirtyState() (dirty, meetsDelta bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stopped {
		return false, false
	}
	return f.dirty, f.dirtyBytes >= f.deltaBytes
}

func (f *unsafePartialFlusher) flushOnce() {
	if f.ctx.Err() != nil {
		return
	}
	f.mu.Lock()
	if f.stopped || !f.dirty {
		f.mu.Unlock()
		return
	}
	snapshot := f.buf.String()
	f.dirty = false
	f.dirtyBytes = 0
	f.mu.Unlock()

	if err := f.flushFn(f.ctx, snapshot); err != nil && f.onError != nil {
		f.onError(f.ctx, err)
	}
}

func (f *unsafePartialFlusher) loop() {
	defer close(f.done)
	var (
		timer  *time.Timer
		timerC <-chan time.Time
	)
	armTimer := func() {
		if timer == nil {
			timer = time.NewTimer(f.interval)
			timerC = timer.C
		}
	}
	stopTimer := func() {
		if timer != nil {
			timer.Stop()
			timer = nil
			timerC = nil
		}
	}
	defer stopTimer()

	flushAndRearm := func() {
		stopTimer()
		f.flushOnce()
		dirty, meetsDelta := f.dirtyState()
		if dirty {
			if meetsDelta {
				f.signal(f.trigger)
			} else {
				armTimer()
			}
		}
	}

	for {
		select {
		case <-f.stopCh:
			return
		case <-f.ctx.Done():
			return
		default:
		}

		select {
		case <-f.stopCh:
			return
		case <-f.ctx.Done():
			return
		case <-f.trigger:
			flushAndRearm()
		case <-f.dirtySignal:
			dirty, meetsDelta := f.dirtyState()
			if !dirty {
				continue
			}
			if meetsDelta {
				flushAndRearm()
			} else {
				armTimer()
			}
		case <-timerC:
			timer = nil
			timerC = nil
			flushAndRearm()
		}
	}
}

// formatInterruptedToolResult formats the recovered tool_result text for an
// interrupted ReplayUnsafe tool intent, stitching any persisted partial output
// alongside explicit anti-blind-rerun instructions.
func formatInterruptedToolResult(name, partialOutput string, cleanupErr error) string {
	var b strings.Builder
	b.WriteString("[Tool execution interrupted]\n")
	if partialOutput != "" {
		fmt.Fprintf(&b, "Tool %q was interrupted by a process crash or restart and may have partially executed.\n\n", name)
		b.WriteString("Partial output captured before interruption:\n")
		b.WriteString(partialOutput)
		if !strings.HasSuffix(partialOutput, "\n") {
			b.WriteByte('\n')
		}
		b.WriteString("\nIMPORTANT: Do NOT blindly re-run this tool assuming nothing happened. Inspect the partial output and current workspace/external state first to verify what already took effect before deciding the next step.")
	} else {
		fmt.Fprintf(&b, "Tool %q was interrupted by a process crash or restart before any output was captured; its external outcome is unknown and it may have partially executed.\n\n", name)
		b.WriteString("IMPORTANT: Do NOT blindly re-run this tool assuming nothing happened. Inspect the current workspace/external state first to verify what already took effect before deciding the next step.")
	}
	if cleanupErr != nil {
		fmt.Fprintf(&b, "\n\nCleanup error: %v", cleanupErr)
	}
	return b.String()
}
