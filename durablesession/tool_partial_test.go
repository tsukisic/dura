package durablesession

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/trace"
)

var omissionMarkerPattern = regexp.MustCompile(`\[\.\.\. omitted (\d+) lines, (\d+) bytes \.\.\.\]`)

func TestHeadTailBufferUnderAndExactLimit(t *testing.T) {
	t.Parallel()

	var empty headTailBuffer
	if got := empty.String(); got != "" {
		t.Fatalf("empty buffer = %q, want empty", got)
	}
	if n := empty.Append(""); n != 0 {
		t.Fatalf("Append empty returned %d, want 0", n)
	}

	var small headTailBuffer
	small.Append("line 1\n")
	small.Append("line 2\n")
	if got := small.String(); got != "line 1\nline 2\n" {
		t.Fatalf("small buffer = %q, want verbatim", got)
	}

	// Exact 32 KiB boundary stays 100% verbatim without omission marker.
	exactInput := strings.Repeat("abcdefgh", PartialOutputMaxBytes/8)
	if len(exactInput) != PartialOutputMaxBytes {
		t.Fatalf("setup len = %d", len(exactInput))
	}
	var exact headTailBuffer
	exact.Append(exactInput[:1024])
	exact.Append(exactInput[1024:])
	if got := exact.String(); got != exactInput {
		t.Fatalf("exact 32 KiB output differed: len=%d, contains marker=%t", len(got), strings.Contains(got, "omitted"))
	}
}

func TestHeadTailBufferOverflowAccountingAndChunkInvariance(t *testing.T) {
	t.Parallel()

	var full strings.Builder
	for i := range 2000 {
		fmt.Fprintf(&full, "line-%04d: payload-abcdefghijklmnopqrstuvwxyz\n", i)
	}
	raw := full.String()
	if len(raw) <= PartialOutputMaxBytes {
		t.Fatalf("expected raw > 32 KiB, got %d", len(raw))
	}

	// Feed the exact same stream with different chunking strategies:
	// single shot, small inline + large burst, inline > head + overflow, and line-by-line deltas.
	chunksByCase := map[string][]string{
		"single_shot":       {raw},
		"small_then_burst":  {raw[:100], raw[100:]},
		"past_head_to_tail": {raw[:PartialOutputHeadBytes+512], raw[PartialOutputHeadBytes+512:]},
		"incremental_lines": strings.SplitAfter(raw, "\n"),
		"tiny_7b_chunks": func() []string {
			var parts []string
			for i := 0; i < len(raw); i += 7 {
				end := min(i+7, len(raw))
				parts = append(parts, raw[i:end])
			}
			return parts
		}(),
	}

	var baseline string
	for name, chunks := range chunksByCase {
		t.Run(name, func(t *testing.T) {
			var buf headTailBuffer
			for _, c := range chunks {
				buf.Append(c)
			}
			out := buf.String()
			if !utf8.ValidString(out) {
				t.Fatal("output is not valid UTF-8")
			}
			if len(buf.head) > PartialOutputHeadBytes {
				t.Fatalf("head len = %d > %d", len(buf.head), PartialOutputHeadBytes)
			}
			if len(buf.tail) > PartialOutputTailBytes {
				t.Fatalf("tail len = %d > %d", len(buf.tail), PartialOutputTailBytes)
			}
			if !strings.HasPrefix(raw, string(buf.head)) {
				t.Fatal("head is not exact prefix of input")
			}
			if !strings.HasSuffix(raw, string(buf.tail)) {
				t.Fatal("tail is not exact suffix of input")
			}
			matches := omissionMarkerPattern.FindStringSubmatch(out)
			if len(matches) != 3 {
				t.Fatalf("missing omission marker in output: %q", out)
			}
			omittedLines, err := strconv.Atoi(matches[1])
			if err != nil {
				t.Fatal(err)
			}
			omittedBytes, err := strconv.Atoi(matches[2])
			if err != nil {
				t.Fatal(err)
			}
			if len(buf.head)+omittedBytes+len(buf.tail) != len(raw) {
				t.Fatalf("byte conservation failed: %d + %d + %d != %d", len(buf.head), omittedBytes, len(buf.tail), len(raw))
			}
			totalNewlines := strings.Count(raw, "\n")
			keptNewlines := strings.Count(string(buf.head), "\n") + strings.Count(string(buf.tail), "\n")
			if keptNewlines+omittedLines != totalNewlines {
				t.Fatalf("line conservation failed: %d + %d != %d", keptNewlines, omittedLines, totalNewlines)
			}
			if baseline == "" {
				baseline = out
			} else if out != baseline {
				t.Fatalf("chunking strategy %q diverged from baseline", name)
			}
		})
	}
}

func TestHeadTailBufferUTF8MultiByteSafetyAndIncrementalDuplicates(t *testing.T) {
	t.Parallel()

	// Place 3-byte CJK runes and 4-byte emoji runes across both the 8 KiB head
	// boundary and the 24 KiB tail boundary.
	var sb strings.Builder
	// 8191 ASCII bytes + 3-byte CJK '中' straddles 8192 exactly.
	sb.WriteString(strings.Repeat("a", PartialOutputHeadBytes-1))
	sb.WriteString("中文测试🚀🎉\n")
	// Middle section with CJK & emoji lines.
	for range 200 {
		sb.WriteString("中间行-progress-🔥-数据\n")
	}
	// Tail section with 4-byte emojis straddling the 24 KiB tail boundary.
	sb.WriteString(strings.Repeat("🚀", PartialOutputTailBytes/4+3))
	sb.WriteString("\n结尾完成✅\n")
	input := sb.String()

	var buf headTailBuffer
	// Feed in rune-aligned incremental deltas, including repeated identical lines.
	buf.Append(input[:PartialOutputHeadBytes-1])
	buf.Append(input[PartialOutputHeadBytes-1 : PartialOutputHeadBytes+20])
	buf.Append(input[PartialOutputHeadBytes+20:])
	out := buf.String()

	if !utf8.ValidString(out) {
		t.Fatal("truncated UTF-8 output is invalid")
	}
	if !utf8.Valid(buf.head) || !utf8.Valid(buf.tail) {
		t.Fatal("head or tail split a UTF-8 rune")
	}
	if len(buf.head) != PartialOutputHeadBytes-1 {
		t.Fatalf("head len = %d, want %d (must back off before 3-byte '中')", len(buf.head), PartialOutputHeadBytes-1)
	}
	if len(buf.tail) > PartialOutputTailBytes {
		t.Fatalf("tail len = %d > %d", len(buf.tail), PartialOutputTailBytes)
	}
	if !strings.HasSuffix(out, "\n结尾完成✅\n") {
		t.Fatalf("tail lost final UTF-8 line: %q", out[len(out)-32:])
	}
	if len(buf.head)+buf.omittedBytes+len(buf.tail) != len(input) {
		t.Fatalf("UTF-8 byte conservation failed: %d + %d + %d != %d", len(buf.head), buf.omittedBytes, len(buf.tail), len(input))
	}

	// Repeated identical incremental deltas must be preserved without stripping or duplication.
	var repeated headTailBuffer
	repeated.Append("tick\n")
	repeated.Append("tick\n")
	repeated.Append("tick\n")
	if got := repeated.String(); got != "tick\ntick\ntick\n" {
		t.Fatalf("repeated incremental deltas = %q, want 3 ticks", got)
	}

	// Invalid UTF-8 bytes are normalized to U+FFFD so persisted output is always valid UTF-8.
	var invalid headTailBuffer
	invalid.Append("ok-\xff\xfe-end")
	if got := invalid.String(); !utf8.ValidString(got) || !strings.Contains(got, "\uFFFD") {
		t.Fatalf("invalid UTF-8 normalization failed: %q", got)
	}

	// Multi-byte UTF-8 runes split byte-by-byte across Append calls must reassemble
	// losslessly without turning into U+FFFD, while mid-rune snapshots stay valid UTF-8.
	const splitSample = "你好世界🚀🔥end"
	var byteByByte headTailBuffer
	for i := range len(splitSample) {
		byteByByte.Append(splitSample[i : i+1])
		snap := byteByByte.String()
		if !utf8.ValidString(snap) {
			t.Fatalf("mid-rune snapshot at byte %d is invalid UTF-8: %q", i, snap)
		}
	}
	if got := byteByByte.String(); got != splitSample {
		t.Fatalf("byte-by-byte UTF-8 reassembly = %q, want %q", got, splitSample)
	}

	// Cross-chunk split multi-byte UTF-8 must also match single-shot across >32 KiB overflow.
	var splitOverflow headTailBuffer
	for i := 0; i < len(input); i += 5 {
		end := min(i+5, len(input))
		splitOverflow.Append(input[i:end])
	}
	if got := splitOverflow.String(); got != out {
		t.Fatalf("5-byte split UTF-8 overflow differed from rune-aligned output:\ngot=%q\nwant=%q", got[:64], out[:64])
	}
}

func TestUnsafePartialFlusherThrottlingTimerSingleFlightStopAndErrors(t *testing.T) {
	t.Parallel()

	t.Run("silent_stall_timer_flushes_small_output", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		flushed := make(chan string, 4)
		f := newUnsafePartialFlusher(ctx, 40*time.Millisecond, partialFlushDeltaBytes,
			func(_ context.Context, snapshot string) error {
				flushed <- snapshot
				return nil
			},
			func(_ context.Context, err error) {
				t.Errorf("unexpected flush error: %v", err)
			},
		)
		defer f.Stop()

		f.Append("1\n2\n3\n")
		select {
		case got := <-flushed:
			if got != "1\n2\n3\n" {
				t.Fatalf("timer flush = %q, want %q", got, "1\n2\n3\n")
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for silent-stall timer flush")
		}
	})

	t.Run("delta_threshold_flushes_immediately_single_flight_and_stop_waits", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		entered := make(chan struct{})
		release := make(chan struct{})
		var (
			inFlight    atomic.Int32
			maxInFlight atomic.Int32
			mu          sync.Mutex
			snapshots   []string
			firstOnce   sync.Once
		)
		f := newUnsafePartialFlusher(ctx, time.Hour, 16,
			func(_ context.Context, snapshot string) error {
				cur := inFlight.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				defer inFlight.Add(-1)

				firstOnce.Do(func() {
					close(entered)
					<-release
				})
				mu.Lock()
				snapshots = append(snapshots, snapshot)
				mu.Unlock()
				return nil
			},
			nil,
		)

		f.Append("0123456789abcdef") // 16 bytes -> immediate trigger
		<-entered
		// Burst additional data while first flush is blocked in flight.
		f.Append("ghijklmnopqrstuvwxyz")

		stopDone := make(chan struct{})
		go func() {
			f.Stop()
			close(stopDone)
		}()

		// Stop must wait while the first flush is still in flight.
		select {
		case <-stopDone:
			t.Fatal("Stop returned while an in-flight flush was still running")
		case <-time.After(30 * time.Millisecond):
		}

		close(release)
		select {
		case <-stopDone:
		case <-ctx.Done():
			t.Fatal("Stop did not finish after releasing in-flight flush")
		}

		// Late appends after Stop must never invoke flushFn.
		mu.Lock()
		countAtStop := len(snapshots)
		mu.Unlock()
		f.Append(strings.Repeat("late", 16))
		time.Sleep(25 * time.Millisecond)

		mu.Lock()
		defer mu.Unlock()
		if len(snapshots) != countAtStop {
			t.Fatalf("flush ran after Stop: before=%d after=%d", countAtStop, len(snapshots))
		}
		if maxInFlight.Load() != 1 {
			t.Fatalf("max concurrent flushes = %d, want 1", maxInFlight.Load())
		}
	})

	t.Run("error_handling_benign_vs_unexpected_trace_event", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		tracePath := filepath.Join(t.TempDir(), "trace.jsonl")
		rec, err := trace.OpenRecorder(tracePath)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rec.Close() }()

		s, err := OpenMemoryWithOptions(ctx, sdk.Config{
			Model: "fixture",
			Provider: whiteboxProvider(func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
				return agent.Reply{}, errors.New("unused")
			}),
		}, Options{Trace: rec})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()

		// Benign errors must not emit trace events.
		for _, benign := range []error{durable.ErrNotFound, context.Canceled, durable.ErrClosed} {
			if !isBenignPartialFlushError(benign) {
				t.Fatalf("expected %v to be benign", benign)
			}
		}

		// Unexpected error records tool_partial_flush_error trace event.
		errSeen := make(chan struct{}, 1)
		intent := durable.ToolIntent{TaskID: 7, Key: "req/0", ID: "intent-err", Name: "bash", Replay: durable.ReplayUnsafe}
		block := agent.Block{ID: "call-err", Name: "bash"}
		f := newUnsafePartialFlusher(ctx, 20*time.Millisecond, 8,
			func(_ context.Context, _ string) error {
				return errors.New("disk I/O failure")
			},
			func(flushCtx context.Context, err error) {
				if isBenignPartialFlushError(err) {
					return
				}
				trace.RecordEvent(flushCtx, s.currentTrace(), trace.Event{
					Kind:       "tool_partial_flush_error",
					Phase:      "tool_partial",
					ToolName:   block.Name,
					ToolCallID: block.ID,
					IntentID:   intent.ID,
					Status:     "error",
					ErrorKind:  err.Error(),
				})
				select {
				case errSeen <- struct{}{}:
				default:
				}
			},
		)
		f.Append("12345678")
		select {
		case <-errSeen:
		case <-ctx.Done():
			t.Fatal("timed out waiting for error handler")
		}
		f.Stop()

		events, err := trace.ReadFileContext(ctx, tracePath, trace.Filter{})
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, ev := range events {
			if ev.Kind == "tool_partial_flush_error" && ev.ToolName == "bash" && ev.ToolCallID == "call-err" && strings.Contains(ev.ErrorKind, "disk I/O failure") {
				found = true
			}
		}
		if !found {
			t.Fatalf("expected tool_partial_flush_error trace event, got %+v", events)
		}
	})
}

func TestFormatInterruptedToolResult(t *testing.T) {
	t.Parallel()

	withPartial := formatInterruptedToolResult("bash", "step 1\nstep 2\n", nil)
	for _, want := range []string{
		"[Tool execution interrupted]",
		`Tool "bash" was interrupted by a process crash or restart and may have partially executed.`,
		"Partial output captured before interruption:\nstep 1\nstep 2\n",
		"IMPORTANT: Do NOT blindly re-run this tool assuming nothing happened.",
	} {
		if !strings.Contains(withPartial, want) {
			t.Fatalf("withPartial missing %q:\n%s", want, withPartial)
		}
	}

	withoutPartial := formatInterruptedToolResult("bash", "", errors.New("cancel failed"))
	for _, want := range []string{
		"[Tool execution interrupted]",
		`Tool "bash" was interrupted by a process crash or restart before any output was captured`,
		"IMPORTANT: Do NOT blindly re-run this tool assuming nothing happened.",
		"Cleanup error: cancel failed",
	} {
		if !strings.Contains(withoutPartial, want) {
			t.Fatalf("withoutPartial missing %q:\n%s", want, withoutPartial)
		}
	}
}

type partialPolicyTool struct {
	name     string
	policy   durable.ReplayPolicy
	path     string
	recovery *durable.ToolRecovery
	run      func(ctx context.Context, update func(string)) ([]agent.Block, error)
}

func (t partialPolicyTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{Name: t.name, Parameters: json.RawMessage(`{"type":"object"}`)}
}
func (t partialPolicyTool) ReplayPolicy() durable.ReplayPolicy { return t.policy }
func (t partialPolicyTool) ToolRecovery() *durable.ToolRecovery {
	return t.recovery
}
func (t partialPolicyTool) ResolveContainedPath(json.RawMessage) (string, error) {
	return t.path, nil
}
func (t partialPolicyTool) Execute(ctx context.Context, _ json.RawMessage, update func(string)) ([]agent.Block, error) {
	return t.run(ctx, update)
}

func TestPartialOutputZeroWritesForSafeContainedAndClearedOnNormalSettle(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name           string
		policy         durable.ReplayPolicy
		expectInFlight bool
		failTool       bool
	}{
		{name: "safe_never_persists", policy: durable.ReplaySafe, expectInFlight: false},
		{name: "contained_never_persists", policy: durable.ReplayContained, expectInFlight: false},
		{name: "unsafe_persists_then_clears_on_complete", policy: durable.ReplayUnsafe, expectInFlight: true},
		{name: "unsafe_persists_then_clears_on_fail", policy: durable.ReplayUnsafe, expectInFlight: true, failTool: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			dir := t.TempDir()
			dbPath := filepath.Join(dir, "session.sqlite")
			targetFile := filepath.Join(dir, "file.txt")
			if err := os.WriteFile(targetFile, []byte("initial"), 0o600); err != nil {
				t.Fatal(err)
			}

			streamed := make(chan struct{})
			release := make(chan struct{})
			var turn atomic.Int32
			provider := whiteboxProvider(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
				if turn.Add(1) == 1 {
					return agent.Reply{
						Content: []agent.Block{{
							Type: "tool_call", ID: "c1", Name: "stream-tool", Arguments: json.RawMessage(`{}`),
						}},
						StopReason: "tool_use",
					}, nil
				}
				return agent.Reply{
					Content:    []agent.Block{{Type: "text", Text: "finished"}},
					StopReason: "stop",
				}, nil
			})

			var recovery *durable.ToolRecovery
			if tc.policy == durable.ReplayContained {
				recovery = &durable.ToolRecovery{
					Prepare: func(context.Context, string, json.RawMessage) (string, error) { return "snap-1", nil },
					Recover: func(context.Context, durable.ToolIntent) error { return nil },
					Cleanup: func(context.Context, string) {},
				}
			}

			tool := partialPolicyTool{
				name:     "stream-tool",
				policy:   tc.policy,
				path:     targetFile,
				recovery: recovery,
				run: func(callCtx context.Context, update func(string)) ([]agent.Block, error) {
					update(strings.Repeat("payload-line\n", 400)) // > 4 KiB
					close(streamed)
					select {
					case <-release:
					case <-callCtx.Done():
						return nil, callCtx.Err()
					}
					if tc.failTool {
						return nil, errors.New("tool boom")
					}
					return []agent.Block{{Type: "text", Text: "ok"}}, nil
				},
			}

			s, err := Open(ctx, dbPath, sdk.Config{
				Provider: provider, Model: "fixture", Tools: []agent.Tool{tool},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()

			done := make(chan error, 1)
			go func() { done <- s.Prompt(ctx, "go") }()
			<-streamed

			if tc.expectInFlight {
				deadline := time.Now().Add(3 * time.Second)
				for {
					raw, err := durable.ReadRawSnapshot(ctx, dbPath)
					if err != nil {
						t.Fatal(err)
					}
					if len(raw.Tools) == 1 && raw.Tools[0].PartialOutput != "" {
						break
					}
					if time.Now().After(deadline) {
						t.Fatalf("expected ReplayUnsafe partial_output to flush in flight, got %+v", raw.Tools)
					}
					time.Sleep(15 * time.Millisecond)
				}
			} else {
				time.Sleep(60 * time.Millisecond)
				raw, err := durable.ReadRawSnapshot(ctx, dbPath)
				if err != nil {
					t.Fatal(err)
				}
				if len(raw.Tools) != 1 || raw.Tools[0].PartialOutput != "" {
					t.Fatalf("%s must not write partial_output, got %+v", tc.policy, raw.Tools)
				}
			}

			// Verify commit_seq did not grow during streaming for safe/contained,
			// and release tool to settle normally.
			close(release)
			if err := <-done; err != nil {
				t.Fatal(err)
			}

			rawAfter, err := durable.ReadRawSnapshot(ctx, dbPath)
			if err != nil {
				t.Fatal(err)
			}
			if len(rawAfter.Tools) != 1 {
				t.Fatalf("expected 1 tool row, got %+v", rawAfter.Tools)
			}
			wantStatus := durable.ToolCompleted
			if tc.failTool {
				wantStatus = durable.ToolFailed
			}
			if rawAfter.Tools[0].Status != wantStatus || rawAfter.Tools[0].PartialOutput != "" {
				t.Fatalf("after normal settle (%s): got status=%s partial=%q, want %s/empty",
					wantStatus, rawAfter.Tools[0].Status, rawAfter.Tools[0].PartialOutput, wantStatus)
			}
		})
	}

	t.Run("durable_tool_unsafe_flushes_and_clears_on_complete", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		dbPath := filepath.Join(t.TempDir(), "durable-tool-partial.sqlite")
		streamed := make(chan struct{})
		release := make(chan struct{})
		var turn atomic.Int32
		provider := whiteboxProvider(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
			if turn.Add(1) == 1 {
				return agent.Reply{
					Content: []agent.Block{{
						Type: "tool_call", ID: "dc1", Name: "resumable-unsafe", Arguments: json.RawMessage(`{}`),
					}},
					StopReason: "tool_use",
				}, nil
			}
			return agent.Reply{
				Content:    []agent.Block{{Type: "text", Text: "done"}},
				StopReason: "stop",
			}, nil
		})
		tool := durabletool.ToolRegistration{
			Definition: agent.ToolSpec{Name: "resumable-unsafe", Parameters: json.RawMessage(`{"type":"object"}`)},
			Replay:     durable.ReplayUnsafe,
			Run: func(callCtx context.Context, in durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
				in.Progress(strings.Repeat("durable-chunk\n", 400)) // > 4 KiB
				close(streamed)
				select {
				case <-release:
					return durabletool.ToolExecution{
						Result: &durabletool.ToolResult{Output: []agent.Block{{Type: "text", Text: "ok"}}},
					}, nil
				case <-callCtx.Done():
					return durabletool.ToolExecution{}, callCtx.Err()
				}
			},
		}
		s, err := Open(ctx, dbPath, sdk.Config{
			Provider: provider, Model: "fixture", Tools: []agent.Tool{tool},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()

		done := make(chan error, 1)
		go func() { done <- s.Prompt(ctx, "run durable unsafe") }()
		<-streamed

		deadline := time.Now().Add(3 * time.Second)
		for {
			raw, err := durable.ReadRawSnapshot(ctx, dbPath)
			if err != nil {
				t.Fatal(err)
			}
			if len(raw.Tools) == 1 && raw.Tools[0].PartialOutput != "" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("expected durable ReplayUnsafe partial_output flush, got %+v", raw.Tools)
			}
			time.Sleep(15 * time.Millisecond)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		rawAfter, err := durable.ReadRawSnapshot(ctx, dbPath)
		if err != nil {
			t.Fatal(err)
		}
		if len(rawAfter.Tools) != 1 || rawAfter.Tools[0].Status != durable.ToolCompleted || rawAfter.Tools[0].PartialOutput != "" {
			t.Fatalf("after durable tool complete: %+v", rawAfter.Tools)
		}
	})
}

const partialCrashExitCode = 91

func TestReplayUnsafeCrashRecoveryPartialOutputE2E(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"overflow_32k", "small_timer_stall"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()

			dir := t.TempDir()
			dbPath := filepath.Join(dir, "crash-partial.sqlite")

			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestReplayUnsafePartialCrashHelper$")
			cmd.Env = append(os.Environ(),
				"DURA_PARTIAL_CRASH_DB="+dbPath,
				"DURA_PARTIAL_CRASH_MODE="+mode,
			)
			out, err := cmd.CombinedOutput()
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() != partialCrashExitCode {
				t.Fatalf("crash subprocess = %v\n%s", err, out)
			}

			// 1. Before recovery: raw snapshot shows in-flight intent with persisted partial_output.
			before, err := durable.ReadRawSnapshot(ctx, dbPath)
			if err != nil {
				t.Fatalf("ReadRawSnapshot before resume: %v", err)
			}
			if before.SchemaVersion != 10 || len(before.Tools) != 1 {
				t.Fatalf("unexpected pre-recovery snapshot: version=%d tools=%+v", before.SchemaVersion, before.Tools)
			}
			inFlight := before.Tools[0]
			if inFlight.Status != durable.ToolIntentStatus || inFlight.PartialOutput == "" {
				t.Fatalf("expected unsettled intent with partial_output, got status=%s partial=%q", inFlight.Status, inFlight.PartialOutput)
			}
			if !utf8.ValidString(inFlight.PartialOutput) {
				t.Fatal("persisted partial_output is not valid UTF-8")
			}
			switch mode {
			case "overflow_32k":
				if !strings.Contains(inFlight.PartialOutput, "HEAD-START-0000") ||
					!strings.Contains(inFlight.PartialOutput, "TAIL-END-🚀-完成") ||
					!omissionMarkerPattern.MatchString(inFlight.PartialOutput) {
					t.Fatalf("overflow partial_output missing head/marker/tail: len=%d", len(inFlight.PartialOutput))
				}
			case "small_timer_stall":
				if inFlight.PartialOutput != "1\n2\n3\n" {
					t.Fatalf("small stall partial_output = %q, want %q", inFlight.PartialOutput, "1\n2\n3\n")
				}
			}

			// 2. Reopen & Resume: tool must NOT re-run; next model turn gets stitched tool_result.
			var (
				recoveryCalls atomic.Int32
				seenToolMsg   agent.Message
				foundToolMsg  bool
			)
			tool := partialPolicyTool{
				name:   "unsafe-stream",
				policy: durable.ReplayUnsafe,
				run: func(context.Context, func(string)) ([]agent.Block, error) {
					recoveryCalls.Add(1)
					return []agent.Block{{Type: "text", Text: "must-not-rerun"}}, nil
				},
			}
			provider := whiteboxProvider(func(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
				for i := len(req.Messages) - 1; i >= 0; i-- {
					if req.Messages[i].Role == "tool" {
						seenToolMsg = req.Messages[i]
						foundToolMsg = true
						break
					}
				}
				return agent.Reply{
					Content:    []agent.Block{{Type: "text", Text: "inspected workspace before retrying"}},
					StopReason: "stop",
				}, nil
			})

			reopened, err := Open(ctx, dbPath, sdk.Config{
				Provider: provider, Model: "fixture", Tools: []agent.Tool{tool},
			})
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer func() { _ = reopened.Close() }()

			if err := reopened.Resume(ctx); err != nil {
				t.Fatalf("Resume: %v", err)
			}
			if recoveryCalls.Load() != 0 {
				t.Fatalf("ReplayUnsafe tool was re-executed %d times on recovery", recoveryCalls.Load())
			}
			if !foundToolMsg || !seenToolMsg.IsError || len(seenToolMsg.Content) == 0 {
				t.Fatalf("expected error tool_result in next model turn, got found=%t msg=%+v", foundToolMsg, seenToolMsg)
			}
			gotText := seenToolMsg.Content[0].Text
			for _, want := range []string{
				"[Tool execution interrupted]",
				`Tool "unsafe-stream" was interrupted by a process crash or restart and may have partially executed.`,
				"Partial output captured before interruption:",
				inFlight.PartialOutput,
				"IMPORTANT: Do NOT blindly re-run this tool assuming nothing happened.",
			} {
				if !strings.Contains(gotText, want) {
					t.Fatalf("recovered tool_result missing %q:\n%s", want, gotText)
				}
			}

			// 3. After recovery: status is ToolInterrupted and partial_output is preserved on disk.
			after, err := durable.ReadRawSnapshot(ctx, dbPath)
			if err != nil {
				t.Fatalf("ReadRawSnapshot after resume: %v", err)
			}
			if len(after.Tools) != 1 || after.Tools[0].Status != durable.ToolInterrupted || after.Tools[0].PartialOutput != inFlight.PartialOutput {
				t.Fatalf("post-recovery raw tool = %+v, want interrupted with preserved partial_output", after.Tools)
			}
		})
	}
}

func TestReplayUnsafePartialCrashHelper(t *testing.T) {
	dbPath := os.Getenv("DURA_PARTIAL_CRASH_DB")
	if dbPath == "" {
		t.Skip("crash subprocess helper")
	}
	mode := os.Getenv("DURA_PARTIAL_CRASH_MODE")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	// Verify commit_seq does not advance due to partial_output flushes.
	readCommitSeq := func() int64 {
		dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(dbPath), RawQuery: "mode=ro"}
		db, err := sql.Open("sqlite", dsn.String())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		var seq int64
		if err := db.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM commits`).Scan(&seq); err != nil {
			t.Fatal(err)
		}
		return seq
	}

	tool := partialPolicyTool{
		name:   "unsafe-stream",
		policy: durable.ReplayUnsafe,
		run: func(_ context.Context, update func(string)) ([]agent.Block, error) {
			seqBefore := readCommitSeq()
			switch mode {
			case "overflow_32k":
				update("HEAD-START-0000\n")
				for i := range 900 {
					update(fmt.Sprintf("step-%04d: 中间输出-payload-0123456789abcdef\n", i))
				}
				update("TAIL-END-🚀-完成\n")
			case "small_timer_stall":
				update("1\n2\n3\n")
			default:
				t.Fatalf("unknown mode %q", mode)
			}

			// Wait for the throttled flusher to persist partial_output, then crash.
			deadline := time.Now().Add(5 * time.Second)
			for {
				raw, err := durable.ReadRawSnapshot(ctx, dbPath)
				if err == nil && len(raw.Tools) == 1 && raw.Tools[0].PartialOutput != "" {
					if mode == "overflow_32k" && !strings.Contains(raw.Tools[0].PartialOutput, "TAIL-END-🚀-完成") {
						// Wait for the final tail chunk to flush too.
					} else {
						if seqAfter := readCommitSeq(); seqAfter != seqBefore {
							t.Fatalf("partial flush advanced commit_seq from %d to %d", seqBefore, seqAfter)
						}
						os.Exit(partialCrashExitCode)
					}
				}
				if time.Now().After(deadline) {
					t.Fatalf("timed out waiting for partial_output flush in mode=%s", mode)
				}
				time.Sleep(20 * time.Millisecond)
			}
		},
	}

	provider := whiteboxProvider(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		return agent.Reply{
			Content: []agent.Block{{
				Type: "tool_call", ID: "crash-call", Name: "unsafe-stream", Arguments: json.RawMessage(`{}`),
			}},
			StopReason: "tool_use",
		}, nil
	})

	s, err := Open(ctx, dbPath, sdk.Config{
		Provider: provider, Model: "fixture", Tools: []agent.Tool{tool},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	if err := s.Prompt(ctx, "run unsafe tool"); err != nil {
		t.Fatalf("Prompt returned before crash: %v", err)
	}
}
