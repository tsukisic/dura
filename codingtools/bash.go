package codingtools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tsukisic/gopi/agent"
)

type bashArgs struct {
	Command *string
	Timeout *float64
}

func decodeBashArgs(raw json.RawMessage) (bashArgs, error) {
	var args bashArgs
	if err := json.Unmarshal(raw, &args); err != nil {
		return args, err
	}
	if args.Command == nil {
		return args, errors.New("command must be a string")
	}
	const maxTimeoutSeconds = (1<<31 - 1) / 1000.0
	if args.Timeout != nil && (*args.Timeout <= 0 || *args.Timeout > maxTimeoutSeconds) {
		return args, fmt.Errorf("invalid timeout: expected a positive number of seconds up to %g", maxTimeoutSeconds)
	}
	return args, nil
}

func (args bashArgs) context(ctx context.Context) (context.Context, context.CancelFunc) {
	if args.Timeout == nil {
		return ctx, func() {}
	}
	return context.WithTimeoutCause(ctx, time.Duration(*args.Timeout*float64(time.Second)), errBashTimeout)
}

func bashTool(ctx context.Context, cwd string, raw json.RawMessage, update func(string)) ([]agent.Block, error) {
	args, err := decodeBashArgs(raw)
	if err != nil {
		return nil, err
	}
	ctx, cancel := args.context(ctx)
	defer cancel()
	started := time.Now()
	output, result, err := runBash(ctx, cwd, *args.Command, update)
	if err != nil {
		return nil, err
	}
	tail, notice := output.tailResult()
	text := tail + notice
	preview := ToolPreview{Name: "bash", TotalLines: output.lines(), Notice: notice, Elapsed: time.Since(started)}
	if result.interrupted != nil {
		return nil, fmt.Errorf("%s: %w", withStatus(text, args.interruptionStatus(ctx, result)), result.interrupted)
	}
	if result.outputErr != nil {
		return nil, errors.New(withStatus(text, result.outputErr.Error()))
	}
	if result.waitErr != nil {
		code := exitCode(result.waitErr)
		if code < 0 {
			return nil, errors.New(withStatus(text, result.waitErr.Error()))
		}
		return nil, errors.New(withStatus(text, fmt.Sprintf("Command exited with code %d", code)))
	}
	if text == "" {
		text = "(no output)"
	}
	return previewResult(text, preview), nil
}

func (args bashArgs) interruptionStatus(ctx context.Context, result processResult) string {
	if !errors.Is(context.Cause(ctx), errBashTimeout) {
		return "Command aborted"
	}
	status := fmt.Sprintf("Command timed out after %g seconds", *args.Timeout)
	if result.exitObserved {
		status += fmt.Sprintf(". The shell exited with code %d, but background processes it started kept the output open until the timeout.", exitCode(result.waitErr))
	}
	return status
}

type scriptBashTool struct{ tool }

// ExecuteStructured is the codemode result. The same process and transcript
// collector serve the direct bash tool and its script counterpart.
func (t scriptBashTool) ExecuteStructured(ctx context.Context, raw json.RawMessage) (json.RawMessage, error) {
	started := time.Now()
	args, err := decodeBashArgs(raw)
	if err != nil {
		return nil, err
	}
	ctx, cancel := args.context(ctx)
	defer cancel()
	output, process, err := runBashOutput(ctx, t.cwd, *args.Command, bashOutput{keepTranscript: true})
	if err != nil {
		return nil, err
	}
	// Interrupted calls can still refer to a truncated direct display.
	keepSpool := output.truncated()
	defer func() {
		if !keepSpool && output.spool != nil {
			_ = os.Remove(output.spool.Name())
		}
	}()
	if process.interrupted != nil {
		return nil, fmt.Errorf("%s: %w", withStatus(output.result(), args.interruptionStatus(ctx, process)), process.interrupted)
	}
	if process.outputErr != nil {
		return nil, process.outputErr
	}
	code := exitCode(process.waitErr)
	if code < 0 {
		return nil, process.waitErr
	}
	text, path, err := output.scriptResult()
	if err != nil {
		return nil, err
	}
	keepSpool = path != ""
	return json.Marshal(struct {
		Output          string  `json:"output"`
		Truncated       bool    `json:"truncated"`
		FullOutputPath  string  `json:"full_output_path,omitempty"`
		ExitCode        int     `json:"exit_code"`
		WallTimeSeconds float64 `json:"wall_time_seconds"`
	}{text, path != "", path, code, time.Since(started).Seconds()})
}

func (o *bashOutput) scriptResult() (text, path string, err error) {
	const half = 512 * 1024
	if o.spool == nil {
		return strings.ToValidUTF8(o.raw.String(), "�"), "", nil
	}
	transcript := o.spool.Name()
	defer func() {
		if path == "" {
			_ = os.Remove(transcript)
		}
	}()
	file, err := os.Open(transcript)
	if err != nil {
		return "", "", err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return "", "", err
	}
	if info.Size() <= 2*half {
		full, err := io.ReadAll(io.LimitReader(file, 2*half))
		return strings.ToValidUTF8(string(full), "�"), "", err
	}
	head, tail := make([]byte, half), make([]byte, half)
	if _, err := file.ReadAt(head, 0); err != nil {
		return "", "", err
	}
	if _, err := file.ReadAt(tail, info.Size()-half); err != nil {
		return "", "", err
	}
	message := fmt.Sprintf("\n\n[Omitted %d bytes]\n\n", info.Size()-2*half)
	return strings.ToValidUTF8(string(head), "�") + message + strings.ToValidUTF8(string(tail), "�"), transcript, nil
}

// ShellResult reports process completion, including nonzero exit status.
type ShellResult struct {
	Output         string
	ExitCode       *int
	Cancelled      bool
	Truncated      bool
	FullOutputPath string
}

// RunBash executes a foreground command and streams UTF-8 output as it arrives.
func RunBash(ctx context.Context, cwd, command string, update func(string)) (ShellResult, error) {
	output, process, err := runBash(ctx, cwd, command, update)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return ShellResult{Cancelled: true}, nil
		}
		return ShellResult{}, err
	}
	if process.outputErr != nil && process.interrupted == nil {
		return ShellResult{}, process.outputErr
	}
	result := ShellResult{Output: output.result(), Cancelled: process.interrupted != nil, Truncated: output.truncated()}
	if result.Truncated {
		result.FullOutputPath = output.spool.Name()
	}
	if !result.Cancelled {
		code := exitCode(process.waitErr)
		if code < 0 {
			return ShellResult{}, process.waitErr
		}
		result.ExitCode = &code
	}
	return result, nil
}

func runBash(ctx context.Context, cwd, command string, update func(string)) (bashOutput, processResult, error) {
	return runBashOutput(ctx, cwd, command, bashOutput{update: update})
}

func runBashOutput(ctx context.Context, cwd, command string, output bashOutput) (bashOutput, processResult, error) {
	if cwd != "" {
		if info, err := os.Stat(cwd); err != nil || !info.IsDir() {
			return bashOutput{}, processResult{}, fmt.Errorf("Working directory does not exist: %s\nCannot execute bash commands.", cwd)
		}
	}
	cmd := exec.Command("bash", "-c", command)
	cmd.Dir = cwd
	result, err := runProcess(ctx, cmd, func(reader io.Reader) error {
		_, err := io.Copy(&output, reader)
		return err
	})
	if err != nil {
		return bashOutput{}, processResult{}, err
	}
	return output, result, output.finish()
}

var errBashTimeout = errors.New("bash tool timeout")

func withStatus(output, status string) string {
	if output == "" {
		return status
	}
	return output + "\n\n" + status
}

type bashOutput struct {
	update         func(string)
	keepTranscript bool

	// Raw bytes are needed for the full transcript. The decoded tail is
	// sufficient for the model and the update callback.
	raw                   bytes.Buffer
	tail                  []byte
	pending               []byte
	spool                 *os.File
	bytes                 int
	newlines              int
	lineBytes             int
	lastCompleteLineBytes int
	lastByte              byte
	err                   error
}

func (o *bashOutput) Write(data []byte) (int, error) {
	n := len(data)
	if o.spool == nil {
		_, _ = o.raw.Write(data)
	} else if _, err := o.spool.Write(data); err != nil {
		o.err = err
		return 0, err
	}

	decoded := append(o.pending, data...)
	o.pending = nil
	// Carry the possible incomplete UTF-8 rune into the next chunk.
	start := len(decoded) - 1
	for start >= 0 && !utf8.RuneStart(decoded[start]) {
		start--
	}
	if start >= 0 && !utf8.FullRune(decoded[start:]) {
		o.pending = bytes.Clone(decoded[start:])
		decoded = decoded[:start]
	}
	o.appendText(strings.ToValidUTF8(string(decoded), "�"))
	if o.spool == nil && (o.truncated() || o.raw.Len() > maxBytes*2) {
		spool, err := os.CreateTemp("", "gopi-bash-*.log")
		if err == nil {
			o.spool = spool
			_, err = o.raw.WriteTo(spool)
		}
		if err != nil {
			o.err = err
			return 0, err
		}
	}
	return n, nil
}

func (o *bashOutput) appendText(data string) {
	if data == "" {
		return
	}
	o.bytes += len(data)
	o.lastByte = data[len(data)-1]
	// Include room for the previous newline and the last line terminator.
	const tailBytes = maxBytes + 2
	o.tail = append(o.tail, data...)
	if extra := len(o.tail) - tailBytes; extra > 0 {
		copy(o.tail, o.tail[extra:])
		o.tail = o.tail[:tailBytes]
	}
	o.newlines += strings.Count(data, "\n")
	if last := strings.LastIndexByte(data, '\n'); last >= 0 {
		if prev := strings.LastIndexByte(data[:last], '\n'); prev >= 0 {
			o.lastCompleteLineBytes = last - prev - 1
		} else {
			o.lastCompleteLineBytes = o.lineBytes + last
		}
		o.lineBytes = len(data) - last - 1
	} else {
		o.lineBytes += len(data)
	}
	if o.update != nil {
		o.update(data)
	}
}

func (o *bashOutput) lines() int {
	if o.bytes > 0 && o.lastByte != '\n' {
		return o.newlines + 1
	}
	return o.newlines
}

func (o *bashOutput) truncated() bool {
	return o.bytes > maxBytes || o.lines() > maxLines
}

func (o *bashOutput) finish() error {
	if len(o.pending) != 0 {
		o.appendText("�")
	}
	// A final replacement rune can bring output over the byte cap.
	if o.spool == nil && o.truncated() && o.err == nil {
		o.spool, o.err = os.CreateTemp("", "gopi-bash-*.log")
		if o.err == nil {
			_, o.err = o.raw.WriteTo(o.spool)
		}
	}
	if o.spool != nil {
		o.err = errors.Join(o.err, o.spool.Close())
		if o.err != nil || !o.keepTranscript && !o.truncated() {
			os.Remove(o.spool.Name())
		}
	}
	return o.err
}

func (o *bashOutput) result() string {
	tail, notice := o.tailResult()
	return tail + notice
}

func (o *bashOutput) tailResult() (string, string) {
	if !o.truncated() {
		return string(o.tail), ""
	}
	tail := bytes.TrimSuffix(o.tail, []byte{'\n'})
	lastSize := o.lineBytes
	if o.lastByte == '\n' {
		lastSize = o.lastCompleteLineBytes
	}
	endLine := o.lines()
	if lastSize > maxBytes {
		start := len(tail) - maxBytes
		for start < len(tail) && !utf8.RuneStart(tail[start]) {
			start++
		}
		return string(tail[start:]), fmt.Sprintf("\n\n[Showing last %s of line %d (line is %s). Full output: %s]",
			formatSize(len(tail)-start), endLine, formatSize(lastSize), o.spool.Name())
	}

	start, shown := len(tail)-lastSize, 1
	for start > 0 && shown < maxLines {
		prev := bytes.LastIndexByte(tail[:start-1], '\n') + 1
		if prev == 0 && o.bytes > len(o.tail) || len(tail)-prev > maxBytes {
			break
		}
		start = prev
		shown++
	}
	capNote := ""
	if shown != maxLines || endLine == shown {
		capNote = " (" + formatSize(maxBytes) + " limit)"
	}
	return string(tail[start:]), fmt.Sprintf("\n\n[Showing lines %d-%d of %d%s. Full output: %s]",
		endLine-shown+1, endLine, endLine, capNote, o.spool.Name())
}
