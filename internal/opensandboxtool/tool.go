// Package opensandboxtool implements the optional, default-off sandbox_exec
// tool that executes a single command inside an isolated remote OpenSandbox
// container with deny-all egress, restricted one-way workspace uploads, and
// durable ReplayUnsafe intent tracking.
package opensandboxtool

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	opensandbox "github.com/alibaba/OpenSandbox/sdks/sandbox/go"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
)

// ToolName is the canonical tool name exposed to the model when enabled.
const ToolName = policy.OpenSandboxToolName

const (
	defaultCommandTimeout = 60 * time.Second
	defaultPrepareTimeout = 60 * time.Second
	defaultCleanupMargin  = 60 * time.Second
	defaultKillTimeout    = 10 * time.Second

	maxUploadFiles = 16
	maxUploadBytes = 8 << 20 // 8 MiB total across uploaded files
	maxOutputBytes = 50 << 10
	maxOutputLines = 2000

	remoteWorkDir = "/workspace"
)

// Config configures a Tool instance.
type Config struct {
	CWD              string
	Connection       policy.OpenSandboxConnection
	ProtectedPaths   []string
	OptionalDenyRead []string

	// PrepareTimeout optionally overrides the budget covering CreateSandbox,
	// readiness wait, directory creation, and file upload (defaults to 60s).
	PrepareTimeout time.Duration
	// KillTimeout optionally overrides the independent best-effort Kill budget
	// on exit (defaults to 10s).
	KillTimeout time.Duration
}

// Tool implements agent.Tool, durable.ToolReplayPolicy, and durablesession.ToolVersion.
type Tool struct {
	cwd            string
	conn           policy.OpenSandboxConnection
	configHash     string
	uploadBackend  *codingtools.RestrictedHostBackend
	prepareTimeout time.Duration
	killTimeout    time.Duration
}

var (
	_ agent.Tool                 = (*Tool)(nil)
	_ durable.ToolReplayPolicy   = (*Tool)(nil)
	_ durablesession.ToolVersion = (*Tool)(nil)
)

// New constructs a validated sandbox_exec tool with a dedicated strictly
// workspace-confined read-only upload backend.
func New(cfg Config) (*Tool, error) {
	cwd := strings.TrimSpace(cfg.CWD)
	if cwd == "" {
		return nil, errors.New("opensandboxtool: non-empty CWD is required")
	}
	absCWD, err := filepath.Abs(cwd)
	if err != nil {
		return nil, fmt.Errorf("opensandboxtool: resolve CWD: %w", err)
	}
	conn, err := cfg.Connection.NormalizeAndValidate()
	if err != nil {
		return nil, fmt.Errorf("opensandboxtool: %w", err)
	}

	uploadPolicy := codingtools.SandboxPolicy{
		Root:                absCWD,
		ReadOnly:            true,
		AllowExternalRead:   false,
		ReadableRoots:       nil,
		AllowNetwork:        false,
		AllowFallback:       false,
		ProtectRuntimeFiles: true,
		ProtectedPaths:      slices.Clone(cfg.ProtectedPaths),
		OptionalDenyRead:    slices.Clone(cfg.OptionalDenyRead),
	}
	uploadBackend, err := codingtools.NewRestrictedHostBackendWithSandbox(absCWD, true, nil, uploadPolicy)
	if err != nil {
		return nil, fmt.Errorf("opensandboxtool: build upload backend: %w", err)
	}

	prepTimeout := cfg.PrepareTimeout
	if prepTimeout <= 0 {
		prepTimeout = defaultPrepareTimeout
	}
	killTimeout := cfg.KillTimeout
	if killTimeout <= 0 {
		killTimeout = defaultKillTimeout
	}

	return &Tool{
		cwd:            uploadBackend.Root(),
		conn:           conn,
		configHash:     conn.ConfigHash(),
		uploadBackend:  uploadBackend,
		prepareTimeout: prepTimeout,
		killTimeout:    killTimeout,
	}, nil
}

// ReplayPolicy declares sandbox_exec as ReplayUnsafe so crash recovery never
// blindly re-creates a remote container after an unsettled intent.
func (t *Tool) ReplayPolicy() durable.ReplayPolicy {
	return durable.ReplayUnsafe
}

// DurableToolVersion pins the normalized connection fingerprint in durable tasks.
func (t *Tool) DurableToolVersion() string {
	return "1/opensandbox/" + t.configHash
}

var toolParametersSchema = json.RawMessage(`{
	"type": "object",
	"properties": {
		"command": {
			"type": "string",
			"description": "Shell command to execute inside /workspace in an isolated remote OpenSandbox container."
		},
		"upload_files": {
			"type": "array",
			"items": { "type": "string" },
			"maxItems": 16,
			"description": "Optional workspace-relative regular file paths (max 16 files, 8 MiB total) to copy one-way into /workspace before running the command."
		},
		"timeout": {
			"type": "integer",
			"minimum": 1,
			"description": "Command execution timeout in seconds (defaults to 60, bounded by user openSandbox.timeoutSeconds)."
		}
	},
	"required": ["command"],
	"additionalProperties": false
}`)

// Spec describes the sandbox_exec tool schema for the model.
func (t *Tool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        ToolName,
		Description: "Run a shell command in an isolated remote OpenSandbox container with deny-all network egress and optional one-way read-only file uploads from the workspace.",
		Parameters:  toolParametersSchema,
	}
}

type execArgs struct {
	Command     string   `json:"command"`
	UploadFiles []string `json:"upload_files,omitempty"`
	Timeout     *int     `json:"timeout,omitempty"`
}

type preparedUpload struct {
	remotePath string
	remoteDir  string
	fileName   string
	data       []byte
}

// Execute validates inputs, prepares restricted one-way uploads, runs the
// command inside an ephemeral OpenSandbox container with server TTL + best-effort
// Kill cleanup, and returns a receipt carrying sandbox_id.
func (t *Tool) Execute(ctx context.Context, rawArgs json.RawMessage, update func(string)) ([]agent.Block, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var args execArgs
	dec := json.NewDecoder(bytes.NewReader(rawArgs))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&args); err != nil {
		return nil, fmt.Errorf("sandbox_exec: invalid arguments: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, errors.New("sandbox_exec: invalid arguments: trailing tokens")
	}
	cmd := strings.TrimSpace(args.Command)
	if cmd == "" {
		return nil, errors.New("sandbox_exec: command is required")
	}

	maxCmdTimeout := time.Duration(t.conn.TimeoutSeconds) * time.Second
	cmdTimeout := defaultCommandTimeout
	if cmdTimeout > maxCmdTimeout {
		cmdTimeout = maxCmdTimeout
	}
	if args.Timeout != nil {
		if *args.Timeout <= 0 {
			return nil, fmt.Errorf("sandbox_exec: timeout must be positive (got %d)", *args.Timeout)
		}
		requested := time.Duration(*args.Timeout) * time.Second
		if requested > maxCmdTimeout {
			return nil, fmt.Errorf("sandbox_exec: timeout %ds exceeds configured maximum %ds", *args.Timeout, t.conn.TimeoutSeconds)
		}
		cmdTimeout = requested
	}

	uploads, err := t.prepareUploads(ctx, args.UploadFiles)
	if err != nil {
		return nil, err
	}

	connCfg, err := t.buildConnectionConfig()
	if err != nil {
		return nil, err
	}

	meta := map[string]string{"dura.tool": ToolName}
	if intent, ok := durable.ToolIntentFromContext(ctx); ok && intent.ID != "" {
		meta["dura.intent_id"] = intent.ID
		if intent.ConversationID != "" {
			meta["dura.conversation_id"] = intent.ConversationID
		}
	}

	leaseSec := int(math.Ceil((t.prepareTimeout + cmdTimeout + defaultCleanupMargin).Seconds()))
	prepCtx, prepCancel := context.WithTimeout(ctx, t.prepareTimeout)
	defer prepCancel()

	sb, err := opensandbox.CreateSandbox(prepCtx, connCfg, opensandbox.SandboxCreateOptions{
		Image:          t.conn.Image,
		TimeoutSeconds: &leaseSec,
		Metadata:       meta,
		NetworkPolicy:  &opensandbox.NetworkPolicy{DefaultAction: "deny"},
		ReadyTimeout:   t.prepareTimeout,
	})
	if err != nil {
		return nil, fmt.Errorf("sandbox_exec: create sandbox: %w", err)
	}
	sandboxID := sb.ID()
	defer func() {
		killCtx, killCancel := context.WithTimeout(context.Background(), t.killTimeout)
		defer killCancel()
		if killErr := sb.Kill(killCtx); killErr != nil {
			var apiErr *opensandbox.APIError
			if !errors.As(killErr, &apiErr) || apiErr.StatusCode != http.StatusNotFound {
				slog.Warn("opensandbox: best-effort kill failed", "sandbox_id", sandboxID, "error", killErr)
			}
		}
		_ = sb.Close()
	}()

	if update != nil {
		update(fmt.Sprintf("[opensandbox] sandbox_id=%s image=%s\n", sandboxID, t.conn.Image))
	}

	// Prepare /workspace and any parent directories, then upload files under prepCtx.
	// OpenSandbox's CreateDirectory mode expects octal digits in decimal (755).
	if err := sb.CreateDirectory(prepCtx, remoteWorkDir, 755); err != nil {
		return nil, fmt.Errorf("sandbox_exec (sandbox_id=%s): create %s: %w", sandboxID, remoteWorkDir, err)
	}
	if len(uploads) > 0 {
		dirs := collectUploadDirs(uploads)
		for _, dir := range dirs {
			if err := sb.CreateDirectory(prepCtx, dir, 755); err != nil {
				return nil, fmt.Errorf("sandbox_exec (sandbox_id=%s): create directory %s: %w", sandboxID, dir, err)
			}
		}
		entries := make([]opensandbox.UploadFileEntry, len(uploads))
		for i, u := range uploads {
			entries[i] = opensandbox.UploadFileEntry{
				File: bytes.NewReader(u.data),
				Options: opensandbox.UploadFileOptions{
					FileName: u.fileName,
					Metadata: opensandbox.FileMetadata{
						Path: u.remotePath,
					},
				},
			}
		}
		if err := sb.UploadFiles(prepCtx, entries); err != nil {
			return nil, fmt.Errorf("sandbox_exec (sandbox_id=%s): upload files: %w", sandboxID, err)
		}
	}
	prepCancel()

	cmdCtx, cmdCancel := context.WithTimeout(ctx, cmdTimeout)
	defer cmdCancel()

	outBuf := newBoundedOutput(maxOutputBytes, maxOutputLines)
	execRes, runErr := sb.RunCommandWithOpts(cmdCtx, opensandbox.RunCommandRequest{
		Command:            cmd,
		Cwd:                remoteWorkDir,
		Timeout:            cmdTimeout.Milliseconds(),
		CancelOnDisconnect: true,
	}, &opensandbox.ExecutionHandlers{
		SkipAccumulation: true,
		OnStdout: func(m opensandbox.OutputMessage) error {
			outBuf.appendLine(m.Text, update)
			return nil
		},
		OnStderr: func(m opensandbox.OutputMessage) error {
			outBuf.appendLine(m.Text, update)
			return nil
		},
	})

	output := outBuf.String()
	if runErr != nil {
		return nil, formatExecFailure(sandboxID, fmt.Sprintf("run command: %v", runErr), output)
	}
	if execRes == nil {
		return nil, formatExecFailure(sandboxID, "empty execution result", output)
	}
	if execRes.Error != nil {
		detail := strings.TrimSpace(strings.Join([]string{execRes.Error.Name, execRes.Error.Value}, ": "))
		if execRes.Error.ExitCode != nil {
			detail = fmt.Sprintf("exit_code=%d (%s)", *execRes.Error.ExitCode, detail)
		} else if detail == "" {
			detail = "command execution error"
		}
		return nil, formatExecFailure(sandboxID, detail, output)
	}
	if execRes.ExitCode != nil && *execRes.ExitCode != 0 {
		return nil, formatExecFailure(sandboxID, fmt.Sprintf("exit_code=%d", *execRes.ExitCode), output)
	}

	var b strings.Builder
	fmt.Fprintf(&b, "sandbox_id: %s\nexit_code: 0\n", sandboxID)
	if output != "" {
		b.WriteString("\n")
		b.WriteString(output)
	}
	return []agent.Block{{Type: "text", Text: b.String()}}, nil
}

func (t *Tool) buildConnectionConfig() (opensandbox.ConnectionConfig, error) {
	cfg := opensandbox.ConnectionConfig{
		Domain:              t.conn.Domain,
		Protocol:            t.conn.Protocol,
		RequestTimeout:      30 * time.Second,
		EndpointHostRewrite: t.conn.EndpointHostRewrite,
		Transport: &opensandbox.TransportConfig{
			MaxIdleConns:        16,
			MaxIdleConnsPerHost: 8,
			IdleConnTimeout:     30 * time.Second,
			TLSHandshakeTimeout: 10 * time.Second,
			DialTimeout:         10 * time.Second,
			KeepAlive:           30 * time.Second,
		},
	}
	if t.conn.APIKeyEnv != "" {
		val, ok := os.LookupEnv(t.conn.APIKeyEnv)
		val = strings.TrimSpace(val)
		if !ok || val == "" {
			return opensandbox.ConnectionConfig{}, fmt.Errorf("sandbox_exec: environment variable %q is unset or empty", t.conn.APIKeyEnv)
		}
		cfg.APIKey = val
	} else {
		// Suppress SDK fallback to OPEN_SANDBOX_API_KEY when no apiKeyEnv is configured.
		cfg.Headers = map[string]string{"OPEN-SANDBOX-API-KEY": ""}
	}
	return cfg, nil
}

func (t *Tool) prepareUploads(ctx context.Context, rawPaths []string) ([]preparedUpload, error) {
	if len(rawPaths) == 0 {
		return nil, nil
	}
	if len(rawPaths) > maxUploadFiles {
		return nil, fmt.Errorf("sandbox_exec: upload_files count %d exceeds limit %d", len(rawPaths), maxUploadFiles)
	}

	seen := make(map[string]struct{}, len(rawPaths))
	uploads := make([]preparedUpload, 0, len(rawPaths))
	var remaining int64 = maxUploadBytes

	for _, raw := range rawPaths {
		relInput, err := validateRelativeUploadPath(raw)
		if err != nil {
			return nil, fmt.Errorf("sandbox_exec: upload_files %q: %w", raw, err)
		}
		confinedRel, err := codingtools.ConfineRelativePath(t.cwd, relInput)
		if err != nil {
			return nil, fmt.Errorf("sandbox_exec: upload_files %q: %w", raw, err)
		}
		if confinedRel == "." || hasForbiddenUploadSegment(confinedRel) {
			return nil, fmt.Errorf("sandbox_exec: upload_files %q targets a restricted workspace path", raw)
		}
		slashRel := path.Clean(filepath.ToSlash(confinedRel))
		if slashRel == "." || slashRel == ".." || strings.HasPrefix(slashRel, "../") || strings.HasPrefix(slashRel, "/") {
			return nil, fmt.Errorf("sandbox_exec: upload_files %q escapes workspace", raw)
		}
		if _, dup := seen[slashRel]; dup {
			return nil, fmt.Errorf("sandbox_exec: duplicate upload_files entry %q", slashRel)
		}
		seen[slashRel] = struct{}{}

		data, err := t.readBoundedRegularFile(ctx, confinedRel, remaining)
		if err != nil {
			return nil, fmt.Errorf("sandbox_exec: upload_files %q: %w", raw, err)
		}
		remaining -= int64(len(data))

		remotePath := remoteWorkDir + "/" + slashRel
		uploads = append(uploads, preparedUpload{
			remotePath: remotePath,
			remoteDir:  path.Dir(remotePath),
			fileName:   path.Base(remotePath),
			data:       data,
		})
	}
	return uploads, nil
}

func (t *Tool) readBoundedRegularFile(ctx context.Context, confinedRel string, remaining int64) ([]byte, error) {
	f, resolvedAbs, err := t.uploadBackend.OpenRead(ctx, confinedRel)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	relAfterOpen, err := filepath.Rel(t.cwd, resolvedAbs)
	if err != nil || relAfterOpen == "." || relAfterOpen == ".." || strings.HasPrefix(relAfterOpen, ".."+string(filepath.Separator)) || filepath.IsAbs(relAfterOpen) || hasForbiddenUploadSegment(relAfterOpen) {
		return nil, errors.New("resolved path escapes restricted upload boundary")
	}

	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("only regular files can be uploaded")
	}
	if err := checkNotHardLinked(info); err != nil {
		return nil, err
	}
	if info.Size() > remaining {
		return nil, fmt.Errorf("exceeds total upload size budget (%d bytes)", maxUploadBytes)
	}
	data, err := io.ReadAll(io.LimitReader(f, remaining+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > remaining {
		return nil, fmt.Errorf("exceeds total upload size budget (%d bytes)", maxUploadBytes)
	}
	return data, nil
}

func validateRelativeUploadPath(raw string) (string, error) {
	if raw == "" || strings.TrimSpace(raw) == "" {
		return "", errors.New("path must not be empty")
	}
	if strings.ContainsRune(raw, '\x00') {
		return "", errors.New("path contains NUL byte")
	}
	if strings.HasPrefix(raw, "@") || strings.HasPrefix(raw, "~") {
		return "", errors.New("must be a workspace-relative path")
	}
	if filepath.IsAbs(raw) || strings.HasPrefix(raw, "/") || strings.HasPrefix(raw, `\`) || filepath.VolumeName(raw) != "" {
		return "", errors.New("absolute paths are not allowed")
	}
	if strings.ContainsRune(raw, '\\') {
		return "", errors.New("backslashes are not allowed in upload paths")
	}
	for _, seg := range strings.Split(raw, "/") {
		if seg == ".." {
			return "", errors.New("path traversal ('..') is not allowed")
		}
		if isForbiddenUploadSegment(seg) {
			return "", fmt.Errorf("sensitive path segment %q is blocked", seg)
		}
	}
	clean := path.Clean(raw)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") {
		return "", errors.New("must refer to a file inside the workspace")
	}
	return filepath.FromSlash(clean), nil
}

func hasForbiddenUploadSegment(rel string) bool {
	for _, seg := range strings.Split(filepath.ToSlash(rel), "/") {
		if isForbiddenUploadSegment(seg) {
			return true
		}
	}
	return false
}

func isForbiddenUploadSegment(seg string) bool {
	lower := strings.ToLower(strings.TrimSpace(seg))
	switch {
	case lower == ".dura", lower == ".git", strings.HasPrefix(lower, ".env"):
		return true
	default:
		return false
	}
}

func collectUploadDirs(uploads []preparedUpload) []string {
	seen := map[string]struct{}{remoteWorkDir: {}}
	var dirs []string
	for _, u := range uploads {
		cur := u.remoteDir
		var stack []string
		for cur != "" && cur != "/" && cur != "." {
			if _, ok := seen[cur]; ok {
				break
			}
			seen[cur] = struct{}{}
			stack = append(stack, cur)
			cur = path.Dir(cur)
		}
		for i := len(stack) - 1; i >= 0; i-- {
			dirs = append(dirs, stack[i])
		}
	}
	return dirs
}

func formatExecFailure(sandboxID, reason, output string) error {
	var b strings.Builder
	fmt.Fprintf(&b, "sandbox_exec (sandbox_id=%s): %s", sandboxID, reason)
	if output != "" {
		b.WriteString("\n\n")
		b.WriteString(output)
	}
	return errors.New(b.String())
}

type boundedOutput struct {
	mu        sync.Mutex
	maxBytes  int
	maxLines  int
	lines     []string
	total     int
	truncated bool
}

func newBoundedOutput(maxBytes, maxLines int) *boundedOutput {
	return &boundedOutput{maxBytes: maxBytes, maxLines: maxLines}
}

func (b *boundedOutput) appendLine(text string, update func(string)) {
	if update != nil && text != "" {
		update(text + "\n")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.truncated {
		return
	}
	addBytes := len(text) + 1
	if len(b.lines) >= b.maxLines || b.total+addBytes > b.maxBytes {
		remaining := b.maxBytes - b.total
		if remaining > 0 && len(b.lines) < b.maxLines && len(text) > 0 {
			if len(text) > remaining {
				text = truncateUTF8(text, remaining)
			}
			b.lines = append(b.lines, text)
			b.total += len(text)
		}
		b.truncated = true
		return
	}
	b.lines = append(b.lines, text)
	b.total += addBytes
}

func (b *boundedOutput) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := strings.Join(b.lines, "\n")
	if b.truncated {
		if s != "" {
			s += "\n"
		}
		s += "[output truncated]"
	}
	return s
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
