package sandbox

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/durable"
)

// DockerEvent reports one ephemeral container execution for optional observability.
type DockerEvent struct {
	TraceID       string
	AgentID       string
	ParentAgentID string
	ToolCallID    string
	IntentID      string
	ContainerName string
	Image         string
	NetworkNone   bool
	ExitCode      int
	Elapsed       time.Duration
	KillReason    string
}

// DockerConfig configures an ephemeral container execution backend.
type DockerConfig struct {
	Workspace    *WorkspaceHandle
	Image        string
	CPUs         string
	Memory       string
	PidsLimit    int
	AllowNetwork bool
	OnEvent      func(DockerEvent)
	// ExecDocker overrides the docker CLI invocation in unit tests.
	ExecDocker func(ctx context.Context, args []string) (stdout, stderr string, exitCode int, err error)
}

// DockerBackend implements codingtools.Backend with ephemeral per-call containers.
type DockerBackend struct {
	cfg DockerConfig
}

var _ codingtools.Backend = (*DockerBackend)(nil)

// NewDockerBackend validates cfg and constructs a DockerBackend.
func NewDockerBackend(cfg DockerConfig) (*DockerBackend, error) {
	if cfg.Workspace == nil {
		return nil, errors.New("sandbox: Workspace is required")
	}
	if strings.TrimSpace(cfg.Image) == "" {
		return nil, errors.New("sandbox: Image is required")
	}
	if cfg.CPUs == "" {
		cfg.CPUs = "1"
	}
	if cfg.Memory == "" {
		cfg.Memory = "512m"
	}
	if cfg.PidsLimit <= 0 {
		cfg.PidsLimit = 128
	}
	return &DockerBackend{cfg: cfg}, nil
}

// ContainerName deterministically derives a valid Docker container name from intentID.
func ContainerName(intentID string) string {
	sum := sha256.Sum256([]byte(intentID))
	return "gopi-sbx-" + hex.EncodeToString(sum[:8])
}

// ContainedEligible reports whether the four Contained evidences hold for new calls.
func (b *DockerBackend) ContainedEligible() bool {
	return !b.cfg.AllowNetwork && b.cfg.Workspace.IsPrivate() && !b.cfg.Workspace.ReadOnly() && !b.cfg.Workspace.IsFrozen()
}

func (b *DockerBackend) Root() string {
	dir, err := b.cfg.Workspace.WorkDir()
	if err != nil {
		return ""
	}
	return dir
}

func (b *DockerBackend) ReadOnly() bool { return b.cfg.Workspace.ReadOnly() }

func (b *DockerBackend) Version() string {
	net := "net-none"
	if b.cfg.AllowNetwork {
		net = "net-open"
	}
	mode := "rw"
	if b.ReadOnly() {
		mode = "ro"
	}
	return fmt.Sprintf("2/docker/%s/%s/%s/%s", b.cfg.Image, net, mode, b.cfg.Workspace.StateDir())
}

func (b *DockerBackend) hostFS() (*codingtools.RestrictedHostBackend, error) {
	if b.cfg.Workspace.IsFrozen() {
		return nil, fmt.Errorf("%w: %s", ErrWorkspaceFrozen, b.cfg.Workspace.FreezeReason())
	}
	dir, err := b.cfg.Workspace.WorkDir()
	if err != nil {
		return nil, err
	}
	return codingtools.NewRestrictedHostBackend(dir, b.ReadOnly())
}

func (b *DockerBackend) ReadFile(ctx context.Context, relPath string) ([]byte, error) {
	fsBackend, err := b.hostFS()
	if err != nil {
		return nil, err
	}
	return fsBackend.ReadFile(ctx, relPath)
}

func (b *DockerBackend) WriteFile(ctx context.Context, relPath string, data []byte) error {
	fsBackend, err := b.hostFS()
	if err != nil {
		return err
	}
	return fsBackend.WriteFile(ctx, relPath, data)
}

func (b *DockerBackend) Stat(ctx context.Context, relPath string) (os.FileInfo, error) {
	fsBackend, err := b.hostFS()
	if err != nil {
		return nil, err
	}
	return fsBackend.Stat(ctx, relPath)
}

func (b *DockerBackend) ReadDir(ctx context.Context, relPath string) ([]os.DirEntry, error) {
	fsBackend, err := b.hostFS()
	if err != nil {
		return nil, err
	}
	return fsBackend.ReadDir(ctx, relPath)
}

func (b *DockerBackend) RunCommand(ctx context.Context, command string, timeout time.Duration, update func(string)) (codingtools.CommandResult, error) {
	if b.ReadOnly() {
		return codingtools.CommandResult{}, errors.New("sandbox: workspace is read-only")
	}
	if b.cfg.Workspace.IsFrozen() {
		return codingtools.CommandResult{}, fmt.Errorf("%w: %s", ErrWorkspaceFrozen, b.cfg.Workspace.FreezeReason())
	}
	workDir, err := b.cfg.Workspace.WorkDir()
	if err != nil {
		return codingtools.CommandResult{}, err
	}
	id := agent.IdentityFromContext(ctx)
	intentID := id.IntentID
	if intentID == "" {
		if intent, ok := durable.ToolIntentFromContext(ctx); ok {
			intentID = intent.ID
		} else {
			intentID = rand.Text()
		}
	}
	cname := ContainerName(intentID)

	args := []string{
		"run", "--rm",
		"--name", cname,
		"--read-only",
		"--cap-drop=ALL",
		"--cpus", b.cfg.CPUs,
		"--memory", b.cfg.Memory,
		"--pids-limit", strconv.Itoa(b.cfg.PidsLimit),
		"--tmpfs", "/tmp:rw,noexec,nosuid,size=64m",
		"-v", workDir + ":/work:rw",
		"-w", "/work",
	}
	if !b.cfg.AllowNetwork {
		args = append(args, "--network=none")
	}
	args = append(args, b.cfg.Image, "sh", "-c", command)

	runCtx := ctx
	var cancel context.CancelFunc
	timeoutErr := errors.New("sandbox command timeout")
	if timeout > 0 {
		runCtx, cancel = context.WithTimeoutCause(ctx, timeout, timeoutErr)
		defer cancel()
	}

	started := time.Now()
	stdout, stderr, code, execErr := b.runDocker(runCtx, args)
	elapsed := time.Since(started)

	combined := stdout
	if stderr != "" {
		if combined != "" && !strings.HasSuffix(combined, "\n") {
			combined += "\n"
		}
		combined += stderr
	}
	if update != nil && combined != "" {
		update(combined)
	}

	res := codingtools.CommandResult{
		Output:   combined,
		ExitCode: code,
		Elapsed:  elapsed,
	}
	killReason := ""
	if runCtx.Err() != nil {
		// Actively kill the container so no orphan writer continues after cancel/timeout.
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = b.EnsureStopped(stopCtx, intentID)
		stopCancel()
		res.Interrupted = runCtx.Err()
		if errors.Is(context.Cause(runCtx), timeoutErr) {
			res.TimedOut = true
			killReason = "timeout"
		} else {
			res.Canceled = true
			killReason = "canceled"
		}
	} else if execErr != nil && code < 0 {
		return res, execErr
	}
	if b.cfg.OnEvent != nil {
		b.cfg.OnEvent(DockerEvent{
			TraceID:       id.TraceID,
			AgentID:       id.AgentID,
			ParentAgentID: id.ParentAgentID,
			ToolCallID:    id.ToolCallID,
			IntentID:      intentID,
			ContainerName: cname,
			Image:         b.cfg.Image,
			NetworkNone:   !b.cfg.AllowNetwork,
			ExitCode:      code,
			Elapsed:       elapsed,
			KillReason:    killReason,
		})
	}
	return res, nil
}

// EnsureStopped confirms the container derived from intentID is no longer running.
// If Docker is unreachable or removal fails, the workspace is frozen to protect integrity.
func (b *DockerBackend) EnsureStopped(ctx context.Context, intentID string) error {
	cname := ContainerName(intentID)
	stdout, stderr, code, err := b.runDocker(ctx, []string{"inspect", "--format", "{{.State.Running}}", cname})
	if code == 0 && err == nil {
		if strings.TrimSpace(stdout) == "false" {
			_, _, _, _ = b.runDocker(ctx, []string{"rm", "-f", cname})
			return nil
		}
		// Still running: force remove and verify gone.
		if _, rmErrOut, rmCode, rmErr := b.runDocker(ctx, []string{"rm", "-f", cname}); rmErr != nil || rmCode != 0 {
			msg := fmt.Sprintf("failed to stop orphan container %s: %s", cname, strings.TrimSpace(rmErrOut))
			_ = b.cfg.Workspace.Freeze(msg)
			return fmt.Errorf("%w: %s", ErrWorkspaceFrozen, msg)
		}
		return nil
	}
	low := strings.ToLower(stderr)
	if strings.Contains(low, "no such object") || strings.Contains(low, "no such container") {
		return nil
	}
	msg := fmt.Sprintf("docker daemon unreachable verifying container %s: %s", cname, strings.TrimSpace(stderr))
	if msg == "" && err != nil {
		msg = err.Error()
	}
	_ = b.cfg.Workspace.Freeze(msg)
	return fmt.Errorf("%w: %s", ErrWorkspaceFrozen, msg)
}

func (b *DockerBackend) runDocker(ctx context.Context, args []string) (string, string, int, error) {
	if b.cfg.ExecDocker != nil {
		return b.cfg.ExecDocker(ctx, args)
	}
	cmd := exec.CommandContext(ctx, "docker", args...)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	if err == nil {
		return outBuf.String(), errBuf.String(), 0, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return outBuf.String(), errBuf.String(), exitErr.ExitCode(), err
	}
	return outBuf.String(), errBuf.String(), -1, err
}
