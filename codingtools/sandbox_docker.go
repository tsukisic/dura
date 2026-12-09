package codingtools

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
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// containerRegistry tracks creating (in-flight) and active managed containers
// so CleanupOrphanContainers never kills a container that is still being created
// or belongs to an active runner in this process.
var containerRegistry = struct {
	mu       sync.Mutex
	inFlight map[string]struct{}
	active   map[string]struct{}
}{
	inFlight: make(map[string]struct{}),
	active:   make(map[string]struct{}),
}

func markContainerInFlight(name string) {
	containerRegistry.mu.Lock()
	containerRegistry.inFlight[name] = struct{}{}
	containerRegistry.mu.Unlock()
}

func promoteContainerActive(name string) {
	containerRegistry.mu.Lock()
	delete(containerRegistry.inFlight, name)
	containerRegistry.active[name] = struct{}{}
	containerRegistry.mu.Unlock()
}

func unmarkContainer(name string) {
	containerRegistry.mu.Lock()
	delete(containerRegistry.inFlight, name)
	delete(containerRegistry.active, name)
	containerRegistry.mu.Unlock()
}

func isContainerTracked(name string) bool {
	containerRegistry.mu.Lock()
	defer containerRegistry.mu.Unlock()
	if _, ok := containerRegistry.inFlight[name]; ok {
		return true
	}
	_, ok := containerRegistry.active[name]
	return ok
}

// DockerRunnerOptions configures a session-scoped Docker container sandbox.
type DockerRunnerOptions struct {
	Image      string
	InstanceID string
	SessionID  string
	PID        int
	DockerBin  string
	// ExecCmd optionally overrides exec.Command for deterministic unit testing.
	ExecCmd func(name string, args ...string) *exec.Cmd
	// Stat optionally overrides os.Lstat for mount validation tests.
	Stat func(string) (os.FileInfo, error)
	// TestHookBeforeDockerRun is an optional synchronization hook invoked after
	// registering detName in inFlightContainers and right before `docker run -d`.
	TestHookBeforeDockerRun func(detName string)
}

// DockerSandboxRunner manages one lazy, session-scoped hardened Docker container
// with immutable image digest pinning, post-return descendant reaping, and
// fail-closed cancel/close teardown.
type DockerSandboxRunner struct {
	policy     NormalizedSandboxPolicy
	instanceID string
	sessionID  string
	pid        int
	dockerBin  string
	execCmd    func(name string, args ...string) *exec.Cmd
	lstat      func(string) (os.FileInfo, error)
	beforeRun  func(detName string)

	mu         sync.Mutex
	cid        string
	detName    string
	gen        int
	closed     bool
	basePrefix string
}

// NewDockerSandboxRunner validates the Docker image (pinning mutable tags to
// immutable sha256 digests) and validates all workspace mounts upfront before
// returning. No host files or directories are ever created by Docker mounts.
func NewDockerSandboxRunner(ctx context.Context, policy NormalizedSandboxPolicy, opts DockerRunnerOptions) (*DockerSandboxRunner, error) {
	image := strings.TrimSpace(opts.Image)
	if image == "" {
		image = strings.TrimSpace(policy.DockerImageRef)
	}
	if image == "" {
		return nil, fmt.Errorf("%w: docker sandbox requires a container image (--sandbox-image)", ErrSandboxUnavailable)
	}
	dockerBin := strings.TrimSpace(opts.DockerBin)
	if dockerBin == "" {
		dockerBin = "docker"
	}
	execFn := opts.ExecCmd
	if execFn == nil {
		if _, err := exec.LookPath(dockerBin); err != nil {
			return nil, fmt.Errorf("%w: %s not found on PATH: %w", ErrSandboxUnavailable, dockerBin, err)
		}
		execFn = exec.Command
	}
	lstat := opts.Stat
	if lstat == nil {
		lstat = os.Lstat
	}
	pid := opts.PID
	if pid <= 0 {
		pid = os.Getpid()
	}
	instanceID := strings.TrimSpace(opts.InstanceID)
	if instanceID == "" {
		instanceID = fmt.Sprintf("inst-%d-%s", pid, rand.Text()[:6])
	}
	sessionID := strings.TrimSpace(opts.SessionID)
	if sessionID == "" {
		sessionID = "sess-" + rand.Text()[:8]
	}

	// Pin mutable image tag to immutable digest before creating any container.
	digest, err := resolveDockerImageDigest(ctx, execFn, dockerBin, image)
	if err != nil {
		return nil, fmt.Errorf("%w: inspect docker image %q: %w", ErrSandboxUnavailable, image, err)
	}
	policy.DockerImageRef = digest

	sum := sha256.Sum256([]byte(instanceID + "\x00" + sessionID + "\x00" + policy.PolicyHash()))
	basePrefix := "dura-sbx-" + hex.EncodeToString(sum[:6])

	// Validate mount arguments upfront (fail-closed with 0 host mutations).
	if _, err := buildDockerRunArgs(policy, basePrefix+"-0", instanceID, sessionID, pid, lstat); err != nil {
		return nil, err
	}

	return &DockerSandboxRunner{
		policy:     policy,
		instanceID: instanceID,
		sessionID:  sessionID,
		pid:        pid,
		dockerBin:  dockerBin,
		execCmd:    execFn,
		lstat:      lstat,
		beforeRun:  opts.TestHookBeforeDockerRun,
		basePrefix: basePrefix,
	}, nil
}

func resolveDockerImageDigest(
	ctx context.Context,
	execFn func(name string, args ...string) *exec.Cmd,
	dockerBin, image string,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	inspectCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := execFn(dockerBin, "image", "inspect", "--format", "{{.Id}}", image)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := runSimpleCmd(inspectCtx, cmd); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return "", fmt.Errorf("%s: %w", msg, err)
		}
		return "", err
	}
	digest := strings.TrimSpace(stdout.String())
	if digest == "" {
		return "", errors.New("empty image digest returned by docker image inspect")
	}
	return digest, nil
}

func runSimpleCmd(ctx context.Context, cmd *exec.Cmd) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	setProcessGroup(cmd)
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil && ctx.Err() != nil {
			return fmt.Errorf("%w: %w", ctx.Err(), err)
		}
		return err
	case <-ctx.Done():
		killProcessGroup(cmd.Process)
		<-done //nolint:errcheck // best-effort drain after killing process group on context cancellation
		return ctx.Err()
	}
}

func (r *DockerSandboxRunner) Kind() string { return "docker" }

// Policy returns the normalized policy with the resolved immutable DockerImageRef.
func (r *DockerSandboxRunner) Policy() NormalizedSandboxPolicy { return r.policy }

// ContainerID returns the currently active container ID (empty if not yet started or destroyed).
func (r *DockerSandboxRunner) ContainerID() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cid
}

// buildDockerRunArgs produces the exact hardened `docker run -d ...` CLI args.
// Missing host paths inside policy.Root are NEVER passed to `-v` (which would
// auto-create host directories); StrictMissingDenyWrite fails closed instead.
func buildDockerRunArgs(
	policy NormalizedSandboxPolicy,
	detName, instanceID, sessionID string,
	pid int,
	lstat func(string) (os.FileInfo, error),
) ([]string, error) {
	if lstat == nil {
		lstat = os.Lstat
	}
	if strings.TrimSpace(policy.DockerImageRef) == "" {
		return nil, fmt.Errorf("%w: missing immutable DockerImageRef", ErrSandboxUnavailable)
	}

	args := []string{
		"run", "-d",
		"--init",
		"--name", detName,
		"--read-only",
		"--tmpfs", "/tmp:rw,nosuid,size=512m",
		"--cap-drop=ALL",
		"--security-opt=no-new-privileges:true",
		"--pids-limit=256",
		"--memory=2g",
		"--cpus=2",
	}
	if !policy.AllowNetwork {
		args = append(args, "--network=none")
	}
	args = append(args,
		"-e", "HOME=/tmp",
		"-e", "GOCACHE=/tmp/gocache",
		"-v", policy.Root+":/workspace:rw",
	)

	// Mount additional read-only roots at their canonical host paths.
	var mountedReadable []string
	for _, r := range policy.ReadableRoots {
		if r == policy.Root || isWithinResolvedRoot(policy.Root, r) {
			continue
		}
		info, err := lstat(r)
		if err != nil || !info.IsDir() {
			continue
		}
		args = append(args, "-v", r+":"+r+":ro")
		mountedReadable = append(mountedReadable, r)
	}

	hideSet := make(map[string]struct{}, len(policy.DenyRead)+len(policy.ProtectedPaths))
	var hidePaths []string
	var readableHidePaths []string
	for _, list := range [][]string{policy.DenyRead, policy.ProtectedPaths} {
		for _, p := range list {
			if isWithinResolvedRoot(policy.Root, p) {
				if _, ok := hideSet[p]; !ok {
					hideSet[p] = struct{}{}
					hidePaths = append(hidePaths, p)
				}
				continue
			}
			if _, underReadable := matchesAnyRule(mountedReadable, p); underReadable {
				if _, ok := hideSet[p]; !ok {
					hideSet[p] = struct{}{}
					readableHidePaths = append(readableHidePaths, p)
				}
			}
		}
	}
	sortByPathDepth(hidePaths)
	sortByPathDepth(readableHidePaths)

	strictROSet := make(map[string]struct{}, len(policy.DenyWrite))
	var roPaths []string
	for _, p := range policy.DenyWrite {
		if !isWithinResolvedRoot(policy.Root, p) {
			continue
		}
		if _, hidden := hideSet[p]; hidden {
			continue
		}
		strictROSet[p] = struct{}{}
		roPaths = append(roPaths, p)
	}
	sortByPathDepth(roPaths)

	var optROPaths []string
	for _, p := range policy.OptionalDenyWrite {
		if !isWithinResolvedRoot(policy.Root, p) {
			continue
		}
		if _, hidden := hideSet[p]; hidden {
			continue
		}
		if _, strict := strictROSet[p]; strict {
			continue
		}
		optROPaths = append(optROPaths, p)
	}
	sortByPathDepth(optROPaths)

	containerDest := func(p string) (string, error) {
		rel, err := filepath.Rel(policy.Root, p)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return "", fmt.Errorf("path %q outside workspace root", p)
		}
		if rel == "." {
			return "", fmt.Errorf("%w: cannot overlay entire workspace root %q", ErrSandboxPolicyUnenforceable, p)
		}
		return "/workspace/" + filepath.ToSlash(rel), nil
	}

	// 1. Workspace-internal strict DenyWrite: existing file/dir -> -v <p>:/workspace/<rel>:ro.
	for _, p := range roPaths {
		dest, err := containerDest(p)
		if err != nil {
			return nil, err
		}
		_, err = lstat(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				if policy.StrictMissingDenyWrite {
					return nil, fmt.Errorf("%w: missing DenyWrite host path %q cannot be bind-mounted in Docker without creating host path", ErrSandboxPolicyUnenforceable, p)
				}
				continue
			}
			return nil, fmt.Errorf("codingtools: lstat DenyWrite %q: %w", p, err)
		}
		args = append(args, "-v", p+":"+dest+":ro")
	}

	// 1b. Workspace-internal OptionalDenyWrite (default .env/.dura/.git/hooks):
	//     ro-bind when present, skip ONLY on ENOENT (never creating host placeholders).
	for _, p := range optROPaths {
		dest, err := containerDest(p)
		if err != nil {
			return nil, err
		}
		_, err = lstat(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("codingtools: lstat OptionalDenyWrite %q: %w", p, err)
		}
		args = append(args, "-v", p+":"+dest+":ro")
	}

	// 2. Workspace-internal DenyRead + ProtectedPaths:
	//    existing dir  -> --mount type=tmpfs,destination=/workspace/<rel>,readonly,tmpfs-size=0
	//    existing file -> -v /dev/null:/workspace/<rel>:ro
	for _, p := range hidePaths {
		dest, err := containerDest(p)
		if err != nil {
			return nil, err
		}
		info, err := lstat(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				if policy.StrictMissingDenyWrite {
					return nil, fmt.Errorf("%w: missing protected/deny-read host path %q cannot be mounted in Docker without creating host path", ErrSandboxPolicyUnenforceable, p)
				}
				continue
			}
			return nil, fmt.Errorf("codingtools: lstat protected/deny-read %q: %w", p, err)
		}
		if info.IsDir() {
			args = append(args, "--mount", fmt.Sprintf("type=tmpfs,destination=%s,readonly,tmpfs-size=0", dest))
		} else {
			args = append(args, "-v", "/dev/null:"+dest+":ro")
		}
	}

	// 2b. Overlay any DenyRead/ProtectedPaths residing inside mounted ReadableRoots.
	for _, p := range readableHidePaths {
		info, err := lstat(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("codingtools: lstat readable-root deny %q: %w", p, err)
		}
		if info.IsDir() {
			args = append(args, "--mount", fmt.Sprintf("type=tmpfs,destination=%s,readonly,tmpfs-size=0", p))
		} else {
			args = append(args, "-v", "/dev/null:"+p+":ro")
		}
	}

	host, pidNS := currentProcessScope()
	args = append(args,
		"--label", "dura.managed=true",
		"--label", "dura.instance="+instanceID,
		"--label", "dura.pid="+strconv.Itoa(pid),
		"--label", "dura.session="+sessionID,
		"--label", "dura.host="+host,
		"--label", "dura.pidns="+pidNS,
		policy.DockerImageRef,
		"sleep", "infinity",
	)
	return args, nil
}

func (r *DockerSandboxRunner) mapHostCWDToContainer(cwd string) (string, error) {
	if strings.TrimSpace(cwd) == "" {
		return "/workspace", nil
	}
	rel, err := ConfineRelativePath(r.policy.Root, cwd)
	if err != nil {
		return "", err
	}
	if rel == "." {
		return "/workspace", nil
	}
	return "/workspace/" + filepath.ToSlash(rel), nil
}

func (r *DockerSandboxRunner) ensureContainerLocked(ctx context.Context) (string, string, error) {
	if r.closed {
		return "", "", errors.New("codingtools: docker sandbox runner is closed")
	}
	if r.cid != "" {
		return r.cid, r.detName, nil
	}
	detName := fmt.Sprintf("%s-%d", r.basePrefix, r.gen)
	r.gen++

	runArgs, err := buildDockerRunArgs(r.policy, detName, r.instanceID, r.sessionID, r.pid, r.lstat)
	if err != nil {
		return "", "", err
	}

	// Register detName in inFlightContainers BEFORE invoking `docker run -d` so
	// CleanupOrphanContainers never kills a container mid-creation.
	markContainerInFlight(detName)
	if r.beforeRun != nil {
		r.beforeRun(detName)
	}

	cmd := r.execCmd(r.dockerBin, runArgs...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := runSimpleCmd(ctx, cmd); err != nil {
		unmarkContainer(detName)
		// Best-effort cleanup in case docker daemon created the container before failing/canceling.
		_ = r.forceStopContainer(detName)
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return "", "", fmt.Errorf("codingtools: docker run failed: %s: %w", msg, err)
		}
		return "", "", fmt.Errorf("codingtools: docker run failed: %w", err)
	}
	cid := strings.TrimSpace(stdout.String())
	if cid == "" {
		cid = detName
	}
	promoteContainerActive(detName)
	r.cid = cid
	r.detName = detName
	return cid, detName, nil
}

// containerDescendantReapScript terminates all processes in the container
// except PID 1 (docker-init), the primary `sleep infinity` placeholder, and
// the reap shell itself, returning exit 0 only when 0 stragglers remain.
const containerDescendantReapScript = `
set -eu
self=$$
placeholder=""
for p in /proc/[0-9]*; do
  pid="${p#/proc/}"
  [ "$pid" = "1" ] && continue
  [ "$pid" = "$self" ] && continue
  cmd=$(tr '\0' ' ' < "$p/cmdline" 2>/dev/null || true)
  case "$cmd" in
    *"sleep infinity"*)
      if [ -z "$placeholder" ]; then placeholder="$pid"; fi
      ;;
  esac
done
for pass in 1 2 3; do
  found=0
  for p in /proc/[0-9]*; do
    pid="${p#/proc/}"
    [ "$pid" = "1" ] && continue
    [ "$pid" = "$self" ] && continue
    [ -n "$placeholder" ] && [ "$pid" = "$placeholder" ] && continue
    kill -KILL "$pid" 2>/dev/null || true
    found=1
  done
  if [ "$found" -eq 0 ]; then
    exit 0
  fi
  sleep 0.05
done
for p in /proc/[0-9]*; do
  pid="${p#/proc/}"
  [ "$pid" = "1" ] && continue
  [ "$pid" = "$self" ] && continue
  [ -n "$placeholder" ] && [ "$pid" = "$placeholder" ] && continue
  exit 1
done
exit 0
`

func (r *DockerSandboxRunner) reapDescendants(cid string) error {
	reapCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := r.execCmd(r.dockerBin, "exec", cid, "/bin/sh", "-c", containerDescendantReapScript)
	return runSimpleCmd(reapCtx, cmd)
}

func (r *DockerSandboxRunner) forceStopContainer(target string) error {
	if strings.TrimSpace(target) == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = runSimpleCmd(ctx, r.execCmd(r.dockerBin, "kill", target))
	_ = runSimpleCmd(ctx, r.execCmd(r.dockerBin, "wait", target))
	err := runSimpleCmd(ctx, r.execCmd(r.dockerBin, "rm", "-f", target))
	return err
}

func (r *DockerSandboxRunner) destroyActiveLocked() error {
	target := r.cid
	if target == "" {
		target = r.detName
	}
	detName := r.detName
	r.cid = ""
	r.detName = ""
	if detName != "" {
		unmarkContainer(detName)
	}
	if target == "" {
		return nil
	}
	return r.forceStopContainer(target)
}

func (r *DockerSandboxRunner) Run(ctx context.Context, cwd, command string, timeout time.Duration, update func(string)) (CommandResult, error) {
	containerCWD, err := r.mapHostCWDToContainer(cwd)
	if err != nil {
		return CommandResult{}, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	cid, _, err := r.ensureContainerLocked(ctx)
	if err != nil {
		return CommandResult{}, err
	}

	cmd := r.execCmd(r.dockerBin, "exec", "-w", containerCWD, cid, "/bin/bash", "-c", command)
	res, runErr := runExecCmd(ctx, cmd, timeout, update)

	// On cancellation, timeout, or exec error: destroy container completely so
	// zero background writers can survive; next Run lazily creates a clean one.
	if runErr != nil || res.Interrupted != nil {
		_ = r.destroyActiveLocked()
		return res, runErr
	}

	// Normal return: reap all non-PID-1 / non-placeholder descendants before
	// returning (and before releasing any caller write lease). If reap fails or
	// cannot confirm 0 descendants, force-destroy the container immediately.
	if err := r.reapDescendants(cid); err != nil {
		_ = r.destroyActiveLocked()
	}
	return res, nil
}

// Close stops, waits for, and forcefully removes the session container,
// confirming it is completely stopped before returning.
func (r *DockerSandboxRunner) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	return r.destroyActiveLocked()
}

// ErrDockerDaemonUnavailable indicates the Docker CLI is present on PATH but
// the Docker daemon is stopped or unreachable.
var ErrDockerDaemonUnavailable = errors.New("codingtools: docker daemon unavailable")

// DockerCleanupOptions configures CleanupOrphanContainers.
type DockerCleanupOptions struct {
	DockerBin string
	ExecCmd   func(name string, args ...string) *exec.Cmd
	// IsPIDDead optionally overrides the OS ESRCH check for unit testing.
	IsPIDDead func(pid int) bool
	// Host and PIDNS optionally override the local host/PID namespace scope used
	// to verify whether a container's dura.pid belongs to the same PID namespace.
	Host  string
	PIDNS string
}

const maxValidPOSIXPID = 1<<31 - 1

func currentProcessScope() (host, pidNS string) {
	if h, err := os.Hostname(); err == nil {
		host = strings.TrimSpace(h)
	}
	if runtime.GOOS == "linux" {
		if target, err := os.Readlink("/proc/self/ns/pid"); err == nil {
			pidNS = strings.TrimSpace(target)
		}
		return host, pidNS
	}
	return host, runtime.GOOS
}

func isFullContainerID(cid string) bool {
	if len(cid) != 64 {
		return false
	}
	for i := 0; i < len(cid); i++ {
		c := cid[i]
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}

func defaultIsPIDDead(pid int) bool {
	if pid <= 0 || pid > maxValidPOSIXPID {
		return false
	}
	err := syscall.Kill(pid, 0)
	return errors.Is(err, syscall.ESRCH)
}

func isDockerDaemonUnavailable(stderr string) bool {
	lower := strings.ToLower(strings.TrimSpace(stderr))
	if lower == "" {
		return false
	}
	return strings.Contains(lower, "cannot connect to the docker daemon") ||
		strings.Contains(lower, "is the docker daemon running") ||
		strings.Contains(lower, "failed to connect to the docker api") ||
		strings.Contains(lower, "docker daemon is not running") ||
		(strings.Contains(lower, "error during connect") &&
			(strings.Contains(lower, "no such file or directory") ||
				strings.Contains(lower, "connection refused")))
}

// CleanupOrphanContainers lists managed containers (`dura.managed=true`) and
// removes only containers that are NOT in-flight/active AND either belong to
// instanceID or were owned by a dead PID (ESRCH) on the SAME host and PID
// namespace. Containers with unknown or mismatched host/pidns ownership are
// skipped fail-closed so shared/remote Docker daemons cannot reap live peers.
func CleanupOrphanContainers(ctx context.Context, instanceID string, opts DockerCleanupOptions) ([]string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dockerBin := strings.TrimSpace(opts.DockerBin)
	if dockerBin == "" {
		dockerBin = "docker"
	}
	execFn := opts.ExecCmd
	if execFn == nil {
		if _, err := exec.LookPath(dockerBin); err != nil {
			if errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist) {
				return nil, nil
			}
			return nil, fmt.Errorf("codingtools: resolve docker binary %q: %w", dockerBin, err)
		}
		execFn = exec.Command
	}
	isPIDDead := opts.IsPIDDead
	if isPIDDead == nil {
		isPIDDead = defaultIsPIDDead
	}
	curHost, curPIDNS := currentProcessScope()
	if strings.TrimSpace(opts.Host) != "" {
		curHost = strings.TrimSpace(opts.Host)
	}
	if strings.TrimSpace(opts.PIDNS) != "" {
		curPIDNS = strings.TrimSpace(opts.PIDNS)
	}

	psCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := execFn(dockerBin, "ps", "-a", "--no-trunc",
		"--filter", "label=dura.managed=true",
		"--format", `{{.ID}}	{{.Names}}	{{.Label "dura.instance"}}	{{.Label "dura.pid"}}	{{.Label "dura.host"}}	{{.Label "dura.pidns"}}`,
	)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := runSimpleCmd(psCtx, cmd); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if psCtx.Err() != nil {
			if msg != "" {
				return nil, fmt.Errorf("codingtools: list managed containers: %s: %w", msg, err)
			}
			return nil, fmt.Errorf("codingtools: list managed containers: %w", err)
		}
		if isDockerDaemonUnavailable(msg) {
			return nil, fmt.Errorf("%w: %s: %w", ErrDockerDaemonUnavailable, msg, err)
		}
		if msg != "" {
			return nil, fmt.Errorf("codingtools: list managed containers: %s: %w", msg, err)
		}
		return nil, fmt.Errorf("codingtools: list managed containers: %w", err)
	}

	var reaped []string
	var errs []error
	for _, line := range strings.Split(stdout.String(), "\n") {
		if err := ctx.Err(); err != nil {
			if !errors.Is(errors.Join(errs...), err) {
				errs = append(errs, err)
			}
			break
		}
		line = strings.TrimRight(line, "\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		if len(parts) < 6 {
			errs = append(errs, fmt.Errorf("codingtools: malformed docker ps line (got %d fields, want 6): %q", len(parts), line))
			continue
		}
		cid := strings.TrimSpace(parts[0])
		name := strings.TrimSpace(parts[1])
		cInstance := strings.TrimSpace(parts[2])
		rawPID := strings.TrimSpace(parts[3])
		cHost := strings.TrimSpace(parts[4])
		cPIDNS := strings.TrimSpace(parts[5])

		if !isFullContainerID(cid) {
			errs = append(errs, fmt.Errorf("codingtools: refusing to act on non-full container ID %q for %q", cid, name))
			continue
		}

		// Never reap containers currently creating (inFlight) or active in this process.
		if isContainerTracked(name) || isContainerTracked(cid) {
			continue
		}

		var cPID int
		if rawPID != "" {
			parsedPID, parseErr := strconv.Atoi(rawPID)
			if parseErr != nil || parsedPID <= 0 || parsedPID > maxValidPOSIXPID {
				errs = append(errs, fmt.Errorf("codingtools: invalid dura.pid label %q on container %s (%s)", rawPID, name, cid))
				continue
			}
			cPID = parsedPID
		}

		shouldReap := false
		if instanceID != "" && cInstance == instanceID {
			shouldReap = true
		} else if cPID > 0 && curHost != "" && curPIDNS != "" && cHost == curHost && cPIDNS == curPIDNS && isPIDDead(cPID) {
			shouldReap = true
		}
		if !shouldReap {
			continue
		}

		stopCtx, stopCancel := context.WithTimeout(ctx, 10*time.Second)
		_ = runSimpleCmd(stopCtx, execFn(dockerBin, "kill", cid))
		_ = runSimpleCmd(stopCtx, execFn(dockerBin, "wait", cid))
		rmCmd := execFn(dockerBin, "rm", "-f", cid)
		var rmStderr bytes.Buffer
		rmCmd.Stderr = &rmStderr
		rmErr := runSimpleCmd(stopCtx, rmCmd)
		stopCancel()
		if rmErr != nil {
			msg := strings.TrimSpace(rmStderr.String())
			if msg != "" {
				errs = append(errs, fmt.Errorf("codingtools: remove orphan container %s (%s): %s: %w", name, cid, msg, rmErr))
			} else {
				errs = append(errs, fmt.Errorf("codingtools: remove orphan container %s (%s): %w", name, cid, rmErr))
			}
		} else {
			reaped = append(reaped, name)
		}
	}
	return reaped, errors.Join(errs...)
}
