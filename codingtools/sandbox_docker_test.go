package codingtools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestDockerHelperProcess acts as a deterministic fake `docker` CLI binary
// invoked via DockerRunnerOptions.ExecCmd.
func TestDockerHelperProcess(t *testing.T) {
	if os.Getenv("DURA_FAKE_DOCKER_HELPER") != "1" {
		return
	}
	stateDir := os.Getenv("DURA_FAKE_DOCKER_STATE")
	args := os.Args
	sep := slices.Index(args, "--")
	if sep < 0 || sep+1 >= len(args) {
		os.Exit(2)
	}
	dockerArgs := args[sep+1:]
	if len(dockerArgs) == 0 {
		os.Exit(2)
	}

	// Append invocation log for assertions.
	logLine, _ := json.Marshal(dockerArgs)
	f, err := os.OpenFile(filepath.Join(stateDir, "calls.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err == nil {
		_, _ = f.Write(append(logLine, '\n'))
		_ = f.Close()
	}

	switch dockerArgs[0] {
	case "image":
		// docker image inspect --format {{.Id}} <image>
		if len(dockerArgs) >= 5 && dockerArgs[1] == "inspect" {
			digest := os.Getenv("DURA_FAKE_DOCKER_DIGEST")
			if digest == "" {
				digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
			}
			fmt.Println(digest)
			os.Exit(0)
		}
		os.Exit(1)

	case "run":
		// Emit deterministic unique container ID per launch.
		counterFile := filepath.Join(stateDir, "run_count")
		raw, _ := os.ReadFile(counterFile)
		n, _ := strconv.Atoi(strings.TrimSpace(string(raw)))
		n++
		_ = os.WriteFile(counterFile, []byte(strconv.Itoa(n)), 0o600)
		fmt.Printf("fake-cid-%d\n", n)
		os.Exit(0)

	case "exec":
		// Case 1: post-return descendant reap call: docker exec <cid> /bin/sh -c <reapScript>
		if len(dockerArgs) >= 5 && dockerArgs[2] == "/bin/sh" && dockerArgs[3] == "-c" {
			if os.Getenv("DURA_FAKE_DOCKER_REAP_FAIL") == "1" {
				fmt.Fprintln(os.Stderr, "simulated reap failure")
				os.Exit(1)
			}
			killTrackedFakeChildren(stateDir)
			os.Exit(0)
		}
		// Case 2: normal command: docker exec -w <containerCWD> <cid> /bin/bash -c <command>
		if len(dockerArgs) >= 7 && dockerArgs[1] == "-w" && dockerArgs[4] == "/bin/bash" {
			hostRoot := os.Getenv("DURA_FAKE_DOCKER_HOST_ROOT")
			containerCWD := dockerArgs[2]
			command := dockerArgs[6]
			workDir := hostRoot
			if containerCWD != "/workspace" && strings.HasPrefix(containerCWD, "/workspace/") {
				workDir = filepath.Join(hostRoot, filepath.FromSlash(strings.TrimPrefix(containerCWD, "/workspace/")))
			}
			// Run inside a dedicated process group and record its PGID so reap/kill terminates
			// all background descendants just like container PID-namespace reaping!
			cmd := exec.Command("/bin/bash", "-c", command)
			cmd.Dir = workDir
			cmd.Stdout = os.Stdout
			cmd.Stderr = os.Stderr
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			if err := cmd.Start(); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			pgidFile := filepath.Join(stateDir, "pgids.txt")
			pf, err := os.OpenFile(pgidFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
			if err == nil {
				_, _ = fmt.Fprintf(pf, "%d\n", cmd.Process.Pid)
				_ = pf.Close()
			}
			if err := cmd.Wait(); err != nil {
				var ee *exec.ExitError
				if errors.As(err, &ee) {
					os.Exit(ee.ExitCode())
				}
				os.Exit(1)
			}
			os.Exit(0)
		}
		os.Exit(1)

	case "kill", "wait", "rm":
		killTrackedFakeChildren(stateDir)
		os.Exit(0)

	case "ps":
		psOut, _ := os.ReadFile(filepath.Join(stateDir, "ps.txt"))
		fmt.Print(string(psOut))
		os.Exit(0)

	default:
		os.Exit(1)
	}
}

func killTrackedFakeChildren(stateDir string) {
	pgidFile := filepath.Join(stateDir, "pgids.txt")
	raw, err := os.ReadFile(pgidFile)
	if err != nil {
		return
	}
	for _, line := range strings.Split(string(raw), "\n") {
		pid, err := strconv.Atoi(strings.TrimSpace(line))
		if err == nil && pid > 0 {
			_ = syscall.Kill(-pid, syscall.SIGKILL)
		}
	}
	_ = os.Remove(pgidFile)
}

func fakeDockerExecFn(t *testing.T, stateDir, hostRoot, digest string, extraEnv ...string) func(string, ...string) *exec.Cmd {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return func(_ string, args ...string) *exec.Cmd {
		cmdArgs := append([]string{"-test.run=^TestDockerHelperProcess$", "--"}, args...)
		cmd := exec.Command(exe, cmdArgs...)
		env := append(os.Environ(),
			"DURA_FAKE_DOCKER_HELPER=1",
			"DURA_FAKE_DOCKER_STATE="+stateDir,
			"DURA_FAKE_DOCKER_HOST_ROOT="+hostRoot,
			"DURA_FAKE_DOCKER_DIGEST="+digest,
		)
		env = append(env, extraEnv...)
		cmd.Env = env
		return cmd
	}
}

func readFakeDockerCalls(t *testing.T, stateDir string) [][]string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(stateDir, "calls.jsonl"))
	if err != nil {
		return nil
	}
	var calls [][]string
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if line == "" {
			continue
		}
		var args []string
		if err := json.Unmarshal([]byte(line), &args); err != nil {
			t.Fatal(err)
		}
		calls = append(calls, args)
	}
	return calls
}

func TestDockerSandboxScenarioAAndFullLifecycle(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping slow subprocess/e2e test in -short mode")
	}
	ctx := context.Background()
	root := t.TempDir()
	canonRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	stateDir := t.TempDir()
	const immutableDigest = "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890"
	execFn := fakeDockerExecFn(t, stateDir, canonRoot, immutableDigest)

	// Scenario A: Missing .env inside writable root + StrictMissingDenyWrite: true
	// MUST fail closed with ErrSandboxPolicyUnenforceable with 0 host mutations and 0 docker run calls!
	policyA := DefaultSandboxPolicy(canonRoot)
	policyA.DockerImageRef = "golang:1.27-alpine"
	normA, err := NormalizeSandboxPolicy(policyA)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewDockerSandboxRunner(ctx, normA, DockerRunnerOptions{
		Image:      "golang:1.27-alpine",
		InstanceID: "inst-a",
		SessionID:  "sess-a",
		ExecCmd:    execFn,
	}); !errors.Is(err, ErrSandboxPolicyUnenforceable) {
		t.Fatalf("Scenario A: expected ErrSandboxPolicyUnenforceable, got %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(canonRoot, ".env")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("Scenario A mutated host workspace: %v", statErr)
	}
	for _, call := range readFakeDockerCalls(t, stateDir) {
		if len(call) > 0 && call[0] == "run" {
			t.Fatalf("Scenario A must not invoke docker run: %v", call)
		}
	}

	// Scenario B + Full Lifecycle: create expressible workspace targets + subdir.
	stateDirB := t.TempDir()
	execFnB := fakeDockerExecFn(t, stateDirB, canonRoot, immutableDigest)
	if err := os.MkdirAll(filepath.Join(canonRoot, ".git", "hooks"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(canonRoot, ".dura"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(canonRoot, ".env"), []byte("K=V\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(canonRoot, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	protDir := filepath.Join(canonRoot, "prot_dir")
	protFile := filepath.Join(canonRoot, "prot_file")
	if err := os.MkdirAll(protDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(protFile, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}

	policyB := SandboxPolicy{
		Root:                   canonRoot,
		WritableRoots:          []string{canonRoot, os.TempDir()},
		DenyWrite:              []string{filepath.Join(canonRoot, ".env"), filepath.Join(canonRoot, ".dura"), filepath.Join(canonRoot, ".git", "hooks")},
		ProtectedPaths:         []string{protDir, protFile},
		AllowNetwork:           false,
		StrictMissingDenyWrite: true,
		DockerImageRef:         "golang:1.27-alpine",
	}
	normB, err := NormalizeSandboxPolicy(policyB)
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewDockerSandboxRunner(ctx, normB, DockerRunnerOptions{
		Image:      "golang:1.27-alpine",
		InstanceID: "inst-b",
		SessionID:  "sess-b",
		PID:        os.Getpid(),
		ExecCmd:    execFnB,
	})
	if err != nil {
		t.Fatalf("NewDockerSandboxRunner: %v", err)
	}

	// Immutable digest pinned into Policy() and backend Version().
	if runner.Policy().DockerImageRef != immutableDigest {
		t.Fatalf("DockerImageRef = %q, want %q", runner.Policy().DockerImageRef, immutableDigest)
	}
	backend, err := NewRestrictedHostBackendWithSandbox(canonRoot, false, runner, policyB)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(backend.Version(), runner.Policy().PolicyHash()) {
		t.Fatalf("backend Version %q missing immutable-digest PolicyHash %q", backend.Version(), runner.Policy().PolicyHash())
	}

	// 1. Subdir CWD mapping + normal return with background descendant writer reaped!
	//    `sleep 2 && echo leaked > leak &` closes stdout/stderr so bash returns immediately,
	//    then post-return reap must kill the background writer so `leak` NEVER appears
	//    (2s margin ensures determinism even when the fake docker binary starts under -race).
	res, err := runner.Run(ctx, filepath.Join(canonRoot, "sub"), `(sleep 2 && echo leaked > leak) >/dev/null 2>&1 & echo done`, 5*time.Second, nil)
	if err != nil || res.ExitCode != 0 || !strings.Contains(res.Output, "done") {
		t.Fatalf("Run with background child: res=%+v err=%v", res, err)
	}
	time.Sleep(2200 * time.Millisecond)
	if _, statErr := os.Stat(filepath.Join(canonRoot, "sub", "leak")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("background descendant writer was NOT reaped before return (leak file exists!)")
	}
	firstCID := runner.ContainerID()
	if firstCID != "fake-cid-1" {
		t.Fatalf("first ContainerID = %q, want fake-cid-1", firstCID)
	}

	// Verify exact docker run flags & mounts & /workspace/sub mapping.
	calls := readFakeDockerCalls(t, stateDirB)
	var runCall, execCall []string
	for _, c := range calls {
		if len(c) > 0 && c[0] == "run" && runCall == nil {
			runCall = c
		}
		if len(c) > 3 && c[0] == "exec" && c[1] == "-w" && execCall == nil {
			execCall = c
		}
	}
	if runCall == nil {
		t.Fatal("missing docker run call")
	}
	runJoined := strings.Join(runCall, " ")
	for _, want := range []string{
		"--init",
		"--read-only",
		"--tmpfs /tmp:rw,nosuid,size=512m",
		"--cap-drop=ALL",
		"--security-opt=no-new-privileges:true",
		"--pids-limit=256",
		"--memory=2g",
		"--cpus=2",
		"--network=none",
		"-v " + canonRoot + ":/workspace:rw",
		"-v " + filepath.Join(canonRoot, ".env") + ":/workspace/.env:ro",
		"--mount type=tmpfs,destination=/workspace/prot_dir,readonly,tmpfs-size=0",
		"-v /dev/null:/workspace/prot_file:ro",
		"--label dura.managed=true",
		"--label dura.instance=inst-b",
		"--label dura.session=sess-b",
		immutableDigest,
		"sleep infinity",
	} {
		if !strings.Contains(runJoined, want) {
			t.Errorf("docker run missing %q\nfull: %s", want, runJoined)
		}
	}
	if execCall == nil || execCall[2] != "/workspace/sub" {
		t.Fatalf("expected docker exec -w /workspace/sub, got %v", execCall)
	}

	// 2. Cancellation destroys container (kill + wait + rm -f), stops writers, and next Run rebuilds lazily!
	cancelCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	cRes, err := runner.Run(cancelCtx, canonRoot, `(sleep 2 && echo x > canceled_leak) >/dev/null 2>&1; sleep 5`, 0, nil)
	if err != nil || cRes.Interrupted == nil {
		t.Fatalf("expected interrupted result on cancel, res=%+v err=%v", cRes, err)
	}
	if runner.ContainerID() != "" {
		t.Fatalf("container should be destroyed after cancel, cid=%q", runner.ContainerID())
	}
	time.Sleep(2200 * time.Millisecond)
	if _, statErr := os.Stat(filepath.Join(canonRoot, "canceled_leak")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatal("canceled container still wrote canceled_leak!")
	}

	// Next Run lazily creates fake-cid-2.
	res2, err := runner.Run(ctx, canonRoot, "echo rebuilt", 5*time.Second, nil)
	if err != nil || res2.ExitCode != 0 || !strings.Contains(res2.Output, "rebuilt") {
		t.Fatalf("lazy rebuild Run failed: res=%+v err=%v", res2, err)
	}
	if runner.ContainerID() != "fake-cid-2" {
		t.Fatalf("expected lazily rebuilt ContainerID fake-cid-2, got %q", runner.ContainerID())
	}

	// 3. Close executes kill + wait + rm -f confirming stopped.
	if err := runner.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	allCalls := readFakeDockerCalls(t, stateDirB)
	var sawKill, sawWait, sawRM bool
	for _, c := range allCalls {
		if len(c) >= 2 && c[len(c)-1] == "fake-cid-2" {
			switch c[0] {
			case "kill":
				sawKill = true
			case "wait":
				sawWait = true
			case "rm":
				sawRM = true
			}
		}
	}
	if !sawKill || !sawWait || !sawRM {
		t.Fatalf("Close did not execute kill+wait+rm on fake-cid-2: kill=%v wait=%v rm=%v", sawKill, sawWait, sawRM)
	}
}

func TestDockerInFlightOrphanCleanupProtection(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping slow subprocess/e2e test in -short mode")
	}
	ctx := context.Background()
	root := t.TempDir()
	canonRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	stateDir := t.TempDir()
	const digest = "sha256:9999999999999999999999999999999999999999999999999999999999999999"
	execFn := fakeDockerExecFn(t, stateDir, canonRoot, digest)

	policy := SandboxPolicy{
		Root:                   canonRoot,
		WritableRoots:          []string{canonRoot},
		StrictMissingDenyWrite: false,
		DockerImageRef:         "alpine:3",
	}
	norm, err := NormalizeSandboxPolicy(policy)
	if err != nil {
		t.Fatal(err)
	}

	var reaped []string
	var cleanupErr error
	var inFlightName string

	runner, err := NewDockerSandboxRunner(ctx, norm, DockerRunnerOptions{
		Image:      "alpine:3",
		InstanceID: "inst-live",
		SessionID:  "sess-1",
		PID:        os.Getpid(),
		ExecCmd:    execFn,
		TestHookBeforeDockerRun: func(detName string) {
			inFlightName = detName
			// Populate fake `docker ps -a` output containing:
			// 1. detName (in-flight creating!) -> MUST NOT be reaped
			// 2. stale-same-inst (same instance, not tracked) -> MUST be reaped
			// 3. dead-other-pid (other instance, dead PID 999999, same host+pidns) -> MUST be reaped
			// 4. alive-other-pid (other instance, live PID 12345, same host+pidns) -> MUST NOT be reaped
			curHost, curPIDNS := currentProcessScope()
			psLines := strings.Join([]string{
				strings.Repeat("1", 64) + "\t" + detName + "\tinst-live\t" + strconv.Itoa(os.Getpid()) + "\t" + curHost + "\t" + curPIDNS,
				strings.Repeat("2", 64) + "\tstale-same-inst\tinst-live\t" + strconv.Itoa(os.Getpid()) + "\t" + curHost + "\t" + curPIDNS,
				strings.Repeat("3", 64) + "\tdead-other-pid\tinst-old\t999999\t" + curHost + "\t" + curPIDNS,
				strings.Repeat("4", 64) + "\talive-other-pid\tinst-other\t12345\t" + curHost + "\t" + curPIDNS,
			}, "\n") + "\n"
			_ = os.WriteFile(filepath.Join(stateDir, "ps.txt"), []byte(psLines), 0o600)

			reaped, cleanupErr = CleanupOrphanContainers(ctx, "inst-live", DockerCleanupOptions{
				ExecCmd: execFn,
				IsPIDDead: func(pid int) bool {
					return pid == 999999
				},
			})
		},
	})
	if err != nil {
		t.Fatalf("NewDockerSandboxRunner: %v", err)
	}
	defer runner.Close()

	if _, err := runner.Run(ctx, canonRoot, "echo hi", 5*time.Second, nil); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if cleanupErr != nil {
		t.Fatalf("CleanupOrphanContainers error: %v", cleanupErr)
	}
	if inFlightName == "" {
		t.Fatal("TestHookBeforeDockerRun did not fire")
	}
	if slices.Contains(reaped, inFlightName) {
		t.Fatalf("CleanupOrphanContainers reaped in-flight container %q! reaped=%v", inFlightName, reaped)
	}
	if slices.Contains(reaped, "alive-other-pid") {
		t.Fatalf("CleanupOrphanContainers reaped live-PID container from other instance! reaped=%v", reaped)
	}
	if !slices.Contains(reaped, "stale-same-inst") || !slices.Contains(reaped, "dead-other-pid") {
		t.Fatalf("expected stale-same-inst and dead-other-pid to be reaped, got %v", reaped)
	}
}

func TestDockerWorkspaceWriteEmptyRepoAndReadableRoots(t *testing.T) {
	emptyRepo := t.TempDir()
	canonRepo, err := filepath.EvalSymlinks(emptyRepo)
	if err != nil {
		t.Fatal(err)
	}
	extraDir := t.TempDir()
	canonExtra, err := filepath.EvalSymlinks(extraDir)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Fresh empty repo (missing .env, .dura, .git/hooks) succeeds under WorkspaceWriteSandboxPolicy
	//    without creating host files, and mounts ReadableRoots read-only.
	policy := WorkspaceWriteSandboxPolicy(canonRepo, true, []string{canonExtra})
	policy.DockerImageRef = "sha256:deadbeef"
	norm, err := NormalizeSandboxPolicy(policy)
	if err != nil {
		t.Fatalf("NormalizeSandboxPolicy: %v", err)
	}
	args, err := buildDockerRunArgs(norm, "dura-sbx-empty-0", "inst1", "sess1", 100, os.Lstat)
	if err != nil {
		t.Fatalf("empty-repo WorkspaceWriteSandboxPolicy buildDockerRunArgs failed: %v", err)
	}
	joined := strings.Join(args, " ")
	if strings.Contains(joined, "--network=none") {
		t.Fatalf("AllowNetwork:true must not emit --network=none: %s", joined)
	}
	if !strings.Contains(joined, "-v "+canonExtra+":"+canonExtra+":ro") {
		t.Fatalf("expected -v %s:%s:ro for ReadableRoots, got: %s", canonExtra, canonExtra, joined)
	}
	for _, rel := range []string{".env", ".dura", filepath.Join(".git", "hooks")} {
		if _, statErr := os.Lstat(filepath.Join(canonRepo, rel)); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("Docker build args must never create host placeholder %q, statErr=%v", rel, statErr)
		}
	}

	// 2. Existing OptionalDenyWrite (.env) is mounted :ro.
	envFile := filepath.Join(canonRepo, ".env")
	if err := os.WriteFile(envFile, []byte("K=V\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	args2, err := buildDockerRunArgs(norm, "dura-sbx-empty-1", "inst1", "sess1", 100, os.Lstat)
	if err != nil {
		t.Fatalf("buildDockerRunArgs with .env: %v", err)
	}
	if !strings.Contains(strings.Join(args2, " "), "-v "+envFile+":/workspace/.env:ro") {
		t.Fatalf("expected existing OptionalDenyWrite .env to mount :ro: %v", args2)
	}

	// 3. Explicit missing DenyWrite and missing ProtectedPaths STILL fail closed!
	strictExplicit := WorkspaceWriteSandboxPolicy(canonRepo, false, nil)
	strictExplicit.DockerImageRef = "sha256:deadbeef"
	strictExplicit.DenyWrite = []string{filepath.Join(canonRepo, "explicit.lock")}
	normExp, err := NormalizeSandboxPolicy(strictExplicit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := buildDockerRunArgs(normExp, "dura-sbx-exp-0", "inst1", "sess1", 100, os.Lstat); !errors.Is(err, ErrSandboxPolicyUnenforceable) {
		t.Fatalf("missing explicit DenyWrite in Docker must fail closed, got %v", err)
	}

	strictProt := WorkspaceWriteSandboxPolicy(canonRepo, false, nil)
	strictProt.DockerImageRef = "sha256:deadbeef"
	strictProt.ProtectedPaths = []string{filepath.Join(canonRepo, "missing.sqlite")}
	normProt, err := NormalizeSandboxPolicy(strictProt)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := buildDockerRunArgs(normProt, "dura-sbx-prot-0", "inst1", "sess1", 100, os.Lstat); !errors.Is(err, ErrSandboxPolicyUnenforceable) {
		t.Fatalf("missing ProtectedPaths in Docker must fail closed, got %v", err)
	}
}

func TestCleanupOrphanContainersDaemonUnavailableAndCancel(t *testing.T) {
	// 1. Stopped Docker daemon stderr is classified as ErrDockerDaemonUnavailable.
	unavailableExec := func(_ string, _ ...string) *exec.Cmd {
		return exec.Command("/bin/sh", "-c", `printf '%s\n' 'Cannot connect to the Docker daemon at unix:///var/run/docker.sock. Is the docker daemon running?' >&2; exit 1`)
	}
	reaped, err := CleanupOrphanContainers(context.Background(), "", DockerCleanupOptions{
		ExecCmd: unavailableExec,
	})
	if len(reaped) != 0 {
		t.Fatalf("expected 0 reaped containers, got %v", reaped)
	}
	if !errors.Is(err, ErrDockerDaemonUnavailable) {
		t.Fatalf("expected ErrDockerDaemonUnavailable, got %v", err)
	}

	// 2. Unexpected error (e.g. permission denied) is NOT swallowed as ErrDockerDaemonUnavailable.
	permExec := func(_ string, _ ...string) *exec.Cmd {
		return exec.Command("/bin/sh", "-c", `printf '%s\n' 'permission denied while trying to connect to the Docker daemon socket' >&2; exit 1`)
	}
	_, err = CleanupOrphanContainers(context.Background(), "", DockerCleanupOptions{
		ExecCmd: permExec,
	})
	if err == nil || errors.Is(err, ErrDockerDaemonUnavailable) {
		t.Fatalf("expected unexpected non-unavailable error, got %v", err)
	}

	// 3. Pre-canceled context returns context.Canceled without invoking docker.
	called := false
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = CleanupOrphanContainers(cancelCtx, "", DockerCleanupOptions{
		ExecCmd: func(name string, args ...string) *exec.Cmd {
			called = true
			return exec.Command(name, args...)
		},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if called {
		t.Fatal("ExecCmd should not be called when ctx is already canceled")
	}

	// 4. Missing docker binary on PATH returns (nil, nil).
	reaped, err = CleanupOrphanContainers(context.Background(), "", DockerCleanupOptions{
		DockerBin: "dura-nonexistent-docker-binary-xyz",
	})
	if err != nil || len(reaped) != 0 {
		t.Fatalf("missing docker binary should return (nil, nil), got reaped=%v err=%v", reaped, err)
	}
}

func TestCleanupOrphanContainersScopeFullIDValidationAndBlockingCancel(t *testing.T) {
	fullID := func(ch string) string { return strings.Repeat(ch, 64) }

	// 1. Scope guard, --no-trunc, full 64-hex ID check, and strict PID validation.
	var (
		sawNoTrunc  bool
		removedIDs  []string
		checkedPIDs []int
	)
	psOut := strings.Join([]string{
		fullID("a") + "\treap-same-scope\tinst-old\t99991\thost-a\tpid:[100]",
		fullID("b") + "\tskip-other-host\tinst-old\t99992\thost-b\tpid:[100]",
		fullID("c") + "\tskip-other-pidns\tinst-old\t99993\thost-a\tpid:[200]",
		fullID("d") + "\tskip-missing-scope\tinst-old\t99994\t\t",
		"short1234567\tskip-short-id\tinst-old\t99995\thost-a\tpid:[100]",
		fullID("e") + "\tskip-bad-pid\tinst-old\t999999999999\thost-a\tpid:[100]",
		"malformed-line-only-two-cols\tfoo",
	}, "\n") + "\n"

	reaped, err := CleanupOrphanContainers(context.Background(), "", DockerCleanupOptions{
		Host:  "host-a",
		PIDNS: "pid:[100]",
		IsPIDDead: func(pid int) bool {
			checkedPIDs = append(checkedPIDs, pid)
			return true
		},
		ExecCmd: func(_ string, args ...string) *exec.Cmd {
			if len(args) > 0 && args[0] == "ps" {
				if slices.Contains(args, "--no-trunc") {
					sawNoTrunc = true
				}
				cmd := exec.Command("/bin/sh", "-c", `printf '%s' "$DURA_TEST_PS"`)
				cmd.Env = append(os.Environ(), "DURA_TEST_PS="+psOut)
				return cmd
			}
			if len(args) >= 3 && args[0] == "rm" {
				removedIDs = append(removedIDs, args[2])
			}
			return exec.Command("/bin/sh", "-c", "exit 0")
		},
	})
	if !sawNoTrunc {
		t.Fatal("expected docker ps to include --no-trunc")
	}
	if !slices.Equal(reaped, []string{"reap-same-scope"}) {
		t.Fatalf("expected ONLY same host+pidns full-ID dead orphan reaped, got %v", reaped)
	}
	if !slices.Equal(removedIDs, []string{fullID("a")}) {
		t.Fatalf("expected docker rm -f invoked ONLY on full 64-hex ID %s, got %v", fullID("a"), removedIDs)
	}
	if !slices.Equal(checkedPIDs, []int{99991}) {
		t.Fatalf("expected isPIDDead called ONLY for valid same-scope PID 99991, got %v", checkedPIDs)
	}
	if err == nil || !strings.Contains(err.Error(), "non-full container ID") || !strings.Contains(err.Error(), "invalid dura.pid") || !strings.Contains(err.Error(), "malformed docker ps line") {
		t.Fatalf("expected diagnostic errors for short ID, bad PID, and malformed line, got %v", err)
	}

	// 2. Blocking `docker ps` hits context deadline and kills subprocess promptly.
	psTimeoutCtx, psCancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer psCancel()
	start := time.Now()
	_, err = CleanupOrphanContainers(psTimeoutCtx, "", DockerCleanupOptions{
		ExecCmd: func(_ string, _ ...string) *exec.Cmd {
			return exec.Command("/bin/sh", "-c", "sleep 30")
		},
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded on hung docker ps, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("hung docker ps did not abort promptly: %v", elapsed)
	}

	// 3. Real `rm -f` error + stderr on container #1 is preserved when container #2 `rm -f` is canceled mid-flight.
	rmCtx, rmCancel := context.WithCancel(context.Background())
	defer rmCancel()
	twoOrphans := strings.Join([]string{
		fullID("1") + "\torphan-err\tinst-old\t99901\thost-a\tpid:[100]",
		fullID("2") + "\torphan-block\tinst-old\t99902\thost-a\tpid:[100]",
	}, "\n") + "\n"
	rm2Started := make(chan struct{}, 1)
	go func() {
		<-rm2Started
		rmCancel()
	}()
	_, err = CleanupOrphanContainers(rmCtx, "", DockerCleanupOptions{
		Host:      "host-a",
		PIDNS:     "pid:[100]",
		IsPIDDead: func(int) bool { return true },
		ExecCmd: func(_ string, args ...string) *exec.Cmd {
			if len(args) > 0 && args[0] == "ps" {
				cmd := exec.Command("/bin/sh", "-c", `printf '%s' "$DURA_TEST_PS"`)
				cmd.Env = append(os.Environ(), "DURA_TEST_PS="+twoOrphans)
				return cmd
			}
			if len(args) >= 3 && args[0] == "rm" && args[2] == fullID("1") {
				return exec.Command("/bin/sh", "-c", `printf '%s\n' 'Error response from daemon: container busy' >&2; exit 1`)
			}
			if len(args) >= 3 && args[0] == "rm" && args[2] == fullID("2") {
				select {
				case rm2Started <- struct{}{}:
				default:
				}
				return exec.Command("/bin/sh", "-c", "sleep 30")
			}
			return exec.Command("/bin/sh", "-c", "exit 0")
		},
	})
	if err == nil || !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "container busy") {
		t.Fatalf("expected BOTH container busy stderr and context.Canceled preserved, got %v", err)
	}

	// 4. exec.ErrDot from LookPath is surfaced rather than silently swallowed as missing docker.
	dotDir := t.TempDir()
	dotDocker := filepath.Join(dotDir, "docker")
	if err := os.WriteFile(dotDocker, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dotDir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })
	t.Setenv("PATH", ".")
	_, err = CleanupOrphanContainers(context.Background(), "", DockerCleanupOptions{DockerBin: "docker"})
	if !errors.Is(err, exec.ErrDot) {
		t.Fatalf("expected exec.ErrDot surfaced from LookPath, got %v", err)
	}
}
