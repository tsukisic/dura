package codingtools

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"
)

var (
	// ErrSandboxUnsupported indicates there is no OS sandbox executable on this host.
	ErrSandboxUnsupported = errors.New("codingtools: OS sandbox unsupported")
	// ErrSandboxUnavailable is returned fail-closed when the requested sandbox
	// backend (sandbox-exec, bwrap) is unavailable and AllowFallback is false.
	ErrSandboxUnavailable = errors.New("codingtools: sandbox unavailable")
	// ErrSandboxPolicyUnenforceable is returned fail-closed when a sandbox runtime
	// cannot enforce a declared policy rule (e.g. missing DenyWrite target inside
	// a writable root on bwrap when StrictMissingDenyWrite is true).
	ErrSandboxPolicyUnenforceable = errors.New("codingtools: sandbox policy unenforceable")
	// ErrSandboxPolicyDenied is returned when a file operation violates
	// DenyRead, DenyWrite, ProtectedPaths, or WritableRoots.
	ErrSandboxPolicyDenied = errors.New("codingtools: path denied by sandbox policy")
)

// SandboxPolicy declares the unified target-authorization policy enforced by
// file tools, filejournal recovery, and OS sandboxes. Zero values are strict (AllowNetwork: false, AllowFallback: false).
type SandboxPolicy struct {
	Root                   string   `json:"root"`
	ReadOnly               bool     `json:"read_only,omitempty"`
	WritableRoots          []string `json:"writable_roots,omitempty"`
	ReadableRoots          []string `json:"readable_roots,omitempty"`
	DenyRead               []string `json:"deny_read,omitempty"`
	OptionalDenyRead       []string `json:"optional_deny_read,omitempty"`
	DenyWrite              []string `json:"deny_write,omitempty"`
	OptionalDenyWrite      []string `json:"optional_deny_write,omitempty"`
	ProtectRuntimeFiles    bool     `json:"protect_runtime_files,omitempty"`
	ProtectedPaths         []string `json:"protected_paths,omitempty"`
	AllowExternalRead      bool     `json:"allow_external_read,omitempty"`
	AllowNetwork           bool     `json:"allow_network"`
	AllowFallback          bool     `json:"allow_fallback"`
	StrictMissingDenyWrite bool     `json:"strict_missing_deny_write"`
}

// DuraRuntimeDenyReadPaths returns the sensitive Dura runtime state paths
// (models.json, sessions, journals under duraHome, plus dataDir) to protect
// from sandboxed reads. Callers with explicit HomeDir or DataDir overrides
// should append these paths to SandboxPolicy.OptionalDenyRead.
func DuraRuntimeDenyReadPaths(duraHome, dataDir string) []string {
	var paths []string
	if h := strings.TrimSpace(duraHome); h != "" {
		paths = append(paths,
			filepath.Join(h, "models.json"),
			filepath.Join(h, "sessions"),
			filepath.Join(h, "journals"),
		)
	}
	if d := strings.TrimSpace(dataDir); d != "" {
		paths = append(paths, d)
	}
	return paths
}

// defaultDenyReadPaths returns the default credential and Dura runtime state
// paths blocked from reads across sandboxed modes. Missing paths are skipped on
// bwrap (via OptionalDenyRead) while remaining strictly denied in file tools
// and macOS Seatbelt.
func defaultDenyReadPaths() []string {
	var paths []string
	home, homeErr := os.UserHomeDir()
	home = strings.TrimSpace(home)
	if homeErr == nil && home != "" {
		paths = append(paths,
			filepath.Join(home, ".ssh"),
			filepath.Join(home, ".aws"),
			filepath.Join(home, ".gnupg"),
			filepath.Join(home, ".config", "gh"),
			filepath.Join(home, ".netrc"),
		)
	}

	duraHome := strings.TrimSpace(os.Getenv("DURA_HOME"))
	if duraHome == "" && homeErr == nil && home != "" {
		duraHome = filepath.Join(home, ".dura")
	}

	dataDir := strings.TrimSpace(os.Getenv("DURA_DATA_DIR"))
	if dataDir == "" {
		if cfgDir, err := os.UserConfigDir(); err == nil && strings.TrimSpace(cfgDir) != "" {
			dataDir = filepath.Join(cfgDir, "dura")
		}
	}
	return append(paths, DuraRuntimeDenyReadPaths(duraHome, dataDir)...)
}

// DefaultSandboxPolicy builds a strict default SandboxPolicy anchored at root.
func DefaultSandboxPolicy(root string) SandboxPolicy {
	return SandboxPolicy{
		Root:                   root,
		WritableRoots:          []string{root, os.TempDir()},
		OptionalDenyRead:       defaultDenyReadPaths(),
		DenyWrite:              []string{filepath.Join(root, ".git", "hooks"), filepath.Join(root, ".dura"), filepath.Join(root, ".env")},
		AllowNetwork:           false,
		AllowFallback:          false,
		StrictMissingDenyWrite: true,
	}
}

// WorkspaceWriteSandboxPolicy builds the standard workspace-write SandboxPolicy
// where the 3 default workspace metadata paths (.git/hooks, .dura, .env) and
// default credential/Dura read-deny paths are enforced when present (and always
// blocked in file tools/Seatbelt) while skipping only ENOENT mounts on bwrap.
// External reads outside the workspace are allowed subject to the read-deny
// blacklist; writes stay confined to WritableRoots.
// Explicit DenyWrite, DenyRead, and ProtectedPaths still fail closed.
func WorkspaceWriteSandboxPolicy(root string, allowNetwork bool, readableRoots []string) SandboxPolicy {
	return SandboxPolicy{
		Root:                   root,
		WritableRoots:          []string{root, os.TempDir()},
		ReadableRoots:          slices.Clone(readableRoots),
		OptionalDenyRead:       defaultDenyReadPaths(),
		OptionalDenyWrite:      []string{filepath.Join(root, ".git", "hooks"), filepath.Join(root, ".dura"), filepath.Join(root, ".env")},
		AllowExternalRead:      true,
		AllowNetwork:           allowNetwork,
		AllowFallback:          false,
		StrictMissingDenyWrite: true,
	}
}

// ReadOnlySandboxPolicy builds the read-only SandboxPolicy matching the unified
// wide-read boundary (AllowExternalRead: true) while blocking default credential
// and Dura state paths and rejecting all writes.
func ReadOnlySandboxPolicy(root string, readableRoots []string) SandboxPolicy {
	return SandboxPolicy{
		Root:                   root,
		ReadableRoots:          slices.Clone(readableRoots),
		OptionalDenyRead:       defaultDenyReadPaths(),
		ReadOnly:               true,
		AllowExternalRead:      true,
		AllowNetwork:           false,
		AllowFallback:          false,
		StrictMissingDenyWrite: true,
	}
}

// NormalizedSandboxPolicy is the canonical, deduplicated, sorted form of a
// SandboxPolicy ready for deterministic hashing and enforcement.
type NormalizedSandboxPolicy struct {
	Root                   string   `json:"root"`
	ReadOnly               bool     `json:"read_only,omitempty"`
	WritableRoots          []string `json:"writable_roots"`
	ReadableRoots          []string `json:"readable_roots,omitempty"`
	DenyRead               []string `json:"deny_read"`
	OptionalDenyRead       []string `json:"optional_deny_read,omitempty"`
	DenyWrite              []string `json:"deny_write"`
	OptionalDenyWrite      []string `json:"optional_deny_write,omitempty"`
	ProtectRuntimeFiles    bool     `json:"protect_runtime_files,omitempty"`
	ProtectedPaths         []string `json:"protected_paths"`
	AllowExternalRead      bool     `json:"allow_external_read,omitempty"`
	AllowNetwork           bool     `json:"allow_network"`
	AllowFallback          bool     `json:"allow_fallback"`
	StrictMissingDenyWrite bool     `json:"strict_missing_deny_write"`
}

// CommandRunner executes shell commands inside an isolation boundary (Seatbelt,
// bwrap, or host fallback).
type CommandRunner interface {
	Kind() string
	Run(ctx context.Context, cwd, command string, timeout time.Duration, update func(string)) (CommandResult, error)
	Close() error
}

// BackgroundCommandRunner prepares the same sandbox command without tying its
// lifetime to the tool call. The caller owns the returned cleanup.
type BackgroundCommandRunner interface {
	PrepareCommand(context.Context, string, string) (*exec.Cmd, func() error, error)
}

// NormalizeSandboxPolicy validates and canonicalizes a SandboxPolicy.
// Non-existent paths are resolved via their longest existing ancestor with
// EvalSymlinks; symlink loops and in-root symlinks escaping Root are rejected.
func NormalizeSandboxPolicy(p SandboxPolicy) (NormalizedSandboxPolicy, error) {
	if strings.TrimSpace(p.Root) == "" {
		return NormalizedSandboxPolicy{}, errors.New("codingtools: sandbox policy requires non-empty Root")
	}
	absRoot, err := filepath.Abs(p.Root)
	if err != nil {
		return NormalizedSandboxPolicy{}, fmt.Errorf("codingtools: resolve sandbox root %q: %w", p.Root, err)
	}
	canonRoot, err := filepath.EvalSymlinks(absRoot)
	if err != nil {
		return NormalizedSandboxPolicy{}, fmt.Errorf("codingtools: canonicalize sandbox root %q: %w", p.Root, err)
	}
	canonRoot = filepath.Clean(canonRoot)
	info, err := os.Stat(canonRoot)
	if err != nil {
		return NormalizedSandboxPolicy{}, fmt.Errorf("codingtools: stat sandbox root %q: %w", canonRoot, err)
	}
	if !info.IsDir() {
		return NormalizedSandboxPolicy{}, fmt.Errorf("codingtools: sandbox root %q is not a directory", p.Root)
	}

	rawWritable := p.WritableRoots
	if p.ReadOnly && (len(rawWritable) != 0 || p.AllowNetwork || p.AllowFallback) {
		return NormalizedSandboxPolicy{}, errors.New("codingtools: read-only policy cannot grant writable roots, network, or host fallback")
	}
	if !p.ReadOnly && len(rawWritable) == 0 {
		rawWritable = []string{canonRoot, os.TempDir()}
	}
	writableRoots, err := normalizePolicyList(absRoot, canonRoot, rawWritable, false)
	if err != nil {
		return NormalizedSandboxPolicy{}, fmt.Errorf("codingtools: normalize WritableRoots: %w", err)
	}
	if !p.ReadOnly && !slices.Contains(writableRoots, canonRoot) {
		writableRoots = append(writableRoots, canonRoot)
		slices.Sort(writableRoots)
	}
	readableRoots, err := normalizeExternalPathList(absRoot, canonRoot, p.ReadableRoots)
	if err != nil {
		return NormalizedSandboxPolicy{}, fmt.Errorf("codingtools: normalize ReadableRoots: %w", err)
	}
	denyRead, err := normalizePolicyList(absRoot, canonRoot, p.DenyRead, false)
	if err != nil {
		return NormalizedSandboxPolicy{}, fmt.Errorf("codingtools: normalize DenyRead: %w", err)
	}
	optionalDenyRead, err := normalizeOptionalDenyReadList(canonRoot, p.OptionalDenyRead)
	if err != nil {
		return NormalizedSandboxPolicy{}, fmt.Errorf("codingtools: normalize OptionalDenyRead: %w", err)
	}
	denyWrite, err := normalizePolicyList(absRoot, canonRoot, p.DenyWrite, false)
	if err != nil {
		return NormalizedSandboxPolicy{}, fmt.Errorf("codingtools: normalize DenyWrite: %w", err)
	}
	optionalDenyWrite, err := normalizePolicyList(absRoot, canonRoot, p.OptionalDenyWrite, false)
	if err != nil {
		return NormalizedSandboxPolicy{}, fmt.Errorf("codingtools: normalize OptionalDenyWrite: %w", err)
	}
	protectedPaths, err := normalizePolicyList(absRoot, canonRoot, p.ProtectedPaths, true)
	if err != nil {
		return NormalizedSandboxPolicy{}, fmt.Errorf("codingtools: normalize ProtectedPaths: %w", err)
	}

	return NormalizedSandboxPolicy{
		Root:                   canonRoot,
		ReadOnly:               p.ReadOnly,
		WritableRoots:          writableRoots,
		ReadableRoots:          readableRoots,
		DenyRead:               denyRead,
		OptionalDenyRead:       optionalDenyRead,
		DenyWrite:              denyWrite,
		OptionalDenyWrite:      optionalDenyWrite,
		ProtectRuntimeFiles:    p.ProtectRuntimeFiles,
		ProtectedPaths:         protectedPaths,
		AllowExternalRead:      p.AllowExternalRead,
		AllowNetwork:           p.AllowNetwork,
		AllowFallback:          p.AllowFallback,
		StrictMissingDenyWrite: p.StrictMissingDenyWrite,
	}, nil
}

func normalizePolicyList(absRoot, canonRoot string, raw []string, preserveFinalAlias bool) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(raw))
	for _, entry := range raw {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			continue
		}
		clean, norm, err := normalizePolicyPath(absRoot, canonRoot, trimmed)
		if err != nil {
			return nil, err
		}
		out = append(out, norm)
		if preserveFinalAlias && clean != norm {
			// Protect the link itself as well as its target. Normalize the
			// parent so the alias also matches paths used by sandbox backends.
			parent, err := canonicalizeWithAncestor(filepath.Dir(clean), 0)
			if err != nil {
				return nil, err
			}
			out = append(out, filepath.Join(parent, filepath.Base(clean)))
		}
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

// normalizeOptionalDenyReadList canonicalizes OptionalDenyRead entries without
// rejecting symlinks inside Root that point to external dotfiles/vault paths,
// and retains both the symlink alias and its canonical target so file tools and
// Seatbelt block access through either path.
func normalizeOptionalDenyReadList(canonRoot string, raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(raw))
	for _, entry := range raw {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			continue
		}
		p := trimmed
		if p == "~" || strings.HasPrefix(p, "~/") || strings.HasPrefix(p, "~\\") {
			home, err := os.UserHomeDir()
			if err != nil {
				return nil, fmt.Errorf("expand home for %q: %w", trimmed, err)
			}
			if strings.TrimSpace(home) == "" {
				return nil, fmt.Errorf("expand home for %q: home directory is empty", trimmed)
			}
			p = filepath.Join(home, p[1:])
		} else if !filepath.IsAbs(p) {
			p = filepath.Join(canonRoot, p)
		}
		cleanP := filepath.Clean(p)
		resolved, err := canonicalizeWithAncestor(cleanP, 0)
		if err != nil {
			return nil, fmt.Errorf("canonicalize %q: %w", trimmed, err)
		}
		out = append(out, resolved)
		if cleanP != resolved {
			parent, err := canonicalizeWithAncestor(filepath.Dir(cleanP), 0)
			if err != nil {
				return nil, fmt.Errorf("canonicalize parent of %q: %w", trimmed, err)
			}
			out = append(out, filepath.Join(parent, filepath.Base(cleanP)))
		}
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

func normalizePolicyPath(absRoot, canonRoot, raw string) (string, string, error) {
	p := raw
	anchoredToRoot := false
	if p == "~" || strings.HasPrefix(p, "~/") || strings.HasPrefix(p, "~\\") {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", "", fmt.Errorf("expand home for %q: %w", raw, err)
		}
		p = filepath.Join(home, p[1:])
	} else if !filepath.IsAbs(p) {
		anchoredToRoot = true
		p = filepath.Join(canonRoot, p)
	}
	cleanP := filepath.Clean(p)
	if !anchoredToRoot {
		if isWithinResolvedRoot(absRoot, cleanP) || isWithinResolvedRoot(canonRoot, cleanP) {
			anchoredToRoot = true
		}
	}
	resolved, err := canonicalizeWithAncestor(cleanP, 0)
	if err != nil {
		return "", "", fmt.Errorf("canonicalize %q: %w", raw, err)
	}
	if anchoredToRoot && !isWithinResolvedRoot(canonRoot, resolved) {
		return "", "", fmt.Errorf("policy path %q resolves to %q outside sandbox root %q", raw, resolved, canonRoot)
	}
	return cleanP, resolved, nil
}

// canonicalizeWithAncestor resolves symlinks along the longest existing ancestor
// of full (including dangling symlinks) and appends remaining path segments.
// Rejects symlink loops (ELOOP or depth > 40).
func canonicalizeWithAncestor(full string, depth int) (string, error) {
	const maxSymlinkHops = 40
	if depth > maxSymlinkHops {
		return "", errors.New("too many symbolic links")
	}
	cur := filepath.Clean(full)
	var tail []string
	for {
		realPath, err := filepath.EvalSymlinks(cur)
		if err == nil {
			parts := make([]string, 0, len(tail)+1)
			parts = append(parts, realPath)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Clean(filepath.Join(parts...)), nil
		}
		if errors.Is(err, syscall.ELOOP) {
			return "", fmt.Errorf("symlink loop at %q: %w", cur, err)
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		if target, linkErr := os.Readlink(cur); linkErr == nil {
			if !filepath.IsAbs(target) {
				parentReal, pErr := canonicalizeWithAncestor(filepath.Dir(cur), depth+1)
				if pErr != nil {
					return "", pErr
				}
				target = filepath.Join(parentReal, target)
			}
			resolvedTarget, rErr := canonicalizeWithAncestor(filepath.Clean(target), depth+1)
			if rErr != nil {
				return "", rErr
			}
			parts := make([]string, 0, len(tail)+1)
			parts = append(parts, resolvedTarget)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Clean(filepath.Join(parts...)), nil
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			parts := make([]string, 0, len(tail)+1)
			parts = append(parts, cur)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Clean(filepath.Join(parts...)), nil
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

func normalizeExternalPathList(absRoot, canonRoot string, raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, entry := range raw {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			continue
		}
		p := trimmed
		if p == "~" || strings.HasPrefix(p, "~/") || strings.HasPrefix(p, "~\\") {
			home, err := os.UserHomeDir()
			if err != nil {
				return nil, fmt.Errorf("expand home for %q: %w", trimmed, err)
			}
			p = filepath.Join(home, p[1:])
		} else if !filepath.IsAbs(p) {
			p = filepath.Join(canonRoot, p)
		}
		resolved, err := canonicalizeWithAncestor(filepath.Clean(p), 0)
		if err != nil {
			return nil, fmt.Errorf("canonicalize %q: %w", trimmed, err)
		}
		if resolved == canonRoot {
			continue
		}
		if _, dup := seen[resolved]; dup {
			continue
		}
		seen[resolved] = struct{}{}
		out = append(out, resolved)
	}
	slices.Sort(out)
	return out, nil
}

// PolicyHash computes a deterministic 16-hex SHA-256 digest covering all
// effective fields of NormalizedSandboxPolicy. When ReadableRoots,
// OptionalDenyRead, OptionalDenyWrite, and AllowExternalRead are zero/empty,
// the JSON payload is identical to the legacy 9-field hash.
func (p NormalizedSandboxPolicy) PolicyHash() string {
	payload, _ := json.Marshal(struct {
		Root                   string   `json:"root"`
		ReadOnly               bool     `json:"read_only,omitempty"`
		WritableRoots          []string `json:"writable_roots"`
		ReadableRoots          []string `json:"readable_roots,omitempty"`
		DenyRead               []string `json:"deny_read"`
		OptionalDenyRead       []string `json:"optional_deny_read,omitempty"`
		DenyWrite              []string `json:"deny_write"`
		OptionalDenyWrite      []string `json:"optional_deny_write,omitempty"`
		ProtectRuntimeFiles    bool     `json:"protect_runtime_files,omitempty"`
		ProtectedPaths         []string `json:"protected_paths"`
		AllowExternalRead      bool     `json:"allow_external_read,omitempty"`
		AllowNetwork           bool     `json:"allow_network"`
		AllowFallback          bool     `json:"allow_fallback"`
		StrictMissingDenyWrite bool     `json:"strict_missing_deny_write"`
	}{
		Root:                   p.Root,
		ReadOnly:               p.ReadOnly,
		WritableRoots:          nonNilSlice(p.WritableRoots),
		ReadableRoots:          p.ReadableRoots,
		DenyRead:               nonNilSlice(p.DenyRead),
		OptionalDenyRead:       p.OptionalDenyRead,
		DenyWrite:              nonNilSlice(p.DenyWrite),
		OptionalDenyWrite:      p.OptionalDenyWrite,
		ProtectRuntimeFiles:    p.ProtectRuntimeFiles,
		ProtectedPaths:         nonNilSlice(p.ProtectedPaths),
		AllowExternalRead:      p.AllowExternalRead,
		AllowNetwork:           p.AllowNetwork,
		AllowFallback:          p.AllowFallback,
		StrictMissingDenyWrite: p.StrictMissingDenyWrite,
	})
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:8])
}

func nonNilSlice(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

func pathMatchesOrWithin(rule, candidate string) bool {
	rule = filepath.Clean(rule)
	candidate = filepath.Clean(candidate)
	if rule == candidate {
		return true
	}
	return isWithinResolvedRoot(rule, candidate)
}

func matchesAnyRule(rules []string, candidate string) (string, bool) {
	for _, r := range rules {
		if pathMatchesOrWithin(r, candidate) {
			return r, true
		}
	}
	return "", false
}

// Use ASCII case classes so the same expression works in Go and Seatbelt.
const runtimeStoragePattern = `(^|/)([Jj][Oo][Uu][Rr][Nn][Aa][Ll][Ss]|[^/]*([.][Ss][Qq][Ll][Ii][Tt][Ee][^/]*|[.][Dd][Bb](-[^/]*|[.][Ww][Aa][Ll]|[.][Ss][Hh][Mm])?|[.][Jj][Oo][Uu][Rr][Nn][Aa][Ll]|[.][Ss][Uu][Bb][Aa][Gg][Ee][Nn][Tt][Ss]|[.][Dd][Uu][Rr][Aa]-[Oo][Ww][Nn][Ee][Rr][.][Ll][Oo][Cc][Kk]))(/|$)`

var runtimeStorageRE = regexp.MustCompile(runtimeStoragePattern)

// IsRuntimeStoragePath reports whether any component identifies a runtime
// database, its sidecars, an owner lock or a journal directory.
func IsRuntimeStoragePath(path string) bool {
	return runtimeStorageRE.MatchString(filepath.ToSlash(filepath.Clean(path)))
}

func (p NormalizedSandboxPolicy) checkRuntimeStorage(paths ...string) error {
	if p.ProtectRuntimeFiles {
		for _, path := range paths {
			if IsRuntimeStoragePath(path) {
				return fmt.Errorf("%w: path %q targets a protected database or journal location", ErrSandboxPolicyDenied, path)
			}
		}
	}
	return nil
}

// CheckRead verifies that absPath is permitted for reading under the policy.
func (p NormalizedSandboxPolicy) CheckRead(absPath string) error {
	if strings.TrimSpace(absPath) == "" {
		return fmt.Errorf("%w: empty read path", ErrSandboxPolicyDenied)
	}
	canon, err := canonicalizeWithAncestor(absPath, 0)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrSandboxPolicyDenied, err)
	}
	if err := p.checkRuntimeStorage(absPath, canon); err != nil {
		return err
	}
	if rule, hit := matchesAnyRule(p.ProtectedPaths, canon); hit {
		return fmt.Errorf("%w: read blocked by protected path %q", ErrSandboxPolicyDenied, rule)
	}
	if rule, hit := matchesAnyRule(p.DenyRead, canon); hit {
		return fmt.Errorf("%w: read blocked by deny-read rule %q", ErrSandboxPolicyDenied, rule)
	}
	if rule, hit := matchesAnyRule(p.OptionalDenyRead, canon); hit {
		return fmt.Errorf("%w: read blocked by deny-read rule %q", ErrSandboxPolicyDenied, rule)
	}
	// Also check unfollowed lexical path in case a protected/deny-read path is itself a symlink.
	cleanAbs := filepath.Clean(absPath)
	if cleanAbs != canon {
		if rule, hit := matchesAnyRule(p.ProtectedPaths, cleanAbs); hit {
			return fmt.Errorf("%w: read blocked by protected path %q", ErrSandboxPolicyDenied, rule)
		}
		if rule, hit := matchesAnyRule(p.DenyRead, cleanAbs); hit {
			return fmt.Errorf("%w: read blocked by deny-read rule %q", ErrSandboxPolicyDenied, rule)
		}
		if rule, hit := matchesAnyRule(p.OptionalDenyRead, cleanAbs); hit {
			return fmt.Errorf("%w: read blocked by deny-read rule %q", ErrSandboxPolicyDenied, rule)
		}
	}
	return nil
}

// CheckWrite verifies that absPath is permitted for creation/writing under the policy.
func (p NormalizedSandboxPolicy) CheckWrite(absPath string) error {
	if strings.TrimSpace(absPath) == "" {
		return fmt.Errorf("%w: empty write path", ErrSandboxPolicyDenied)
	}
	canon, err := canonicalizeWithAncestor(absPath, 0)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrSandboxPolicyDenied, err)
	}
	if err := p.checkRuntimeStorage(absPath, canon); err != nil {
		return err
	}
	if rule, hit := matchesAnyRule(p.ProtectedPaths, canon); hit {
		return fmt.Errorf("%w: write blocked by protected path %q", ErrSandboxPolicyDenied, rule)
	}
	if rule, hit := matchesAnyRule(p.DenyWrite, canon); hit {
		return fmt.Errorf("%w: write blocked by deny-write rule %q", ErrSandboxPolicyDenied, rule)
	}
	if rule, hit := matchesAnyRule(p.OptionalDenyWrite, canon); hit {
		return fmt.Errorf("%w: write blocked by deny-write rule %q", ErrSandboxPolicyDenied, rule)
	}
	cleanAbs := filepath.Clean(absPath)
	if cleanAbs != canon {
		if rule, hit := matchesAnyRule(p.ProtectedPaths, cleanAbs); hit {
			return fmt.Errorf("%w: write blocked by protected path %q", ErrSandboxPolicyDenied, rule)
		}
		if rule, hit := matchesAnyRule(p.DenyWrite, cleanAbs); hit {
			return fmt.Errorf("%w: write blocked by deny-write rule %q", ErrSandboxPolicyDenied, rule)
		}
		if rule, hit := matchesAnyRule(p.OptionalDenyWrite, cleanAbs); hit {
			return fmt.Errorf("%w: write blocked by deny-write rule %q", ErrSandboxPolicyDenied, rule)
		}
	}
	if _, allowed := matchesAnyRule(p.WritableRoots, canon); !allowed {
		return fmt.Errorf("%w: %q is outside writable roots", ErrSandboxPolicyDenied, canon)
	}
	return nil
}

// ResolveAuthorizedTarget validates rawPath against confinement and policy
// rules, then enforces CheckWrite or CheckRead. When write is false and
// AllowExternalRead is true, paths outside p.Root (including ~ expansion and
// external symlinks) are resolved via canonicalizeWithAncestor and checked
// against ProtectedPaths, DenyRead, and OptionalDenyRead on both lexical and
// canonical paths. Write paths always remain strictly confined to p.Root.
// It returns the canonical absolute target path on success.
func (p NormalizedSandboxPolicy) ResolveAuthorizedTarget(rawPath string, write bool) (string, error) {
	var (
		canonAbs   string
		lexicalAbs string
	)
	matchedRoot := p.Root
	rel, err := ConfineRelativePath(p.Root, rawPath)
	if err != nil && !write && len(p.ReadableRoots) > 0 {
		for _, r := range p.ReadableRoots {
			if rRel, rErr := ConfineRelativePath(r, rawPath); rErr == nil {
				matchedRoot = r
				rel = rRel
				err = nil
				break
			}
		}
	}
	if err == nil {
		canonAbs = matchedRoot
		if rel != "." {
			canonAbs = filepath.Join(matchedRoot, rel)
		}
		lexicalAbs = lexicalInRootPath(matchedRoot, rawPath)
	} else if !write && p.AllowExternalRead {
		var extErr error
		lexicalAbs, canonAbs, extErr = resolveExternalReadPath(p.Root, rawPath)
		if extErr != nil {
			return "", extErr
		}
	} else {
		return "", err
	}
	if err := p.checkRuntimeStorage(lexicalAbs); err != nil {
		return "", err
	}
	// Check both the canonical target and any lexical path (before symlink deref)
	// so neither `safe_link -> .env` nor `.env -> safe.txt` can bypass policy.
	if write {
		if err := p.CheckWrite(canonAbs); err != nil {
			return "", err
		}
		if lexicalAbs != "" && lexicalAbs != canonAbs {
			if rule, hit := matchesAnyRule(p.ProtectedPaths, lexicalAbs); hit {
				return "", fmt.Errorf("%w: write blocked by protected path %q", ErrSandboxPolicyDenied, rule)
			}
			if rule, hit := matchesAnyRule(p.DenyWrite, lexicalAbs); hit {
				return "", fmt.Errorf("%w: write blocked by deny-write rule %q", ErrSandboxPolicyDenied, rule)
			}
			if rule, hit := matchesAnyRule(p.OptionalDenyWrite, lexicalAbs); hit {
				return "", fmt.Errorf("%w: write blocked by deny-write rule %q", ErrSandboxPolicyDenied, rule)
			}
		}
	} else {
		if err := p.CheckRead(canonAbs); err != nil {
			return "", err
		}
		if lexicalAbs != "" && lexicalAbs != canonAbs {
			if rule, hit := matchesAnyRule(p.ProtectedPaths, lexicalAbs); hit {
				return "", fmt.Errorf("%w: read blocked by protected path %q", ErrSandboxPolicyDenied, rule)
			}
			if rule, hit := matchesAnyRule(p.DenyRead, lexicalAbs); hit {
				return "", fmt.Errorf("%w: read blocked by deny-read rule %q", ErrSandboxPolicyDenied, rule)
			}
			if rule, hit := matchesAnyRule(p.OptionalDenyRead, lexicalAbs); hit {
				return "", fmt.Errorf("%w: read blocked by deny-read rule %q", ErrSandboxPolicyDenied, rule)
			}
		}
	}
	return canonAbs, nil
}

func resolveExternalReadPath(root, rawPath string) (lexicalAbs, canonAbs string, err error) {
	trimmed := strings.TrimSpace(strings.TrimPrefix(rawPath, "@"))
	if trimmed == "" || trimmed == "." {
		lexicalAbs = filepath.Clean(root)
	} else if trimmed == "~" || strings.HasPrefix(trimmed, "~/") || strings.HasPrefix(trimmed, "~\\") {
		home, homeErr := os.UserHomeDir()
		if homeErr != nil {
			return "", "", fmt.Errorf("codingtools: expand home for %q: %w", rawPath, homeErr)
		}
		if strings.TrimSpace(home) == "" {
			return "", "", fmt.Errorf("codingtools: expand home for %q: home directory is empty", rawPath)
		}
		lexicalAbs = filepath.Clean(filepath.Join(home, trimmed[1:]))
	} else if filepath.IsAbs(trimmed) {
		lexicalAbs = filepath.Clean(trimmed)
	} else {
		lexicalAbs = filepath.Clean(filepath.Join(root, trimmed))
	}
	canonAbs, err = canonicalizeWithAncestor(lexicalAbs, 0)
	if err != nil {
		return "", "", fmt.Errorf("%w: %w", ErrSandboxPolicyDenied, err)
	}
	return lexicalAbs, canonAbs, nil
}

func lexicalInRootPath(canonRoot, rawPath string) string {
	trimmed := strings.TrimSpace(strings.TrimPrefix(rawPath, "@"))
	if trimmed == "" || trimmed == "." {
		return canonRoot
	}
	var cand string
	if filepath.IsAbs(trimmed) {
		cand = filepath.Clean(trimmed)
	} else {
		cand = filepath.Clean(filepath.Join(canonRoot, trimmed))
	}
	if isWithinResolvedRoot(canonRoot, cand) {
		return cand
	}
	return ""
}

// escapeSBPLString escapes a string for safe embedding in a macOS Seatbelt
// SBPL double-quoted string literal, rejecting NUL, LF, and CR characters.
func escapeSBPLString(s string) (string, error) {
	if strings.ContainsAny(s, "\x00\n\r") {
		return "", fmt.Errorf("codingtools: SBPL path %q contains forbidden control character", s)
	}
	var b strings.Builder
	b.Grow(len(s) + 8)
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		default:
			b.WriteByte(s[i])
		}
	}
	return b.String(), nil
}
