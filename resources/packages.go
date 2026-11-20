package resources

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// Package describes a configured package and its currently installed location.
type Package struct {
	Source, Kind, Path, Name, Version string
	Project, Installed                bool
}

type packageSource struct {
	kind, identity, target, ref, npmName string
}

type packageEntry struct {
	source  string
	project bool
	parsed  packageSource
	filters map[string][]string
}

type packageManifest struct {
	Name                 string
	Version              string
	GoPi                 map[string]json.RawMessage `json:"gopi"`
	Pi                   map[string]json.RawMessage `json:"pi"`
	Dependencies         map[string]json.RawMessage
	OptionalDependencies map[string]json.RawMessage
}

func readSettings(dir string) (map[string]json.RawMessage, error) {
	settings := make(map[string]json.RawMessage)
	err := readJSON(filepath.Join(dir, "settings.json"), &settings)
	return settings, err
}

func configuredPackages(settings map[string]json.RawMessage, dir string, project bool) ([]packageEntry, error) {
	data, exists := settings["packages"]
	if !exists {
		return nil, nil
	}
	var declarations []json.RawMessage
	if err := json.Unmarshal(data, &declarations); err != nil {
		return nil, fmt.Errorf("%s: packages: %w", dir, err)
	}
	var entries []packageEntry
	var diagnostics []error
	for _, declaration := range declarations {
		entry, err := decodePackage(declaration, dir, project)
		if err != nil {
			diagnostics = append(diagnostics, err)
			continue
		}
		entries = append(entries, entry)
	}
	return entries, errors.Join(diagnostics...)
}

func decodePackage(data json.RawMessage, dir string, project bool) (packageEntry, error) {
	entry := packageEntry{project: project, filters: make(map[string][]string)}
	if json.Unmarshal(data, &entry.source) != nil {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(data, &fields); err != nil {
			return entry, err
		}
		if err := json.Unmarshal(fields["source"], &entry.source); err != nil {
			return entry, fmt.Errorf("package source: %w", err)
		}
		for _, kind := range resourceKinds {
			if raw, ok := fields[kind]; ok {
				var filters []string
				if err := json.Unmarshal(raw, &filters); err != nil {
					return entry, fmt.Errorf("package %q %s filter: %w", entry.source, kind, err)
				}
				entry.filters[kind] = filters
			}
		}
	}
	parsed, err := parsePackage(entry.source, dir)
	entry.parsed = parsed
	return entry, err
}

var npmNamePattern = regexp.MustCompile(`^(?:@[A-Za-z0-9][A-Za-z0-9._-]*/)?[A-Za-z0-9][A-Za-z0-9._-]*$`)
var npmVersionPattern = regexp.MustCompile(`^[A-Za-z0-9*~^<>=][A-Za-z0-9.+*~^<>=| -]*$`)

func parsePackage(source, dir string) (packageSource, error) {
	source = strings.TrimSpace(source)
	if spec, ok := strings.CutPrefix(source, "npm:"); ok {
		spec = strings.TrimSpace(spec)
		name, version, hasVersion := strings.Cut(strings.TrimPrefix(spec, "@"), "@")
		if strings.HasPrefix(spec, "@") {
			name = "@" + name
		}
		if !npmNamePattern.MatchString(name) || (hasVersion && !npmVersionPattern.MatchString(version)) {
			return packageSource{}, fmt.Errorf("invalid npm package source %q", source)
		}
		return packageSource{kind: "npm", identity: "npm:" + name, target: spec, npmName: name}, nil
	}

	location, git := strings.CutPrefix(source, "git:")
	if git || strings.HasPrefix(source, "https://") || strings.HasPrefix(source, "http://") ||
		strings.HasPrefix(source, "ssh://") || strings.HasPrefix(source, "git@") {
		repo, ref := splitGitRef(location)
		if ref != "" && (strings.HasPrefix(ref, "-") || strings.ContainsAny(ref, " :\t\r\n")) {
			return packageSource{}, fmt.Errorf("invalid git ref %q", ref)
		}
		if repo == "" || strings.ContainsAny(repo, "\r\n") {
			return packageSource{}, fmt.Errorf("invalid git repository %q", source)
		}
		switch {
		case strings.HasPrefix(repo, "https://"), strings.HasPrefix(repo, "http://"), strings.HasPrefix(repo, "ssh://"),
			strings.HasPrefix(repo, "git://"), strings.HasPrefix(repo, "file://"), strings.HasPrefix(repo, "git@"):
		case strings.HasPrefix(repo, "./"), strings.HasPrefix(repo, "../"), filepath.IsAbs(repo):
			repo = absoluteFrom(dir, repo)
		case strings.Contains(repo, "/") && !strings.Contains(repo, ":"):
			repo = "https://" + repo
		default:
			return packageSource{}, fmt.Errorf("invalid git repository %q", source)
		}
		identity := strings.TrimSuffix(strings.TrimRight(repo, "/"), ".git")
		return packageSource{kind: "git", identity: "git:" + identity, target: repo, ref: ref}, nil
	}
	if source == "" {
		return packageSource{}, errors.New("package source is required")
	}
	path := absoluteFrom(dir, source)
	identity := path
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		identity = resolved
	}
	return packageSource{kind: "local", identity: "local:" + identity, target: path}, nil
}

func splitGitRef(location string) (repo, ref string) {
	// Userinfo may contain @. A suffix after the repository's final slash
	// (or SCP user separator) denotes a ref, which may itself contain slashes.
	firstPath := 0
	if scheme := strings.Index(location, "://"); scheme >= 0 {
		firstPath = strings.Index(location[scheme+3:], "/")
		if firstPath < 0 {
			return location, ""
		}
		firstPath += scheme + 3
	} else if strings.HasPrefix(location, "git@") {
		firstPath = strings.Index(location, ":")
		if firstPath < 0 {
			return location, ""
		}
	}
	if delimiter := strings.LastIndex(location, "@"); delimiter > firstPath {
		return location[:delimiter], location[delimiter+1:]
	}
	return location, ""
}

func mergePackages(base, overrides []packageEntry) []packageEntry {
	for _, entry := range overrides {
		base = putNamed(base, entry, entry.parsed.identity, true, func(item packageEntry) string { return item.parsed.identity })
	}
	return base
}

func (source packageSource) cacheDir(home string) string {
	hash := sha256.Sum256([]byte(source.kind + "\n" + source.target + "\n" + source.ref))
	return filepath.Join(home, "packages", fmt.Sprintf("%x", hash[:]))
}

func (entry packageEntry) resolve(home string) (Package, packageManifest, error) {
	source := entry.parsed
	pkg := Package{Source: entry.source, Kind: source.kind, Project: entry.project}
	var manifest packageManifest
	path := source.target
	if source.kind != "local" {
		dir := source.cacheDir(home)
		var current string
		if err := readJSON(filepath.Join(dir, "current.json"), &current); err != nil {
			return pkg, manifest, err
		}
		if !strings.HasPrefix(current, "install-") || filepath.Base(current) != current {
			return pkg, manifest, fmt.Errorf("package %q is pending installation", entry.source)
		}
		path = filepath.Join(dir, current, "repo")
		if source.kind == "npm" {
			path = filepath.Join(dir, current, "node_modules", filepath.FromSlash(source.npmName))
		}
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return pkg, manifest, fmt.Errorf("package %q: %w", entry.source, err)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return pkg, manifest, err
	}
	if info.IsDir() {
		if err := readJSON(filepath.Join(resolved, "package.json"), &manifest); err != nil {
			return pkg, manifest, err
		}
	} else if !info.Mode().IsRegular() || !isResource("extensions", resolved) {
		return pkg, manifest, fmt.Errorf("package %q: expected a directory or extension file", entry.source)
	}
	pkg.Path, pkg.Installed = resolved, true
	pkg.Name, pkg.Version = manifest.Name, manifest.Version
	if pkg.Name == "" {
		pkg.Name = filepath.Base(resolved)
	}
	return pkg, manifest, nil
}

// Install installs a package and records its source in settings.json. Local
// paths are resolved from cwd at the command line and from settings thereafter.
func Install(ctx context.Context, cwd, home, source string, project, trusted bool) (Package, error) {
	return install(ctx, cwd, home, source, project, trusted, false)
}

// InstallCached configures a local or already cached package without downloading.
func InstallCached(ctx context.Context, cwd, home, source string, project, trusted bool) (Package, error) {
	return install(ctx, cwd, home, source, project, trusted, true)
}

func install(ctx context.Context, cwd, home, source string, project, trusted, cachedOnly bool) (Package, error) {
	if project && !trusted {
		return Package{}, ErrUntrusted
	}
	cwd, home, err := packageDirs(cwd, home)
	if err != nil {
		return Package{}, err
	}
	dir := home
	if project {
		dir = filepath.Join(cwd, ProjectDir)
	}
	parsed, err := parsePackage(source, cwd)
	if err != nil {
		return Package{}, err
	}
	source = storedSource(source, dir, parsed)
	entry := packageEntry{source: source, project: project, parsed: parsed}
	var pkg Package
	if cachedOnly {
		pkg, _, err = entry.resolve(home)
	} else {
		pkg, err = installEntry(ctx, home, entry, false)
	}
	if err != nil {
		return Package{}, err
	}
	err = changePackageSettings(dir, parsed.identity, source, &source)
	return pkg, err
}

func storedSource(source, dir string, parsed packageSource) string {
	switch parsed.kind {
	case "local":
		if path, err := filepath.Rel(dir, parsed.target); err == nil {
			return "./" + filepath.ToSlash(path)
		}
		return parsed.target
	case "git":
		if filepath.IsAbs(parsed.target) {
			source = "git:" + parsed.target
			if parsed.ref != "" {
				source += "@" + parsed.ref
			}
		}
	}
	return strings.TrimSpace(source)
}

// Remove removes a package declaration from the selected settings file.
func Remove(cwd, home, source string, project, trusted bool) error {
	if project && !trusted {
		return ErrUntrusted
	}
	cwd, home, err := packageDirs(cwd, home)
	if err != nil {
		return err
	}
	dir := home
	if project {
		dir = filepath.Join(cwd, ProjectDir)
	}
	parsed, err := parsePackage(source, cwd)
	if err != nil {
		return err
	}
	return changePackageSettings(dir, parsed.identity, strings.TrimSpace(source), nil)
}

func packageDirs(cwd, home string) (string, string, error) {
	cwd, err := canonicalDir(cwd)
	if err != nil {
		return "", "", err
	}
	if home == "" {
		return "", "", errors.New("resources: agent home is required")
	}
	home, err = filepath.Abs(home)
	return cwd, home, err
}

func changePackageSettings(dir, identity, literal string, source *string) error {
	path := filepath.Join(dir, "settings.json")
	return withLock(path, func() error {
		settings, err := readSettings(dir)
		if err != nil {
			return err
		}
		if settings == nil {
			settings = make(map[string]json.RawMessage)
		}
		var current []json.RawMessage
		if data := settings["packages"]; len(data) != 0 {
			if err := json.Unmarshal(data, &current); err != nil {
				return err
			}
		}
		var next []json.RawMessage
		replaced := false
		for _, raw := range current {
			entry, err := decodePackage(raw, dir, false)
			if err != nil || (entry.parsed.identity != identity && entry.source != literal) {
				next = append(next, raw)
				continue
			}
			if source != nil && !replaced {
				updated, _ := json.Marshal(*source)
				var fields map[string]json.RawMessage
				if json.Unmarshal(raw, &fields) == nil && fields != nil {
					fields["source"] = updated
					updated, _ = json.Marshal(fields)
				}
				next = append(next, updated)
			}
			replaced = true
		}
		if source == nil && !replaced {
			return fmt.Errorf("package %q is not configured in %s", identity, dir)
		}
		if source != nil && !replaced {
			raw, _ := json.Marshal(*source)
			next = append(next, raw)
		}
		if len(next) == 0 {
			delete(settings, "packages")
		} else {
			settings["packages"], _ = json.Marshal(next)
		}
		return writeJSON(path, settings)
	})
}

// EnsurePackages installs missing configured packages in the visible scopes.
func EnsurePackages(ctx context.Context, cwd, home string, trusted bool) error {
	return reconcilePackages(ctx, cwd, home, trusted, false, "")
}

// UpdatePackages refreshes configured remote packages in the visible scopes.
func UpdatePackages(ctx context.Context, cwd, home string, trusted bool) error {
	return UpdatePackage(ctx, cwd, home, trusted, "")
}

// UpdatePackage refreshes one configured package by source identity. An empty
// source refreshes all configured remote packages in the visible scopes.
func UpdatePackage(ctx context.Context, cwd, home string, trusted bool, source string) error {
	return reconcilePackages(ctx, cwd, home, trusted, true, source)
}

func reconcilePackages(ctx context.Context, cwd, home string, trusted, update bool, target string) error {
	cwd, home, err := packageDirs(cwd, home)
	if err != nil {
		return err
	}
	dirs := []string{home}
	if trusted {
		dirs = append(dirs, filepath.Join(cwd, ProjectDir))
	}
	var identity string
	if target != "" {
		source, err := parsePackage(target, cwd)
		if err != nil {
			return err
		}
		identity = source.identity
	}
	var entries []packageEntry
	var diagnostics []error
	for index, dir := range dirs {
		settings, err := readSettings(dir)
		if err != nil {
			diagnostics = append(diagnostics, err)
			continue
		}
		configured, err := configuredPackages(settings, dir, index != 0)
		diagnostics = append(diagnostics, err)
		if update {
			entries = append(entries, configured...)
		} else {
			entries = mergePackages(entries, configured)
		}
	}
	found := target == ""
	updated := make(map[packageSource]bool)
	for _, entry := range entries {
		if target != "" && entry.parsed.identity != identity && entry.source != target {
			continue
		}
		found = true
		if update && (entry.parsed.kind == "local" || entry.parsed.pinnedNPM() || updated[entry.parsed]) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return errors.Join(errors.Join(diagnostics...), err)
		}
		_, err := installEntry(ctx, home, entry, update)
		updated[entry.parsed] = true
		diagnostics = append(diagnostics, err)
	}
	if !found {
		diagnostics = append(diagnostics, fmt.Errorf("no configured package matches %q", target))
	}
	return errors.Join(diagnostics...)
}

var exactNPMVersion = regexp.MustCompile(`^v?[0-9]+\.[0-9]+\.[0-9]+(?:-[A-Za-z0-9.-]+)?(?:\+[A-Za-z0-9.-]+)?$`)

func (source packageSource) pinnedNPM() bool {
	version, ok := strings.CutPrefix(source.target, source.npmName+"@")
	return source.kind == "npm" && ok && exactNPMVersion.MatchString(version)
}

func installEntry(ctx context.Context, home string, entry packageEntry, update bool) (pkg Package, err error) {
	if err := ctx.Err(); err != nil {
		return pkg, err
	}
	source := entry.parsed
	if source.kind == "local" {
		pkg, _, err := entry.resolve(home)
		return pkg, err
	}
	dir := source.cacheDir(home)
	pointer := filepath.Join(dir, "current.json")
	err = withLock(pointer, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		var resolveErr error
		pkg, _, resolveErr = entry.resolve(home)
		if resolveErr == nil && !update {
			return nil
		}
		var previous string
		if err := readJSON(pointer, &previous); err != nil {
			return err
		}
		stage, err := os.MkdirTemp(dir, "install-*")
		if err != nil {
			return err
		}
		installed := false
		defer func() {
			if !installed {
				os.RemoveAll(stage)
			}
		}()
		if err := source.download(ctx, stage); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// Check the new package before making it visible to readers.
		target := filepath.Join(stage, "repo")
		if source.kind == "npm" {
			target = filepath.Join(stage, "node_modules", filepath.FromSlash(source.npmName))
		}
		var manifest packageManifest
		if err := readJSON(filepath.Join(target, "package.json"), &manifest); err != nil {
			return err
		}
		if info, err := os.Stat(target); err != nil || !info.IsDir() {
			return fmt.Errorf("package source %q did not produce a package directory", entry.source)
		}
		if err := writeJSON(pointer, filepath.Base(stage)); err != nil {
			return err
		}
		installed = true
		// Keep the previous generation available to readers during refresh.
		generations, _ := filepath.Glob(filepath.Join(dir, "install-*"))
		for _, generation := range generations {
			if generation != stage && filepath.Base(generation) != previous {
				_ = os.RemoveAll(generation)
			}
		}
		pkg, _, err = entry.resolve(home)
		return err
	})
	return pkg, err
}

var npmFlags = []string{"install", "--ignore-scripts", "--no-audit", "--no-fund", "--omit=dev", "--legacy-peer-deps"}

func (source packageSource) download(ctx context.Context, stage string) error {
	if source.kind == "npm" {
		return packageCommand(ctx, stage, "npm", append(slices.Clone(npmFlags), "--", source.target)...)
	}
	if err := packageCommand(ctx, stage, "git", "-c", "core.hooksPath=/dev/null", "clone", "--", source.target, "repo"); err != nil {
		return err
	}
	repo := filepath.Join(stage, "repo")
	if source.ref != "" {
		args := []string{"-c", "core.hooksPath=/dev/null", "checkout", "--detach", source.ref}
		if err := packageCommand(ctx, repo, "git", args...); err != nil {
			args[len(args)-1] = "refs/remotes/origin/" + source.ref
			if fallback := packageCommand(ctx, repo, "git", args...); fallback != nil {
				return errors.Join(err, fallback)
			}
		}
	}
	var manifest packageManifest
	if err := readJSON(filepath.Join(repo, "package.json"), &manifest); err != nil {
		return err
	}
	if len(manifest.Dependencies)+len(manifest.OptionalDependencies) != 0 {
		return packageCommand(ctx, repo, "npm", npmFlags...)
	}
	return nil
}

func packageCommand(ctx context.Context, dir, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return fmt.Errorf("%s: %w: %s", name, err, strings.TrimSpace(string(output)))
	}
	return nil
}
