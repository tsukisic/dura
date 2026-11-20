package resources

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// ProjectDir names the configuration directory relative to the working directory.
const ProjectDir = ".gopi"

var ErrUntrusted = errors.New("project resources require trust")

func canonicalDir(path string) (string, error) {
	if path == "" {
		return "", errors.New("resources: directory is required")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(absolute)
}

// TrustDecision identifies the directory that supplied a saved trust decision.
type TrustDecision struct {
	Path    string
	Trusted bool
}

// FindTrust returns the closest saved decision for cwd or one of its parents.
func FindTrust(cwd, home string) (*TrustDecision, error) {
	cwd, err := canonicalDir(cwd)
	if err != nil {
		return nil, err
	}
	if home == "" {
		return nil, errors.New("resources: agent home is required")
	}
	var decisions map[string]*bool
	if err := readJSON(filepath.Join(home, "trust.json"), &decisions); err != nil {
		return nil, err
	}
	for _, dir := range ancestors(cwd) {
		if decision := decisions[dir]; decision != nil {
			return &TrustDecision{Path: dir, Trusted: *decision}, nil
		}
	}
	return nil, nil
}

// LookupTrust returns the closest saved decision for cwd or one of its parents.
func LookupTrust(cwd, home string) (trusted, found bool, err error) {
	decision, err := FindTrust(cwd, home)
	if decision == nil {
		return false, false, err
	}
	return decision.Trusted, true, nil
}

// SetTrust saves a decision for the canonical working directory.
func SetTrust(cwd, home string, trusted bool) error {
	return saveTrust(cwd, home, trusted, false)
}

// TrustParent trusts the parent and removes the child's saved override atomically.
func TrustParent(cwd, home string) error {
	return saveTrust(cwd, home, true, true)
}

func saveTrust(cwd, home string, trusted, parent bool) error {
	cwd, err := canonicalDir(cwd)
	if err != nil {
		return err
	}
	if home == "" {
		return errors.New("resources: agent home is required")
	}
	target := cwd
	if parent {
		target = filepath.Dir(cwd)
		if target == cwd {
			return errors.New("project directory has no parent")
		}
	}
	path := filepath.Join(home, "trust.json")
	return withLock(path, func() error {
		decisions := make(map[string]*bool)
		if err := readJSON(path, &decisions); err != nil {
			return err
		}
		if decisions == nil {
			decisions = make(map[string]*bool)
		}
		decisions[target] = &trusted
		if parent {
			delete(decisions, cwd)
		}
		return writeJSON(path, decisions)
	})
}

// HasProjectResources reports whether cwd contains resources covered by trust.
func HasProjectResources(cwd, home string) (bool, error) {
	cwd, err := canonicalDir(cwd)
	if err != nil {
		return false, err
	}
	root := filepath.Join(cwd, ProjectDir)
	paths := projectAgentsSkillDirs(cwd, userAgentsSkillDir())
	userConfig, err := canonicalDir(home)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if root != userConfig {
		for _, name := range []string{"settings.json", "keybindings.json", "mcp.json", "models.json", "skills", "prompts", "themes", "extensions", "SYSTEM.md", "APPEND_SYSTEM.md"} {
			paths = append(paths, filepath.Join(root, name))
		}
	}
	for _, path := range paths {
		if _, err := os.Lstat(path); err == nil {
			return true, nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
	}
	return false, nil
}

func ancestors(directory string) []string {
	var dirs []string
	for {
		dirs = append(dirs, directory)
		parent := filepath.Dir(directory)
		if parent == directory {
			return dirs
		}
		directory = parent
	}
}

func readJSON(path string, target any) error {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := json.Unmarshal(stripBOM(data), target); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	file, err := os.CreateTemp(dir, ".gopi-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err := file.Write(append(data, '\n')); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

// Keeping the lock file in place lets concurrent CLI processes share one inode.
func withLock(path string, action func() error) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	for {
		err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err != nil {
		return err
	}
	return action()
}
