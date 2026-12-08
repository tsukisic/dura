package cli

import (
	"errors"
	"flag"
	"os"
	"strings"

	"github.com/tsukisic/dura/resources"
)

type resourceOptions struct {
	skills                          []string
	noSkills, noContext, noBuiltins bool
	approve, ignoreProject, verbose bool
	appendSystem                    []string
}

func (o *options) resourceFlags(f *flag.FlagSet) {
	f.Func("skill", "load an additional skill path (repeatable)", func(path string) error {
		if path == "" {
			return errors.New("resource path is empty")
		}
		o.skills = append(o.skills, path)
		return nil
	})
	f.Func("append-system-prompt", "append system text or a file (repeatable)", func(value string) error {
		o.appendSystem = append(o.appendSystem, value)
		return nil
	})
	f.BoolVar(&o.noContext, "no-context-files", false, "omit project instruction files")
	f.BoolVar(&o.noContext, "nc", false, "omit project instruction files")
	f.BoolVar(&o.noSkills, "no-skills", false, "skip discovered skills")
	f.BoolVar(&o.noSkills, "ns", false, "skip discovered skills")
	f.BoolVar(&o.noBuiltins, "no-builtin-tools", false, "disable built-in coding tools")
	f.BoolVar(&o.approve, "approve", false, "trust project resources for this invocation")
	f.BoolVar(&o.approve, "a", false, "trust project resources for this invocation")
	f.BoolVar(&o.ignoreProject, "no-approve", false, "ignore trust-gated project resources for this invocation")
	f.BoolVar(&o.ignoreProject, "na", false, "ignore trust-gated project resources for this invocation")
	f.BoolVar(&o.verbose, "verbose", false, "report discovered resources on stderr")
}

func promptText(text string) (string, error) {
	if text == "" || strings.ContainsAny(text, "\r\n") {
		return text, nil
	}
	stat, err := os.Stat(text)
	if err != nil || !stat.Mode().IsRegular() {
		return text, nil //nolint:nilerr // non-existent path means text is a literal prompt rather than a file path
	}
	data, err := os.ReadFile(text)
	return strings.TrimPrefix(string(data), "\ufeff"), err
}

func (o options) loadResources(cwd, home string) (*resources.Resources, error) {
	trusted, err := o.effectiveTrust(cwd, home)
	if err != nil {
		return nil, err
	}
	r, err := o.loadResourceInventory(cwd, home, trusted)
	if err != nil {
		return nil, err
	}
	for _, path := range o.skills {
		if err := r.AddPath("skills", path); err != nil {
			return nil, err
		}
	}
	if o.system != "" {
		r.System, err = promptText(o.system)
		if err != nil {
			return nil, err
		}
	}
	if len(o.appendSystem) != 0 {
		r.AppendSystem = ""
	}
	for _, part := range o.appendSystem {
		text, err := promptText(part)
		if err != nil {
			return nil, err
		}
		if r.AppendSystem != "" {
			r.AppendSystem += "\n\n"
		}
		r.AppendSystem += text
	}
	return r, nil
}

func (o options) loadResourceInventory(cwd, home string, trusted bool) (*resources.Resources, error) {
	return resources.LoadWithOptions(cwd, home, trusted, resources.LoadOptions{NoContextFiles: o.noContext, NoSkills: o.noSkills})
}

func (o options) effectiveTrust(cwd, home string) (bool, error) {
	state, _, err := o.resolveProjectTrust(cwd, home)
	return state == trustAllowed, err
}
