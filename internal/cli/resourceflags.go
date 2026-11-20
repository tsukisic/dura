package cli

import (
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strings"

	"github.com/tsukisic/gopi/resources"
)

type resourceOptions struct {
	extensions, skills, prompts, themes                  []string
	noSkills, noPrompts, noThemes, noContext, noBuiltins bool
	approve, ignoreProject, verbose                      bool
	selectedTheme                                        string
	appendSystem                                         []string
}

func (o *options) resourceFlags(f *flag.FlagSet) {
	for _, r := range []struct {
		flag string
		dst  *[]string
	}{{"extension", &o.extensions}, {"e", &o.extensions}, {"skill", &o.skills}, {"prompt-template", &o.prompts}, {"theme", &o.themes}} {
		f.Func(r.flag, "load an additional "+r.flag+" path (repeatable)", func(path string) error {
			if path == "" {
				return errors.New("resource path is empty")
			}
			*r.dst = append(*r.dst, path)
			return nil
		})
	}
	f.StringVar(&o.selectedTheme, "use-theme", "", "select initial theme")
	f.Func("append-system-prompt", "append system text or a file (repeatable)", func(value string) error {
		o.appendSystem = append(o.appendSystem, value)
		return nil
	})
	f.BoolVar(&o.noContext, "no-context-files", false, "omit project instruction files")
	f.BoolVar(&o.noContext, "nc", false, "omit project instruction files")
	f.BoolVar(&o.noSkills, "no-skills", false, "skip discovered skills")
	f.BoolVar(&o.noSkills, "ns", false, "skip discovered skills")
	f.BoolVar(&o.noPrompts, "no-prompt-templates", false, "skip discovered prompt templates")
	f.BoolVar(&o.noPrompts, "np", false, "skip discovered prompt templates")
	f.BoolVar(&o.noThemes, "no-themes", false, "skip discovered themes")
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
		return text, nil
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
	if o.noThemes {
		r.Themes = nil
	}
	if o.noPrompts {
		r.Prompts = nil
	}
	if err := o.addExtensionPaths(r); err != nil {
		return nil, err
	}
	for _, item := range []struct {
		kind  string
		paths []string
	}{{"skills", o.skills}, {"prompts", o.prompts}, {"themes", o.themes}} {
		for _, path := range item.paths {
			if err := r.AddPath(item.kind, path); err != nil {
				return nil, err
			}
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

func (o options) addExtensionPaths(r *resources.Resources) error {
	if o.noExtensions {
		r.Extensions = nil
	}
	for _, path := range o.extensions {
		if path == "builtin:mcp" {
			continue
		}
		if err := r.AddPath("extensions", path); err != nil {
			return err
		}
	}
	return nil
}

func (o options) skipMCP() bool {
	if o.noMCP {
		return true
	}
	if !o.noExtensions {
		return false
	}
	for _, p := range o.extensions {
		if filepath.Clean(p) == "builtin:mcp" {
			return false
		}
	}
	return true
}

func (o options) effectiveTrust(cwd, home string) (bool, error) {
	state, _, err := o.resolveProjectTrust(cwd, home)
	return state == trustAllowed, err
}
