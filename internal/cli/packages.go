package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
)

func isPackageCommand(name string) bool {
	return slices.Contains([]string{"install", "remove", "uninstall", "list", "update", "config"}, name)
}

func packageCommand(ctx context.Context, opts options, cwd, home string, in, out *os.File) (bool, error) {
	args := opts.args
	if len(args) == 0 || !isPackageCommand(args[0]) {
		return false, nil
	}
	command := args[0]
	f := flag.NewFlagSet("gopi "+command, flag.ContinueOnError)
	f.SetOutput(out)
	var project, self, extensions, models, all, force bool
	var extension string
	if command != "update" {
		f.BoolVar(&project, "local", false, "use project settings")
		f.BoolVar(&project, "l", false, "use project settings")
	} else {
		f.BoolVar(&self, "self", false, "update GoPi")
		f.BoolVar(&extensions, "extensions", false, "update configured packages")
		f.BoolVar(&models, "models", false, "refresh the public model catalog")
		f.BoolVar(&all, "all", false, "update GoPi and configured packages")
		f.BoolVar(&force, "force", false, "reinstall GoPi")
		f.StringVar(&extension, "extension", "", "update one configured package")
	}
	f.BoolVar(&opts.offline, "offline", opts.offline, "use local resources")
	f.BoolVar(&opts.approve, "approve", opts.approve, "trust project configuration")
	f.BoolVar(&opts.approve, "a", opts.approve, "trust project configuration")
	f.BoolVar(&opts.ignoreProject, "no-approve", opts.ignoreProject, "ignore project configuration")
	f.BoolVar(&opts.ignoreProject, "na", opts.ignoreProject, "ignore project configuration")
	// Package commands accept flags on either side of their source.
	var flags, operands []string
	for i := 1; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			operands = append(operands, args[i+1:]...)
			break
		}
		if strings.HasPrefix(arg, "-") {
			flags = append(flags, arg)
			if (arg == "--extension" || arg == "-extension") && i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				i++
				flags = append(flags, args[i])
			}
		} else {
			operands = append(operands, arg)
		}
	}
	if err := f.Parse(append(append(flags, "--"), operands...)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return true, nil
		}
		return true, err
	}
	if opts.approve && opts.ignoreProject {
		return true, errors.New("choose either --approve or --no-approve")
	}
	trusted, err := opts.effectiveTrust(cwd, home)
	if err != nil {
		return true, err
	}
	if project && !trusted {
		return true, resources.ErrUntrusted
	}
	switch command {
	case "config":
		if f.NArg() != 0 {
			return true, errors.New("usage: gopi config [--local]")
		}
		return true, runPackageConfig(ctx, cwd, home, trusted, project, in, out)
	case "list":
		if f.NArg() != 0 {
			return true, errors.New("usage: gopi list [--local]")
		}
		r, err := resources.Load(cwd, home, trusted)
		if err != nil {
			return true, err
		}
		for _, pkg := range r.Packages {
			if project && !pkg.Project {
				continue
			}
			scope := "user"
			if pkg.Project {
				scope = "project"
			}
			if _, err := fmt.Fprintf(out, "%s\t%s\t%s\n", scope, pkg.Source, pkg.Path); err != nil {
				return true, err
			}
		}
		return true, errors.Join(r.Diagnostics...)
	case "update":
		source := f.Arg(0)
		if f.NArg() > 1 || (extension != "" && source != "") {
			return true, errors.New("update accepts one package source")
		}
		if source == "self" || source == "pi" || source == "gopi" {
			self, source = true, ""
		}
		if extension != "" {
			source = extension
		}
		if (all && (self || extensions || models || source != "")) ||
			(models && (self || extensions || source != "" || force)) ||
			(source != "" && (self || extensions || force)) || (force && extensions && !self) {
			return true, errors.New("conflicting update targets or --force without a GoPi update")
		}
		if opts.offline {
			_, err := fmt.Fprintln(out, "Skipped updates in offline mode")
			return true, err
		}
		if models {
			count, err := provider.RefreshModelCache(ctx, home, modelConfigPaths(cwd, home, trusted)...)
			if err != nil {
				return true, err
			}
			_, err = fmt.Fprintf(out, "Model catalog refreshed (%d available models)\n", count)
			return true, err
		}
		if all || extensions || source != "" {
			if err := resources.UpdatePackage(ctx, cwd, home, trusted, source); err != nil {
				return true, err
			}
			if _, err := fmt.Fprintln(out, "Package update complete"); err != nil {
				return true, err
			}
		}
		if all || self || (!extensions && source == "") {
			message, err := updateSelf(ctx, force)
			if err != nil {
				return true, err
			}
			_, err = fmt.Fprintln(out, message)
			return true, err
		}
		return true, nil
	default:
		if f.NArg() != 1 {
			return true, fmt.Errorf("usage: gopi %s [--local] SOURCE", command)
		}
		if command != "install" {
			return true, resources.Remove(cwd, home, f.Arg(0), project, trusted)
		}
		install := resources.Install
		if opts.offline {
			install = resources.InstallCached
		}
		pkg, err := install(ctx, cwd, home, f.Arg(0), project, trusted)
		if err != nil {
			return true, err
		}
		_, err = fmt.Fprintln(out, pkg.Path)
		return true, err
	}
}
