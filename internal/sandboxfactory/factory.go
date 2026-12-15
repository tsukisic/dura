// Package sandboxfactory assembles the confined tool runtime shared by root
// sessions and their children.
package sandboxfactory

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/filejournal"
)

type Config struct {
	Policy  codingtools.SandboxPolicy
	Names   []string
	Journal *filejournal.Journal
	Runner  func(codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error)
}

type Runtime struct {
	Backend                    *codingtools.RestrictedHostBackend
	Names                      []string
	Tools                      []agent.Tool
	ReadOnlySandboxUnavailable bool
}

func Build(ctx context.Context, cfg Config) (_ Runtime, err error) {
	if err := ctx.Err(); err != nil {
		return Runtime{}, err
	}
	p := cfg.Policy
	var runner codingtools.CommandRunner
	names := cfg.Names
	unavailable := false
	if slices.Contains(names, "bash") {
		norm, err := codingtools.NormalizeSandboxPolicy(p)
		if err != nil {
			return Runtime{}, err
		}
		newRunner := cfg.Runner
		if newRunner == nil {
			newRunner = codingtools.NewOSSandboxRunner
		}
		runner, err = newRunner(norm)
		if err != nil {
			if runner != nil {
				if closeErr := runner.Close(); closeErr != nil {
					return Runtime{}, errors.Join(err, closeErr)
				}
				runner = nil
			}
			if !p.ReadOnly || !errors.Is(err, codingtools.ErrSandboxUnsupported) {
				return Runtime{}, err
			}
			unavailable = true
			names = slices.DeleteFunc(slices.Clone(names), func(name string) bool { return name == "bash" })
		} else if runner == nil {
			return Runtime{}, fmt.Errorf("%w: sandbox factory returned no runner", codingtools.ErrSandboxUnavailable)
		}
	}
	backend, err := codingtools.NewRestrictedHostBackendWithSandbox(p.Root, p.ReadOnly, runner, p)
	if err != nil {
		if runner != nil {
			err = errors.Join(err, runner.Close())
		}
		return Runtime{}, err
	}
	var built []agent.Tool
	if len(names) != 0 {
		built, err = codingtools.NewWithBackend(backend, names)
		if err != nil {
			return Runtime{}, errors.Join(err, backend.Close())
		}
	}
	built = filejournal.Wrap(built, cfg.Journal.Scoped(backend.Root(), backend.ResolveAuthorizedWriteTarget))
	return Runtime{Backend: backend, Names: names, Tools: built, ReadOnlySandboxUnavailable: unavailable}, nil
}

// ProtectedPaths resolves session storage paths even when the database is
// located under a child working directory.
func ProtectedPaths(ctx context.Context, db, journalDir string) ([]string, error) {
	var paths []string
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if db != "" {
		var err error
		paths, err = durable.DatabaseProtectedPaths(ctx, db)
		if err != nil {
			return nil, err
		}
	}
	if journalDir != "" {
		abs, err := filepath.Abs(journalDir)
		if err != nil {
			return nil, err
		}
		paths = append(paths, abs)
	}
	return paths, nil
}
