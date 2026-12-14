package toolruntime

import (
	"path/filepath"

	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/resources"
)

func ModelConfigPaths(cwd, home string, trusted bool) []string {
	paths := []string{provider.ModelConfigPath(home)}
	if trusted {
		paths = append(paths, provider.ModelConfigPath(filepath.Join(cwd, resources.ProjectDir)))
	}
	return paths
}
