package resources

import (
	"fmt"
	"path/filepath"
)

// AddPath adds explicit process-scoped resources after normal discovery.
func (r *Resources) AddPath(kind, path string) error {
	switch kind {
	case "themes", "extensions", "skills", "prompts":
	default:
		return fmt.Errorf("unknown resource kind %q", kind)
	}
	if !filepath.IsAbs(path) {
		path = filepath.Join(r.CWD, path)
	}
	files, err := discover(kind, path)
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return fmt.Errorf("%s contains no %s", path, kind)
	}
	before := len(r.Diagnostics)
	for _, file := range files {
		r.loadResource(kind, file, true)
	}
	if len(r.Diagnostics) > before {
		return r.Diagnostics[before]
	}
	return nil
}
