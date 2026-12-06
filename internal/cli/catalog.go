package cli

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/tsukisic/dura/resources"
)

func splitSelection(text string) []string {
	var names []string
	for _, name := range strings.Split(text, ",") {
		if name = strings.TrimSpace(name); name != "" {
			names = append(names, name)
		}
	}
	return names
}

func toolSelection(opts options, res *resources.Resources) ([]string, error) {
	if !opts.toolsExplicit {
		if raw, ok := res.Settings["defaultTools"]; ok {
			var configured []string
			if err := json.Unmarshal(raw, &configured); err != nil {
				return nil, fmt.Errorf("defaultTools: %w", err)
			}
			if configured != nil {
				return configured, nil
			}
		}
		return nil, nil
	}
	return splitSelection(opts.tools), nil
}
