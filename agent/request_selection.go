package agent

import (
	"fmt"

	"github.com/tsukisic/gopi/internal/providercap"
)

// ModelSelector resolves a turn override against the provider's model catalog.
type ModelSelector interface {
	SelectModel(current string, model, thinking *string) (string, error)
}

func SelectModel(provider Provider, current string, model, thinking *string) (string, error) {
	if model == nil && thinking == nil {
		return current, nil
	}
	if selector, ok := providercap.Find[ModelSelector](provider); ok {
		return selector.SelectModel(current, model, thinking)
	}
	return "", fmt.Errorf("provider does not support model selection")
}

// SelectTools resolves a turn's ordered tool names against its pinned catalog.
func SelectTools[T any](catalog []T, names *[]string, nameOf func(T) string) ([]T, error) {
	if names == nil {
		return catalog, nil
	}
	available := make(map[string]T, len(catalog))
	for _, tool := range catalog {
		available[nameOf(tool)] = tool
	}
	selected := make([]T, 0, len(*names))
	for _, name := range *names {
		tool, ok := available[name]
		if !ok {
			return nil, fmt.Errorf("tool %q is unavailable or already selected", name)
		}
		selected = append(selected, tool)
		delete(available, name)
	}
	return selected, nil
}

// ModelRouteVersion identifies the selected route across a durable reopen.
func ModelRouteVersion(provider Provider, selector string) string {
	if versioner, ok := providercap.Find[interface{ ModelRouteVersion(string) string }](provider); ok {
		return versioner.ModelRouteVersion(selector)
	}
	return ""
}
