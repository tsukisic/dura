package provider

import (
	"net/http"
	"slices"
	"strings"
)

func responseHookHeaders(header http.Header) map[string][]string {
	result := make(map[string][]string, len(header))
	for name, values := range header {
		switch lower := strings.ToLower(name); lower {
		case "set-cookie", "authorization", "proxy-authorization", "x-api-key":
		default:
			result[lower] = slices.Clone(values)
		}
	}
	return result
}
