package providercap

import "github.com/tsukisic/dura/agent"

// Find discovers optional capabilities through transparent provider wrappers.
func Find[T any](provider any) (T, bool) {
	return agent.FindProviderCapability[T](provider)
}

// ModelRouteVersion identifies the selected route across a durable reopen.
func ModelRouteVersion(provider any, selector string) string {
	if versioner, ok := Find[interface{ ModelRouteVersion(string) string }](provider); ok {
		return versioner.ModelRouteVersion(selector)
	}
	return ""
}
