package providercap

import "github.com/tsukisic/gopi/agent"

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

// Deferred resolves the optional capability for the selected route.
func Deferred[T any](provider any, model string) T {
	if capability, ok := Find[interface{ DeferredProviderFor(string) T }](provider); ok {
		return capability.DeferredProviderFor(model)
	}
	capability, _ := Find[T](provider)
	return capability
}
