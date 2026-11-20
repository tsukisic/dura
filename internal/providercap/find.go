package providercap

// Find discovers optional hooks through transparent provider wrappers.
func Find[T any](provider any) (T, bool) {
	for provider != nil {
		if capability, ok := provider.(T); ok {
			return capability, true
		}
		wrapper, ok := provider.(interface{ ProviderBase() any })
		if !ok {
			break
		}
		provider = wrapper.ProviderBase()
	}
	var zero T
	return zero, false
}

// Deferred resolves the optional capability for the selected route.
func Deferred[T any](provider any, model string) T {
	if capability, ok := Find[interface{ DeferredProviderFor(string) T }](provider); ok {
		return capability.DeferredProviderFor(model)
	}
	capability, _ := Find[T](provider)
	return capability
}
