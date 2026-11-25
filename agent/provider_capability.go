package agent

// FindProviderCapability discovers optional capabilities through transparent provider wrappers.
func FindProviderCapability[T any](provider any) (T, bool) {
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
