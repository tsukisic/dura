package provider

func (c Config) openAIEffort() string {
	if c.ReasoningEffort != "" {
		return c.ReasoningEffort
	}
	switch c.Thinking {
	case ThinkingOff:
		return "none"
	case ThinkingMax:
		return "xhigh"
	default:
		return string(c.Thinking)
	}
}

func (c Config) deepSeekEffort() string {
	if c.ReasoningEffort != "" {
		return c.ReasoningEffort
	}
	switch c.Thinking {
	case ThinkingXHigh, ThinkingMax:
		return "max"
	case ThinkingMinimal, ThinkingLow:
		return "low"
	default:
		return "high"
	}
}
