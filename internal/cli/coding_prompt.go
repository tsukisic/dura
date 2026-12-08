package cli

import (
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/internal/toolruntime"
)

// defaultCodingPrompt delegates to Dura's shared lightweight harness prompt.
func defaultCodingPrompt(tools []agent.Tool) string {
	return toolruntime.DefaultHarnessPrompt(tools)
}
