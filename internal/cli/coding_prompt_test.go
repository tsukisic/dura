package cli

import (
	"strings"
	"testing"

	"github.com/tsukisic/gopi/codingtools"
)

func TestCodingPromptReflectsSelectedTools(t *testing.T) {
	build := func(names []string) string {
		t.Helper()
		tools, err := codingtools.New(t.TempDir(), names)
		if err != nil {
			t.Fatal(err)
		}
		return defaultCodingPrompt(tools)
	}
	standard := build(nil)
	if !strings.Contains(standard, "- edit:") || !strings.Contains(standard, "Use bash for listing") {
		t.Fatal(standard)
	}
	readOnly := build([]string{"read", "grep"})
	if !strings.Contains(readOnly, "- grep:") || strings.Contains(readOnly, "Use bash") || strings.Contains(readOnly, "- edit:") {
		t.Fatal(readOnly)
	}
}
