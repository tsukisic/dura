package autocomplete

import (
	"context"
	"testing"

	"github.com/tsukisic/dura/sdk"
)

type stubHostCommands struct {
	names []string
}

func (s stubHostCommands) Names() []string { return s.names }
func (s stubHostCommands) Run(_ context.Context, _, _ string) (string, error) {
	return "", nil
}

func TestCommandDescriptionAndSkillAutocompleteFallback(t *testing.T) {
	if got := CommandDescription("mode"); got == "" {
		t.Fatal("expected description for built-in command mode")
	}
	if got := CommandDescription("skill:demo"); got != "Run skill demo" {
		t.Fatalf("CommandDescription(skill:demo) = %q, want %q", got, "Run skill demo")
	}
	if got := CommandDescription("skill:"); got != "" {
		t.Fatalf("CommandDescription(skill:) = %q, want empty", got)
	}

	items := Builtin(Input{Draft: "/skill:"}, nil, []sdk.Commands{stubHostCommands{names: []string{"skill:demo", "mode"}}})
	if len(items) != 1 {
		t.Fatalf("expected 1 skill item, got %+v", items)
	}
	if items[0].Value != "/skill:demo" || items[0].Description != "Run skill demo" {
		t.Fatalf("unexpected skill autocomplete item: %+v", items[0])
	}

	if got := CommandDescription("rewind"); got == "" {
		t.Fatal("expected description for built-in command rewind")
	}
	rewItems := Builtin(Input{Draft: "/rew"}, nil, []sdk.Commands{stubHostCommands{names: []string{"rewind", "mode"}}})
	if len(rewItems) != 1 || rewItems[0].Value != "/rewind" || rewItems[0].Description == "" {
		t.Fatalf("unexpected rewind autocomplete items: %+v", rewItems)
	}
}
