package cli

import (
	"io"
	"slices"
	"testing"
)

func TestOptionsAfterPrompt(t *testing.T) {
	args := []string{"first", "--no-session", "--api-key", "test-key", "--tools", "read", "second", "--", "--no-tools"}
	want := []string{"first", "second", "--no-tools"}
	before, _, err := bootstrapOptions(args)
	if err != nil {
		t.Fatal(err)
	}
	after, err := parseOptions(args, io.Discard, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, opts := range []options{before, after} {
		if opts.apiKey != "test-key" || !opts.ephemeral || opts.tools != "read" || !slices.Equal(opts.args, want) {
			t.Fatal("options or prompt boundaries changed")
		}
	}
}
