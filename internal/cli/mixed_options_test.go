package cli

import (
	"io"
	"slices"
	"testing"
)

func TestOptionsAfterPrompt(t *testing.T) {
	args := []string{"first", "--no-session", "--api-key", "test-key", "--tools", "read", "second", "--", "--no-tools"}
	want := []string{"first", "second", "--no-tools"}
	opts, err := parseOptions(args, io.Discard, "")
	if err != nil {
		t.Fatal(err)
	}
	if opts.apiKey != "test-key" || !opts.ephemeral || opts.tools != "read" || !slices.Equal(opts.args, want) {
		t.Fatal("options or prompt boundaries changed")
	}
}
