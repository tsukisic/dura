package durablesession

import (
	"fmt"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
)

func TestCodingToolReplayFingerprint(t *testing.T) {
	// Fingerprints captured with ReplayPolicy before codingtools was decoupled.
	tests := []struct {
		name        string
		policy      durable.ReplayPolicy
		fingerprint string
	}{
		{"read", durable.ReplaySafe, "665728c36d0b05d657303b682581721b2de48050405d3f389fb9b2a26cf3fb37"},
		{"grep", durable.ReplaySafe, "3d55f98759565a6d40a14ba71fcb57f15544e44c4be9ae4783121e08744c3a5a"},
		{"find", durable.ReplaySafe, "fb909f562fc6bfaf9c3d09a7e5a90a7eb24c9b50b5d485834bc6d30d087466c0"},
		{"ls", durable.ReplaySafe, "43e6a97b94291669bc3468ccd8012c7e8735c11bf9d07b1e95e65cac9e3bf9de"},
		{"write", durable.ReplayUnsafe, "e63783324359feafeaad0cee9e3baeb9951db4d714b5577c492a7e1bb9ca212e"},
		{"edit", durable.ReplayUnsafe, "d11e75cd411a970a62cbb01a6b7faf9720f3f2859a73385b89dbeafd462a50ac"},
		{"bash", durable.ReplayUnsafe, "4983faf86046d03474510ca6a9dc914f9b51f5bb7dc7a0a0861e37fe06a6f352"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tools, err := codingtools.New("/gopi-fingerprint-fixture", []string{test.name})
			if err != nil {
				t.Fatal(err)
			}
			binding, err := bindTool(tools[0])
			if err != nil {
				t.Fatal(err)
			}
			declaration := binding.declaration
			if declaration.Replay != test.policy {
				t.Errorf("replay policy = %s, want %s", declaration.Replay, test.policy)
			}
			if got := fmt.Sprintf("%x", declaration.Fingerprint); got != test.fingerprint {
				t.Errorf("fingerprint = %s, want %s", got, test.fingerprint)
			}
		})
	}
}

type dualReplayPolicyTool struct{ agent.Tool }

func (dualReplayPolicyTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplayUnsafe }
func (dualReplayPolicyTool) ReplaySafe() bool                   { return true }

func TestBindToolReplayPolicyPrecedence(t *testing.T) {
	tools, err := codingtools.New(t.TempDir(), []string{"read"})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		tool agent.Tool
	}{
		{"explicit durable policy overrides ReplaySafe", dualReplayPolicyTool{tools[0]}},
		{"no declaration defaults to unsafe", struct{ agent.Tool }{tools[0]}},
	} {
		t.Run(test.name, func(t *testing.T) {
			binding, err := bindTool(test.tool)
			if err != nil {
				t.Fatal(err)
			}
			if binding.declaration.Replay != durable.ReplayUnsafe {
				t.Errorf("replay policy = %s, want %s", binding.declaration.Replay, durable.ReplayUnsafe)
			}
		})
	}
}
