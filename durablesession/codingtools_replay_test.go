package durablesession

import (
	"fmt"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
)

func TestCodingToolReplayFingerprint(t *testing.T) {
	t.Parallel()
	// Fingerprints captured with ReplayPolicy before codingtools was decoupled.
	tests := []struct {
		name        string
		policy      durable.ReplayPolicy
		fingerprint string
	}{
		{"read", durable.ReplaySafe, "665728c36d0b05d657303b682581721b2de48050405d3f389fb9b2a26cf3fb37"},
		{"edit", durable.ReplayUnsafe, "d6d690cbd5fd73eee9d51341e9046603e985dd5dc7ec6629c2f744af976a959a"},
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
	t.Parallel()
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
