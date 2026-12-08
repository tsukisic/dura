package daemon

import (
	"testing"

	"github.com/tsukisic/dura/internal/policy"
)

func TestDecodeRunPoliciesPreservesDockerBackendOnLegacySandboxRow(t *testing.T) {
	dockerSnap, err := (policy.EffectivePolicy{
		Version:        policy.PolicySnapshotVersion,
		SandboxMode:    policy.SandboxWorkspaceWrite,
		SandboxBackend: policy.BackendDocker,
		AgentsEnabled:  true,
	}).MarshalSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	activePol, pendingPol := decodeRunPolicies(SupervisedRun{
		PolicySnapshotVersion: policy.PolicySnapshotVersion,
		ActiveExecMode:        "sandbox",
		ActivePolicyJSON:      dockerSnap,
		PendingExecMode:       "sandbox",
		PendingPolicyJSON:     dockerSnap,
	})
	if activePol == nil || activePol.SandboxBackend != policy.BackendDocker || activePol.SandboxMode != policy.SandboxWorkspaceWrite {
		t.Fatalf("active legacy sandbox row with docker snapshot lost docker backend: %+v", activePol)
	}
	if pendingPol == nil || pendingPol.SandboxBackend != policy.BackendDocker || pendingPol.SandboxMode != policy.SandboxWorkspaceWrite {
		t.Fatalf("pending legacy sandbox row with docker snapshot lost docker backend: %+v", pendingPol)
	}
}
