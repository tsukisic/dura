package toolruntime

import (
	"context"
	"slices"

	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/internal/procmanager"
)

// BeginProcessPolicySwitch drains processes outside the candidate policy and
// blocks new starts until the caller releases the transition.
func BeginProcessPolicySwitch(ctx context.Context, processes *procmanager.Manager, root string, previous policy.EffectivePolicy, next *Candidate) (func(), error) {
	if processes == nil || root == "" {
		return func() {}, nil
	}
	nextNetwork := next.Policy.SandboxMode == policy.SandboxDangerFullAccess || next.Policy.NetworkAccess
	release := processes.BlockStarts(root)
	err := processes.Stop(ctx, root, func(info procmanager.Info) bool {
		return !slices.Contains(next.AllowedBuiltins, "bash") ||
			policy.SandboxModeRank(policy.SandboxMode(info.Sandbox)) > policy.SandboxModeRank(next.Policy.SandboxMode) ||
			(info.Network && !nextNetwork) ||
			(info.Sandbox != "danger-full-access" && !slices.Equal(previous.ReadableRoots, next.Policy.ReadableRoots))
	})
	if err != nil {
		release()
		return nil, err
	}
	return release, nil
}
