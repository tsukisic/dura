package daemon

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/internal/policy"
)

func TestResolveSessionPolicy_OpenSandboxSnapshotReconciliation(t *testing.T) {
	home := t.TempDir()
	cwd := t.TempDir()

	userConn := policy.OpenSandboxConnection{
		Domain:         "127.0.0.1:8080",
		Protocol:       "http",
		Image:          "ubuntu:24.04",
		TimeoutSeconds: 180,
	}
	rawSettings, err := json.Marshal(map[string]any{
		"openSandbox": map[string]any{
			"enabled":        true,
			"domain":         userConn.Domain,
			"protocol":       userConn.Protocol,
			"image":          userConn.Image,
			"timeoutSeconds": userConn.TimeoutSeconds,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, "settings.json"), rawSettings, 0o644); err != nil {
		t.Fatal(err)
	}

	factory := NewStandardSessionFactory(StandardFactoryConfig{HomeDir: home})

	t.Run("queue_cannot_enable_openSandbox_via_persisted_policy", func(t *testing.T) {
		pol := policy.EffectivePolicy{
			Version:     policy.PolicySnapshotVersion,
			SandboxMode: policy.SandboxWorkspaceWrite,
			OpenSandbox: &policy.OpenSandboxPolicy{Enabled: true, ConfigHash: userConn.ConfigHash()},
		}
		res, err := factory.resolveSessionPolicy(SessionOpenParams{
			Source: "queue",
			Policy: &pol,
		}, cwd)
		if err != nil {
			t.Fatalf("resolveSessionPolicy(queue): %v", err)
		}
		if res.Policy.OpenSandbox != nil || res.OpenSandboxConnection != nil {
			t.Fatalf("queue must strip OpenSandbox, got policy=%+v conn=%+v", res.Policy.OpenSandbox, res.OpenSandboxConnection)
		}
	})

	t.Run("acp_snapshot_hash_mismatch_rejected", func(t *testing.T) {
		pol := policy.EffectivePolicy{
			Version:     policy.PolicySnapshotVersion,
			SandboxMode: policy.SandboxWorkspaceWrite,
			OpenSandbox: &policy.OpenSandboxPolicy{Enabled: true, ConfigHash: "mismatch-hash"},
		}
		_, err := factory.resolveSessionPolicy(SessionOpenParams{
			Source: "acp",
			Policy: &pol,
		}, cwd)
		if err == nil || !strings.Contains(err.Error(), "configHash") {
			t.Fatalf("expected configHash mismatch error, got %v", err)
		}
	})

	t.Run("acp_snapshot_matching_hash_binds_user_connection", func(t *testing.T) {
		pol := policy.EffectivePolicy{
			Version:     policy.PolicySnapshotVersion,
			SandboxMode: policy.SandboxWorkspaceWrite,
			OpenSandbox: &policy.OpenSandboxPolicy{Enabled: true, ConfigHash: userConn.ConfigHash()},
		}
		res, err := factory.resolveSessionPolicy(SessionOpenParams{
			Source: "acp",
			Policy: &pol,
		}, cwd)
		if err != nil {
			t.Fatalf("resolveSessionPolicy(acp match): %v", err)
		}
		if res.Policy.OpenSandbox == nil || !res.Policy.OpenSandbox.Enabled {
			t.Fatalf("expected OpenSandbox enabled, got %+v", res.Policy.OpenSandbox)
		}
		if res.OpenSandboxConnection == nil || res.OpenSandboxConnection.Domain != userConn.Domain {
			t.Fatalf("unexpected OpenSandboxConnection: %+v", res.OpenSandboxConnection)
		}
	})
}

func TestCheckRecoverySafety_AutoContinuesUnsettledSandboxExecReplayUnsafeIntent(t *testing.T) {
	res := CheckRecoverySafety(context.Background(), SafetyCheckInput{
		Raw: durable.RawInspection{
			Exists: true,
			Tools: []durable.RawToolRecord{
				{
					TaskID:        1,
					Key:           "call-os-1",
					IntentID:      "intent-sandbox-1",
					Name:          policy.OpenSandboxToolName,
					Arguments:     json.RawMessage(`{"command":"pytest -q"}`),
					PartialOutput: "running test 1...\n",
					ReplayPolicy:  durable.ReplayUnsafe,
					Status:        durable.ToolIntentStatus,
				},
			},
		},
	})
	if !res.Safe {
		t.Fatalf("expected CheckRecoverySafety Safe=true for unsettled sandbox_exec intent, got %+v", res)
	}
	if len(res.BlockingIntents) != 0 || len(res.InterruptedTools) != 0 {
		t.Fatalf("expected no blocking intents/tools, got blocking=%v interrupted=%+v", res.BlockingIntents, res.InterruptedTools)
	}
	if len(res.AutoContinuedTools) != 1 {
		t.Fatalf("AutoContinuedTools = %+v, want 1 entry", res.AutoContinuedTools)
	}
	got := res.AutoContinuedTools[0]
	if got.IntentID != "intent-sandbox-1" || got.ToolName != policy.OpenSandboxToolName ||
		got.Command != "pytest -q" || got.PartialOutput != "running test 1...\n" ||
		got.AutoContinueKind != "opensandbox" || got.Status != string(durable.ToolIntentStatus) {
		t.Fatalf("unexpected AutoContinuedTools[0] = %+v", got)
	}
}
