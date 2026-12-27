package daemon

import (
	"testing"

	"github.com/tsukisic/dura/durable"
)

// TestChildConversationsNeedingFingerprintSkipsInterruptedReceipts verifies that
// a child tool that already carries a terminal interrupted receipt does not force
// rebuilding that child's tool catalog during recovery (its workspace may be gone);
// only unsettled intents and live child generations do.
func TestChildConversationsNeedingFingerprintSkipsInterruptedReceipts(t *testing.T) {
	t.Parallel()
	raw := durable.RawInspection{
		Tools: []durable.RawToolRecord{
			{ConversationID: "sub-interrupted", Status: durable.ToolInterrupted},
			{ConversationID: "sub-intent", Status: durable.ToolIntentStatus},
			{ConversationID: durable.RootConversationID, Status: durable.ToolIntentStatus},
		},
		LiveTasks: []durable.Task{
			{Kind: "dura.conversation.generate", ConversationID: "sub-live"},
		},
	}
	got := childConversationsNeedingFingerprint(raw)
	want := []string{"sub-intent", "sub-live"}
	if len(got) != len(want) {
		t.Fatalf("childConversationsNeedingFingerprint = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("childConversationsNeedingFingerprint = %v, want %v", got, want)
		}
	}
}
