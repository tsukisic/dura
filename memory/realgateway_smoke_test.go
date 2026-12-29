package memory

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"
)

// TestRealGatewaySmoke is skipped unless CONTROL_SMOKE=1: it talks to the
// local OpenAI-compatible gateway, so it is not part of the offline suite.
func TestRealGatewaySmoke(t *testing.T) {
	t.Parallel()
	if os.Getenv("CONTROL_SMOKE") != "1" {
		t.Skip("set CONTROL_SMOKE=1 to talk to the local gateway")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	jev := newJevClient("", "")
	result, err := jev.Decide(ctx, map[string]string{"message": "store.go: panic: assignment to entry in nil map"},
		map[string]JevQuestion{"kind": JevChoice("这是什么", map[string]string{"bug": "缺陷", "feature": "新功能"})})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("jev model=%s answer=%+v", result.Model, result.Answers["kind"])
	client := newChatClient("", "", "")
	answer, err := client.Complete(ctx, []ChatMessage{{Role: "user", Content: "只回答两个字：收到"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("chat model=%s content=%q", client.Model, answer.Content)

	// The streaming path and a tool round trip, against the real model.
	var deltas int
	tool := Tool{Name: "current_time", Description: "返回当前本地时间",
		Parameters: json.RawMessage(`{"type":"object","properties":{}}`),
		Run: func(context.Context, string) (string, error) {
			return `{"now":"2026-11-27T02:30:00+08:00"}`, nil
		}}
	looped, err := client.RunToolLoop(ctx, []ChatMessage{
		{Role: "user", Content: "调用 current_time 工具，然后只回答工具返回的 now 字段值。"},
	}, []Tool{tool}, toolLoopOptions{MaxStep: 4, OnText: func(string) { deltas++ }})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("loop steps=%d text-deltas=%d text=%q", looped.Steps, deltas, looped.Text)
	if deltas == 0 {
		t.Error("streamed no text")
	}
}
