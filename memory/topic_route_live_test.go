//go:build jev_live

package memory

import (
	"encoding/json"
	"os"
	"testing"
)

// The caller provides an isolated Markdown snapshot and labeled queries.
func TestLiveJevTopicRouting(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	root, fixture := os.Getenv("DURA_JEV_EVAL_MEMORY"), os.Getenv("DURA_JEV_EVAL_CASES")
	if root == "" || fixture == "" {
		t.Skip("set DURA_JEV_EVAL_MEMORY and DURA_JEV_EVAL_CASES")
	}
	data, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	var samples []struct {
		ID     string
		Prompt string
		Expect []string
	}
	if err := json.Unmarshal(data, &samples); err != nil {
		t.Fatal(err)
	}
	if len(samples) == 0 {
		t.Fatal("empty evaluation corpus")
	}
	engine, err := Open(Config{
		DataDir: t.TempDir(), MemoryDir: root,
		JevEndpoint: "http://127.0.0.1:3425/v1/systemone", JevModel: "~typesafe/jev-latest",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := engine.Close(); err != nil {
			t.Error(err)
		}
	})
	cards, err := engine.ListTopicCards()
	if err != nil || len(cards) == 0 {
		t.Fatalf("active topics: %d: %v", len(cards), err)
	}
	for _, sample := range samples {
		result, err := engine.RouteTopics(t.Context(), TopicRouteInput{
			SessionID: sample.ID, Scope: memoryGlobalScope, Prompt: sample.Prompt,
		})
		if err != nil || result.JevDegraded != "" || len(result.Scores) != len(cards) {
			t.Errorf("%s: score count=%d, want=%d, degradation=%s, error=%v", sample.ID, len(result.Scores), len(cards), result.JevDegraded, err)
		}
		// Report scores and hits without embedding private card bodies in logs.
		result.AdditionalContext = ""
		row, err := json.Marshal(struct {
			ID     string           `json:"id"`
			Expect []string         `json:"expect"`
			Result TopicRouteResult `json:"result"`
		}{sample.ID, sample.Expect, result})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("EVAL %s", row)
	}
}
