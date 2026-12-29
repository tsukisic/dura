package memory

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func strconvQuote(value string) string {
	data, err := json.Marshal(value)
	if err != nil {
		return `""`
	}
	return string(data)
}

func TestConsolidatorLoopOffUnlessEnabled(t *testing.T) {
	t.Parallel()
	if consolidateInterval(0) != 0 {
		t.Fatal("the loop is on with no preference")
	}
	for hours, want := range map[int]time.Duration{
		1:  1 * time.Hour,
		3:  3 * time.Hour,
		6:  6 * time.Hour,
		12: 12 * time.Hour,
		0:  0,
	} {
		if got := consolidateInterval(hours); got != want {
			t.Fatalf("%d hours: got %v want %v", hours, got, want)
		}
	}
	if consolidateInterval(1) < consolidateMinPeriod {
		t.Fatal("the period is below the floor")
	}
	dataDir := t.TempDir()
	if err := SaveConfig(dataDir, Config{ConsolidateHours: 6}); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadConfig(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.ConsolidateHours != 6 {
		t.Fatalf("period not persisted: %+v", loaded)
	}
}

func TestConsolidateOnceRespectsSchedule(t *testing.T) {
	t.Parallel()
	engine, _, _ := sessionEngine(t)
	if _, err := engine.AddMemory(t.Context(), MemoryAddInput{Text: "计划使用 WAL", Scope: "global"}); err != nil {
		t.Fatal(err)
	}
	engine.UpdateConfig(Config{APIBaseURL: "http://127.0.0.1:1/v1", AgentModel: "fixture/unreachable", ConsolidateHours: 0})

	// ConsolidateHours == 0 keeps the scheduled loop off.
	ran, err := engine.runScheduledConsolidate(context.Background(), ConsolidateInput{})
	if ran || err != nil {
		t.Fatalf("disabled engine should not run: ran=%v err=%v", ran, err)
	}
	// Enabled schedule runs using the configured model.
	var pauseCalls int
	pauseServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Stream   bool          `json:"stream"`
			Messages []ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		pauseCalls++
		reply := `{"actions":[]}`
		if len(req.Messages) > 0 {
			switch {
			case strings.Contains(req.Messages[0].Content, "Stage 1"):
				reply = `{"skip":true}`
			case strings.Contains(req.Messages[0].Content, "Stage 2A"):
				reply = `{"update_summary":true,"summary_notes":"初始化总览","topic_updates":[]}`
			case strings.Contains(req.Messages[0].Content, "Stage 2C"):
				writeBoardToolCallsSSE(w,
					testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Profile", "body": "- ok"}},
					testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Preferences", "body": "- ok"}},
					testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "General Tips", "body": "- ok"}},
					testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "Topic Map", "body": ""}},
					testToolCallSpec{Name: "finish"},
				)
				return
			}
		}
		if !req.Stream {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": reply}}},
			})
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmtSSE(w, `{"choices":[{"index":0,"delta":{"content":`+strconvQuote(reply)+`}}]}`)
		fmtSSE(w, `{"choices":[{"index":0,"finish_reason":"stop"}]}`)
	}))
	defer pauseServer.Close()
	engine.UpdateConfig(Config{
		ConsolidateHours: 6,
		APIBaseURL:       pauseServer.URL + "/v1",
		AgentModel:       "fixture/model",
	})
	ran, err = engine.runScheduledConsolidate(context.Background(), ConsolidateInput{})
	if !ran || err != nil {
		t.Fatalf("scheduled consolidate should run when enabled: ran=%v err=%v", ran, err)
	}
	if pauseCalls == 0 {
		t.Fatal("scheduled consolidate made no model call")
	}

	// Unreachable model reports the failure without corrupting memory or
	// advancing watermarks.
	engine2, store2, _ := sessionEngine(t)
	if _, err := engine2.AddMemory(t.Context(), MemoryAddInput{Text: "计划使用 WAL", Scope: "global"}); err != nil {
		t.Fatal(err)
	}
	engine2.UpdateConfig(Config{ConsolidateHours: 6, APIBaseURL: "http://127.0.0.1:1/v1"})
	_, _ = engine2.runScheduledConsolidate(context.Background(), ConsolidateInput{})
	if row, ok, _ := loadWatermark(t.Context(), store2, consolidateJob, consolidateExplicit); ok && row.CursorTS != "" {
		t.Fatalf("a failed pass advanced the watermark: %+v", row)
	}
}
