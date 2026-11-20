package rpc_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/rpc"
)

type idleConversation struct{}

func (idleConversation) PromptMessage(context.Context, agent.Message) error { return nil }
func (idleConversation) Steer(string) error                                 { return nil }
func (idleConversation) FollowUp(string) error                              { return nil }
func (idleConversation) Abort()                                             {}
func (idleConversation) Busy() bool                                         { return false }
func (idleConversation) Messages() []agent.Message                          { return nil }
func (idleConversation) Subscribe(func(agent.Event)) func()                 { return func() {} }

func TestInvalidStreamingBehaviorReturnsOneErrorResponse(t *testing.T) {
	input := strings.NewReader(
		`{"id":"bad","type":"prompt","message":"hello","streamingBehavior":"invalid"}` + "\n",
	)
	var output bytes.Buffer
	if err := rpc.Run(context.Background(), idleConversation{}, input, &output); err != nil {
		t.Fatal(err)
	}

	var responses []struct {
		ID      string `json:"id"`
		Type    string `json:"type"`
		Command string `json:"command"`
		Success bool   `json:"success"`
		Error   string `json:"error"`
	}
	decoder := json.NewDecoder(&output)
	for {
		var record struct {
			ID      string `json:"id"`
			Type    string `json:"type"`
			Command string `json:"command"`
			Success bool   `json:"success"`
			Error   string `json:"error"`
		}
		err := decoder.Decode(&record)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if record.Type == "response" {
			responses = append(responses, record)
		}
	}
	if len(responses) != 1 {
		t.Fatalf("got %d responses for one request: %+v", len(responses), responses)
	}
	response := responses[0]
	if response.ID != "bad" || response.Command != "prompt" || response.Success {
		t.Fatalf("unexpected response: %+v", response)
	}
	if !strings.Contains(response.Error, "streamingBehavior") {
		t.Fatalf("unexpected error: %q", response.Error)
	}
}
