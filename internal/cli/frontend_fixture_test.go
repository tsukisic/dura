package cli

import (
	"context"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/tui"
)

type testFrontend struct {
	conversation sdk.Conversation
	commands     *commandSet
	ui           *tui.UI
}

func startTestFrontend(t *testing.T, ctx context.Context, args ...string) (testFrontend, func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	in, err := os.Open(os.DevNull)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	ready := make(chan testFrontend)
	done := make(chan error, 1)
	go func() {
		defer in.Close()
		done <- run(ctx, append([]string{"--mode", "tui", "--standalone"}, args...), in, in, io.Discard,
			func(ctx context.Context, conversation sdk.Conversation, _ io.Reader, _ io.Writer, _ []agent.Message, opts tui.Options, commands ...sdk.Commands) error {
				select {
				case ready <- testFrontend{conversation, commands[0].(*commandSet), opts.UI}:
				case <-ctx.Done():
					return ctx.Err()
				}
				<-ctx.Done()
				return nil
			})
	}()
	var once sync.Once
	closeFrontend := func() {
		t.Helper()
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
		})
	}
	select {
	case frontend := <-ready:
		t.Cleanup(closeFrontend)
		return frontend, closeFrontend
	case err := <-done:
		cancel()
		t.Fatalf("starting TUI command host: %v", err)
		return testFrontend{}, nil
	}
}

func (f testFrontend) command(t *testing.T, name, args string) string {
	t.Helper()
	text, err := f.commands.Run(t.Context(), name, args)
	if err != nil {
		t.Fatal(err)
	}
	return text
}

func (f testFrontend) selectModel(t *testing.T, provider, model string) {
	t.Helper()
	if _, err := f.commands.SetRPCModel(provider, model); err != nil {
		t.Fatal(err)
	}
}

func (f testFrontend) prompt(ctx context.Context, text string) error {
	return f.conversation.PromptMessage(ctx, agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: text}}})
}
