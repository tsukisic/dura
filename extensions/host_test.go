package extensions

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
)

func TestIncrementalEventBackpressureKeepsProcessAlive(t *testing.T) {
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	root := t.TempDir()
	release := filepath.Join(root, "release")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	manifest := filepath.Join(root, "extension.json")
	spec := launchSpec{Command: exe, Args: []string{"-test.run=^TestExtensionFixture$", "--", "blocked", release}}
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifest, raw, 0600); err != nil {
		t.Fatal(err)
	}
	host, err := Open(ctx, root, []string{manifest})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.WriteFile(release, nil, 0600)
		if err := host.Close(); err != nil {
			t.Error(err)
		}
	})
	// The fixture ACKs and then stops reading stdin until we release it.
	if _, err := host.Run(ctx, "hello", "pause"); err != nil {
		t.Fatal(err)
	}
	block := agent.Block{Type: "text", Text: strings.Repeat("x", 8192)}
	for range outboundCapacity * 2 {
		host.OnEvent(agent.Event{Type: agent.EventMessageDelta, Block: &block})
		host.OnEvent(agent.Event{Type: agent.EventToolExecutionDelta, Output: block.Text})
	}
	host.OnEvent(agent.Event{Type: agent.EventTurnEnd})
	if err := os.WriteFile(release, nil, 0600); err != nil {
		t.Fatal(err)
	}
	// The next request must complete, after the queued turn_end reached the child.
	if got, err := host.Run(ctx, "hello", "after"); err != nil || got != "blocked:after:1" {
		t.Fatalf("command after overflow = %q, %v", got, err)
	}
}

func TestExternalGeneration(t *testing.T) {
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	root := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	open := func(label string) *Host {
		t.Helper()
		path := filepath.Join(root, label+".json")
		raw, err := json.Marshal(launchSpec{Command: exe, Args: []string{"-test.run=^TestExtensionFixture$", "--", label}})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		host, err := Open(ctx, root, []string{path})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { host.Close() })
		return host
	}
	old := open("old")
	fresh := open("fresh")
	if len(old.Tools()) != 1 || !slices.Equal(fresh.Names(), []string{"hello"}) {
		t.Fatal("expected tool and command registrations")
	}
	wrapped, err := (Hooks{Version: "fixture"}).WrapTools(fresh.Tools())
	if err != nil {
		t.Fatal(err)
	}
	if wrapped[0].Spec().ExecutionMode != agent.ToolExecutionSequential {
		t.Fatalf("wrapped tool spec = %+v", wrapped[0].Spec())
	}
	fresh.OnEvent(agent.Event{Type: agent.EventTurnEnd})
	if text, err := fresh.Run(ctx, "hello", "arg"); err != nil || text != "fresh:arg:1" {
		t.Fatalf("command = %q, %v", text, err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	result := make(chan error, 1)
	go func() {
		blocks, err := old.Tools()[0].Execute(ctx, nil, func(progress string) {
			if progress == "started" {
				close(started)
				<-release
			}
		})
		if err == nil && (len(blocks) != 1 || blocks[0].Text != "old") {
			t.Errorf("unexpected tool result %+v", blocks)
		}
		result <- err
	}()
	select {
	case <-started:
	case err := <-result:
		t.Fatalf("tool exited early: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	closed := make(chan error, 1)
	go func() { closed <- old.Close() }()
	select {
	case err := <-closed:
		t.Fatalf("old generation closed before its call drained: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
}

func TestExtensionFixture(t *testing.T) {
	index := slices.Index(os.Args, "--")
	if index == -1 || index+1 == len(os.Args) {
		return
	}
	label := os.Args[index+1]
	input := bufio.NewScanner(os.Stdin)
	output := json.NewEncoder(os.Stdout)
	events := 0
	for input.Scan() {
		var request wireMessage
		if err := json.Unmarshal(input.Bytes(), &request); err != nil {
			os.Exit(2)
		}
		var result any
		var pause bool
		switch request.Method {
		case "initialize":
			result = registration{
				ProtocolVersion: 1,
				Tools:           []agent.ToolSpec{{Name: "probe", ExecutionMode: agent.ToolExecutionSequential}},
				Commands:        []command{{Name: "hello"}},
				Events:          []agent.EventType{agent.EventTurnEnd},
			}
			if label == "blocked" {
				regs := result.(registration)
				regs.Events = append(regs.Events, agent.EventMessageDelta, agent.EventToolExecutionDelta)
				result = regs
			}
		case "event":
			var event agent.Event
			if err := json.Unmarshal(request.Params, &event); err != nil {
				t.Fatal(err)
			}
			if event.Type == agent.EventTurnEnd {
				events++
			}
			continue
		case "command/run":
			var params struct{ Args string }
			if err := json.Unmarshal(request.Params, &params); err != nil {
				os.Exit(2)
			}
			text := label + ":" + params.Args + ":" + strconv.Itoa(events)
			result = map[string]string{"text": text}
			pause = label == "blocked" && params.Args == "pause"
		case "tool/call":
			raw, _ := json.Marshal(map[string]any{"id": request.ID, "text": "started"})
			if err := output.Encode(wireMessage{JSONRPC: "2.0", Method: "tool/progress", Params: raw}); err != nil {
				os.Exit(2)
			}
			result = map[string][]agent.Block{"content": {{Type: "text", Text: label}}}
		default:
			continue
		}
		raw, _ := json.Marshal(result)
		if err := output.Encode(wireMessage{JSONRPC: "2.0", ID: request.ID, Result: raw}); err != nil {
			os.Exit(2)
		}
		if pause {
			deadline := time.Now().Add(5 * time.Second)
			for {
				_, err := os.Stat(os.Args[index+2])
				if err == nil {
					break
				}
				if !os.IsNotExist(err) || time.Now().After(deadline) {
					t.Fatalf("waiting to resume stdin: %v", err)
				}
				time.Sleep(time.Millisecond)
			}
		}
	}
	os.Exit(0)
}
