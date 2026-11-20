package codemode_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
)

func TestScriptOutputSurvivesImmediateTimeout(t *testing.T) {
	tool := newTool(t)
	text, err := runScript(t, tool, `text("before loop"); console.warn("status", 1); while (true) {}`, 500)
	if !errors.Is(err, context.DeadlineExceeded) ||
		!strings.Contains(text, "before loop\n<console_output>\nstatus 1\n</console_output>\nScript error:") {
		t.Fatalf("timeout result %q, error %v", text, err)
	}
	if text, err := runScript(t, tool, `text(undefined); exit(); text("unreachable");`, 5000); err != nil ||
		!strings.HasSuffix(text, "undefined\n") {
		t.Fatalf("exit result %q, error %v", text, err)
	}
	if _, err := runScript(t, tool, "text(1)\n// @options: {}", 5000); err == nil || !strings.Contains(err.Error(), "first line") {
		t.Fatalf("misplaced directive: %v", err)
	}
}

func TestCLIOutputAndStructuredBash(t *testing.T) {
	t.Setenv("GOPI_HOME", t.TempDir())
	t.Setenv("TMPDIR", t.TempDir())
	picture := fixtureImage(t)
	const budget = 96
	code := `// @options: {"max_output_tokens": 96}
const shell = await tools.bash({command:"printf 'bash-head'; printf '%070000d' 0; printf 'bash-tail'; exit 7"});
if (shell.exit_code !== 7 || shell.truncated || shell.output.length !== 70018 ||
	!shell.output.startsWith("bash-head") || !shell.output.endsWith("bash-tail") || shell.wall_time_seconds <= 0) {
	throw Error("unexpected bash result");
}
text("head item");
image("data:image/png;base64,` + picture + `");
image({image_url:"data:image/png;base64,` + picture + `"});
text("x".repeat(600) + "tail item");
console.warn("observed", shell.exit_code);
throw Error("fixture failure");`
	results := make(chan string, 2)
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Messages []struct {
				Role    string
				Content json.RawMessage
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || len(request.Messages) == 0 {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		last := request.Messages[len(request.Messages)-1]
		if last.Role == "tool" {
			var text string
			_ = json.Unmarshal(last.Content, &text)
			results <- text
			writeChatFixture(w, "stop", map[string]any{"content": "done"})
			return
		}
		args, _ := json.Marshal(map[string]string{"code": code})
		writeChatFixture(w, "tool_calls", map[string]any{"tool_calls": []any{map[string]any{
			"index": 0, "id": "output-and-bash", "function": map[string]string{"name": "codemode", "arguments": string(args)},
		}}})
	}))
	defer model.Close()

	for _, engine := range []string{"session", "durable"} {
		t.Run(engine, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			run := startCLIWithTools(t, ctx, model.URL, engine, filepath.Join(t.TempDir(), "session"), "codemode,bash")
			run.command(t, "prompt", "run output fixture", true)
			run.close(t)
			var text string
			select {
			case text = <-results:
			case <-ctx.Done():
				t.Fatal("model did not receive script result")
			}
			for _, want := range []string{"Script failed", "Wall time", "==> text 1/2 <==", "head item", "tail item",
				"<console_output>\nobserved 7\n</console_output>", "Script error:\nError: fixture failure"} {
				if !strings.Contains(text, want) {
					t.Fatalf("result has no %q: %s", want, text)
				}
			}
			paths := regexp.MustCompile(`\[Image saved to (.+?\.png) \(`).FindAllStringSubmatch(text, -1)
			if len(paths) != 2 || paths[0][1] != paths[1][1] {
				t.Fatalf("missing shared image path: %s", text)
			}
			data, err := os.ReadFile(paths[0][1])
			want, _ := base64.StdEncoding.DecodeString(picture)
			if err != nil || !bytes.Equal(data, want) {
				t.Fatalf("image file mismatch: %v", err)
			}
			spill := regexp.MustCompile(`\[Full output: (.+?\.txt) \(`).FindStringSubmatch(text)
			if len(spill) != 2 {
				t.Fatalf("missing spill path: %s", text)
			}
			full, err := os.ReadFile(spill[1])
			if err != nil || !bytes.Contains(full, []byte(strings.Repeat("x", 600)+"tail item")) {
				t.Fatalf("partial spill: %v", err)
			}
			const half = budget * 4 / 2
			if len(full) <= half*2 || !strings.Contains(text, string(full[:half])+"…") ||
				!strings.Contains(text, " tokens truncated…"+string(full[len(full)-half:])) {
				t.Fatalf("preview did not keep the first and last %d characters: %s", half, text)
			}
		})
	}
}

func TestScriptBashSpillsHeadAndTail(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	tools, err := codingtools.New(t.TempDir(), []string{"bash"})
	if err != nil {
		t.Fatal(err)
	}
	script := newTool(t, tools...)
	text, err := runScript(t, script, `
const result = await tools.bash({command:"printf head; head -c 1100000 /dev/zero | tr '\\0' x; printf tail"});
return {ok:result.truncated && result.exit_code === 0 &&
	result.output.startsWith("head") && result.output.endsWith("tail") && result.output.includes("Omitted"),
	path:result.full_output_path};
`, 5000)
	if err != nil || !strings.Contains(text, `"ok":true`) {
		t.Fatalf("script result %s, error %v", text, err)
	}
	path := regexp.MustCompile(`"path":"([^"]+)"`).FindStringSubmatch(text)
	if len(path) != 2 {
		t.Fatalf("missing Bash transcript: %s", text)
	}
	if data, err := os.ReadFile(path[1]); err != nil || len(data) != 1100008 || !bytes.HasPrefix(data, []byte("head")) || !bytes.HasSuffix(data, []byte("tail")) {
		t.Fatalf("invalid Bash transcript, size %d: %v", len(data), err)
	}
	text, err = runScript(t, script, `
const result = await tools.bash({command:"head -c 140000 /dev/zero | LC_ALL=C tr '\\000' '\\377'"});
return [result.output, result.truncated];
`, 5000)
	if err != nil || !strings.Contains(text, `["�",false]`) {
		t.Fatalf("invalid UTF-8 Bash output %s, error %v", text, err)
	}
	blocks, err := tools[0].Execute(context.Background(), json.RawMessage(`{"command":"printf direct; exit 7"}`), nil)
	if len(blocks) != 0 || err == nil || !strings.Contains(err.Error(), "direct\n\nCommand exited with code 7") {
		t.Fatalf("direct result %v, error %v", blocks, err)
	}
}

func TestScriptReadImageNote(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	cwd := t.TempDir()
	data, _ := base64.StdEncoding.DecodeString(fixtureImage(t))
	if err := os.WriteFile(filepath.Join(cwd, "fixture.png"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	tools, err := codingtools.New(cwd, []string{"read"})
	if err != nil {
		t.Fatal(err)
	}
	blocks, err := newTool(t, tools...).Execute(context.Background(), json.RawMessage(
		`{"code":"const result = await tools.read({path:'fixture.png'}); text(result.note); image(result);"}`), nil)
	if err != nil || len(blocks) != 2 || blocks[1].Type != "image" ||
		!strings.Contains(blocks[0].Text, "Read image file") || !strings.Contains(blocks[0].Text, "Image saved to") {
		t.Fatalf("read result %v, error %v", summarizeImageBlocks(blocks), err)
	}
}

func summarizeImageBlocks(blocks []agent.Block) []string {
	summary := make([]string, 0, len(blocks))
	for _, block := range blocks {
		summary = append(summary, block.Type+" "+block.Text)
	}
	return summary
}
