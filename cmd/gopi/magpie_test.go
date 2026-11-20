package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/pisession"
)

const (
	magpieBaseURL = "http://127.0.0.1:3425/v1"
	magpieTestKey = "magpie"
)

func TestMagpieCLIMatrix(t *testing.T) {
	if os.Getenv("GOPI_TEST_MAGPIE") != "1" {
		t.Skip("set GOPI_TEST_MAGPIE=1 to run the live Magpie CLI matrix")
	}
	if err := checkMagpie(t.Context()); err != nil {
		t.Fatal(err)
	}

	binary := filepath.Join(t.TempDir(), "gopi")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", binary, ".")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		t.Fatalf("build CLI: %v", err)
	}

	tests := []struct {
		name   string
		engine string
		api    string
		model  string
	}{
		{"session-deepseek", "session", "openai-completions", "commandcode/deepseek/deepseek-v4.1-flash"},
		{"session-sol", "session", "openai-responses", "codex/gpt-6.2-sol"},
		{"durable-deepseek", "durable", "openai-completions", "commandcode/deepseek/deepseek-v4.1-flash"},
		{"durable-sol", "durable", "openai-responses", "codex/gpt-6.2-sol"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			runCLIEngineCase(t, binary, test.engine, test.api, test.model)
		})
	}
}

func checkMagpie(ctx context.Context) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, magpieBaseURL+"/models", nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 5 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		return fmt.Errorf("Magpie is unavailable at %s: %w", magpieBaseURL, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("Magpie models endpoint returned HTTP %d", response.StatusCode)
	}
	return nil
}

func runCLIEngineCase(t *testing.T, binary, engine, api, model string) {
	t.Helper()
	root := t.TempDir()
	cwd := filepath.Join(root, "project")
	home := filepath.Join(root, "home")
	if err := os.MkdirAll(cwd, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(home, 0700); err != nil {
		t.Fatal(err)
	}
	nonceBytes := make([]byte, 16)
	if _, err := rand.Read(nonceBytes); err != nil {
		t.Fatal(err)
	}
	nonce := "gopi-" + hex.EncodeToString(nonceBytes)
	noncePath := filepath.Join(cwd, "nonce.txt")
	if err := os.WriteFile(noncePath, []byte(nonce+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(noncePath, 0600); err != nil {
		t.Fatal(err)
	}
	sessionPath := filepath.Join(root, "conversation.session")
	common := []string{
		"--engine", engine,
		"--api", api,
		"--base-url", magpieBaseURL,
		"--model", model,
		"--no-extensions",
		"--no-mcp",
		"--session", sessionPath,
		"--print",
	}

	firstArgs := append(append([]string{}, common...),
		"--tools", "read",
		"--trust", "yes",
		"Use the read tool exactly once to read nonce.txt. Then output exactly one line containing VERIFIED: followed by the file's nonce and nothing else.",
	)
	firstOutput, err := runCLI(t, binary, cwd, home, firstArgs...)
	if err != nil {
		t.Fatalf("first CLI run: %v", err)
	}
	if !matchesNonce(firstOutput, "VERIFIED:", nonce) {
		t.Fatalf("first reply = %q, want verified nonce", redact(strings.TrimSpace(firstOutput)))
	}
	if calls := exportedReadCalls(t, binary, cwd, home, sessionPath); calls != 1 {
		t.Fatalf("read calls after first run = %d, want 1", calls)
	}

	resumeArgs := append(append([]string{}, common...),
		"--tools", "",
		"Reply exactly one line containing RESUME_OK: followed by the nonce you read previously and nothing else.",
	)
	resumeOutput, err := runCLI(t, binary, cwd, home, resumeArgs...)
	if err != nil {
		t.Fatalf("reopened CLI run: %v", err)
	}
	if !matchesNonce(resumeOutput, "RESUME_OK:", nonce) {
		t.Fatalf("reopened reply = %q, want persisted nonce", redact(strings.TrimSpace(resumeOutput)))
	}
	if calls := exportedReadCalls(t, binary, cwd, home, sessionPath); calls != 1 {
		t.Fatalf("read calls after reopen = %d, want 1", calls)
	}

	info, err := os.Stat(sessionPath)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		t.Fatalf("session file was not persisted: %+v", info)
	}
}

func runCLI(t *testing.T, binary, cwd, home string, args ...string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	command := exec.CommandContext(ctx, binary, args...)
	command.Dir = cwd
	command.Env = cliEnvironment(home)
	var stdout, stderr bytes.Buffer
	command.Stdout = &stdout
	command.Stderr = &stderr
	err := command.Run()
	output := stdout.String()
	diagnostic := stderr.String()
	if strings.Contains(output, magpieTestKey) || strings.Contains(diagnostic, magpieTestKey) {
		return "", errors.New("CLI output contained the test API key")
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if err != nil {
		return "", fmt.Errorf("%w: %s", err, redact(strings.TrimSpace(diagnostic)))
	}
	return output, nil
}

func cliEnvironment(home string) []string {
	blocked := map[string]bool{
		"GOPI_HOME":           true,
		"GOPI_API_KEY":        true,
		"OPENAI_API_KEY":      true,
		"ANTHROPIC_API_KEY":   true,
		"DEEPSEEK_API_KEY":    true,
		"GOPI_TEST_MAGPIE":    true,
		"PI_CODING_AGENT_DIR": true,
	}
	environment := make([]string, 0, len(os.Environ())+2)
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		if !blocked[name] {
			environment = append(environment, entry)
		}
	}
	return append(environment,
		"GOPI_HOME="+home,
		"GOPI_API_KEY="+magpieTestKey,
	)
}

func exportedReadCalls(t *testing.T, binary, cwd, home, sessionPath string) int {
	t.Helper()
	exportPath := filepath.Join(t.TempDir(), "export.jsonl")
	output, err := runCLI(t, binary, cwd, home, "--export", sessionPath, exportPath)
	if err != nil {
		t.Fatalf("export session: %v", err)
	}
	if strings.TrimSpace(output) != exportPath {
		t.Fatalf("export output = %q, want %q", output, exportPath)
	}
	file, err := os.Open(exportPath)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	archive, err := pisession.Decode(file)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	for _, entry := range archive.Entries {
		if entry.Message == nil {
			continue
		}
		for _, block := range entry.Message.Content {
			if block.Type == "tool_call" && block.Name == "read" {
				calls++
			}
		}
	}
	return calls
}

func redact(value string) string {
	return strings.ReplaceAll(value, magpieTestKey, "<redacted>")
}

func matchesNonce(output, prefix, nonce string) bool {
	value, ok := strings.CutPrefix(strings.TrimSpace(output), prefix)
	return ok && strings.TrimSpace(value) == nonce
}
