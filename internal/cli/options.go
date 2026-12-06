// Package cli wires the public session and provider APIs to the executable.
package cli

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/internal/policy"
)

type options struct {
	sessionTrust projectTrust
	resourceOptions
	version                                             bool
	offline                                             bool
	tuiMode                                             string
	tuiModeExplicit                                     bool
	sourceFork, sessionName                             string
	compactTokens, keepMessages                         int
	compactTokensExplicit                               bool
	thinking, providerName, apiKey                      string
	listModels                                          bool
	toolExecution                                       string
	toolsExplicit                                       bool
	excludeTools                                        string
	mode, api, endpoint, model, session, system, tools  string
	execMode, sandboxImage                              string
	execModeExplicit                                    bool
	sandboxMode, sandboxBackend                         string
	networkAccess, networkAccessExplicit                bool
	mcpURL, mcpTokenEnv, mcpConfig, traceFile           string
	hooksConfig                                         string
	subagents, subagentsExplicit                        bool
	print, ephemeral, deepSeekThinking                  bool
	latest, resume, noTools                             bool
	sessionID, sessionDir, exportPath, trust            string
	standalone                                          bool
	dataDir                                             string
	args                                                []string
}

var validSessionID = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9_.-]*[a-zA-Z0-9])?$`)

func newOptionsFlagSet(o *options, stderr io.Writer) *flag.FlagSet {
	f := flag.NewFlagSet("dura", flag.ContinueOnError)
	f.SetOutput(stderr)
	o.resourceFlags(f)
	f.StringVar(&o.sourceFork, "fork", "", "start a new session from a saved transcript")
	f.StringVar(&o.sessionName, "name", "", "display name for this session")
	f.IntVar(&o.compactTokens, "compact-at", 0, "override the model's automatic compaction threshold in input tokens (0 disables proactive compaction)")
	f.IntVar(&o.keepMessages, "keep-messages", 4, "recent messages to retain during automatic compaction")
	f.StringVar(&o.thinking, "thinking", "", "model reasoning level")
	f.StringVar(&o.providerName, "provider", "", "provider name from models.json")
	f.StringVar(&o.apiKey, "api-key", "", "API key override")
	f.BoolVar(&o.listModels, "list-models", false, "list registered models and exit")
	f.StringVar(&o.mode, "mode", "auto", "auto, tui, text or json")
	f.StringVar(&o.tuiMode, "tui-mode", "", "terminal display: fullscreen or regular")
	f.BoolVar(&o.offline, "offline", offlineEnv(), "skip automatic network activity")
	f.StringVar(&o.api, "api", os.Getenv("DURA_API"), "openai-responses or openai-completions")
	f.StringVar(&o.endpoint, "base-url", os.Getenv("DURA_BASE_URL"), "model API base URL")
	f.StringVar(&o.model, "model", os.Getenv("DURA_MODEL"), "model ID sent to the provider")
	f.StringVar(&o.session, "session", "", "open a session by path or ID prefix")
	f.StringVar(&o.system, "system-prompt", "", "use system text or a file in place of the default prompt")
	f.StringVar(&o.toolExecution, "tool-execution", "", "tool batch policy: parallel (default) or sequential")
	f.StringVar(&o.sandboxMode, "sandbox", "", "sandbox mode: workspace-write (default), read-only, or danger-full-access")
	f.StringVar(&o.sandboxBackend, "sandbox-backend", "", "sandbox backend for workspace-write: os (default) or docker")
	f.BoolVar(&o.networkAccess, "network-access", false, "allow network access inside workspace-write sandbox")
	f.StringVar(&o.execMode, "exec-mode", "", "legacy execution mode: host, readonly, sandbox, or container")
	f.StringVar(&o.sandboxImage, "sandbox-image", os.Getenv("DURA_SANDBOX_IMAGE"), "Docker image reference for docker/container sandbox")
	f.StringVar(&o.mcpURL, "mcp-url", os.Getenv("DURA_MCP_URL"), "external Streamable HTTP MCP endpoint URL")
	f.StringVar(&o.mcpTokenEnv, "mcp-token-env", os.Getenv("DURA_MCP_TOKEN_ENV"), "environment variable holding bearer token for --mcp-url")
	f.StringVar(&o.mcpConfig, "mcp-config", os.Getenv("DURA_MCP_CONFIG"), "path to JSON file defining mcpServers")
	f.StringVar(&o.hooksConfig, "hooks-config", os.Getenv("DURA_HOOKS_CONFIG"), "path to JSON file defining external lifecycle hooks")
	f.StringVar(&o.traceFile, "trace-file", os.Getenv("DURA_TRACE_FILE"), "path to whitelist JSONL execution trace file")
	f.BoolVar(&o.subagents, "subagents", false, "enable durable tree subagent tools (spawn_subagent, send_subagent, wait_subagents, inspect_subagent, cancel_subagent)")
	f.StringVar(&o.tools, "tools", "read,write,edit,bash", "comma-separated tool names")
	f.StringVar(&o.tools, "t", "read,write,edit,bash", "tool selection")
	f.StringVar(&o.excludeTools, "exclude-tools", "", "tool patterns to disable")
	f.BoolVar(&o.ephemeral, "no-session", false, "use an ephemeral session")
	f.BoolVar(&o.print, "print", false, "print the final reply")
	f.BoolVar(&o.print, "p", false, "print the final reply")
	f.BoolVar(&o.deepSeekThinking, "deepseek-thinking", false, "enable DeepSeek thinking with Chat Completions")
	f.BoolVar(&o.latest, "continue", false, "continue the most recent session in this directory")
	f.BoolVar(&o.latest, "c", false, "continue the most recent session")
	f.BoolVar(&o.resume, "resume", false, "select a saved session")
	f.BoolVar(&o.resume, "r", false, "select a saved session")
	f.StringVar(&o.sessionDir, "session-dir", "", "directory for this project's sessions")
	f.StringVar(&o.sessionID, "session-id", "", "open or create a named session")
	f.StringVar(&o.exportPath, "export", "", "export a saved session to HTML or JSONL and exit")
	f.StringVar(&o.trust, "trust", "", "save the project trust decision (yes or no)")
	f.BoolVar(&o.standalone, "standalone", false, "run ACP server in-process instead of proxying to durad")
	f.StringVar(&o.dataDir, "data-dir", "", "override Dura daemon/memory data directory")
	f.BoolVar(&o.noTools, "no-tools", false, "disable all tool calls")
	f.BoolVar(&o.version, "version", false, "print build version")
	f.BoolVar(&o.version, "v", false, "print build version")
	f.Usage = func() {
		fmt.Fprintln(stderr, "Usage: dura [options] [@file ...] [prompt ...]")
		fmt.Fprintln(stderr, "      ", connectUsage)
		f.PrintDefaults()
	}
	return f
}

func parseOptions(args []string, stderr io.Writer) (options, error) {
	var o options
	f := newOptionsFlagSet(&o, stderr)
	flags, operands := splitArguments(f, args)
	if err := f.Parse(flags); err != nil {
		return o, err
	}
	o.args = operands
	if o.apiKey == "" {
		o.apiKey = os.Getenv("DURA_API_KEY")
	}
	f.Visit(func(opt *flag.Flag) {
		if opt.Name == "compact-at" {
			o.compactTokensExplicit = true
		}
		if opt.Name == "tui-mode" {
			o.tuiModeExplicit = true
		}
		if opt.Name == "tools" || opt.Name == "t" {
			o.toolsExplicit = true
		}
		if opt.Name == "exec-mode" {
			o.execModeExplicit = true
		}
		if opt.Name == "network-access" {
			o.networkAccessExplicit = true
		}
		if opt.Name == "subagents" {
			o.subagentsExplicit = true
		}
	})
	if o.print {
		if o.mode == "auto" {
			o.mode = "text"
		}
		if o.mode == "tui" {
			return o, errors.New("--print conflicts with --mode " + o.mode)
		}
	}
	switch o.mode {
	case "auto", "text", "json", "tui":
	default:
		return o, fmt.Errorf("unknown mode %q", o.mode)
	}
	switch o.tuiMode {
	case "", "fullscreen", "regular":
	default:
		return o, fmt.Errorf("unknown TUI mode %q (use fullscreen or regular)", o.tuiMode)
	}
	if err := agent.ToolExecutionMode(o.toolExecution).Validate(); err != nil {
		return o, err
	}
	if strings.TrimSpace(o.sandboxMode) != "" && strings.TrimSpace(o.execMode) != "" {
		return o, errors.New("cannot combine --sandbox and --exec-mode")
	}
	if strings.TrimSpace(o.sandboxMode) != "" {
		if _, err := policy.ParseSandboxMode(o.sandboxMode); err != nil {
			return o, err
		}
	}
	if strings.TrimSpace(o.sandboxBackend) != "" {
		if _, err := policy.ParseSandboxBackend(o.sandboxBackend); err != nil {
			return o, err
		}
	}
	if _, err := parseExecMode(o.execMode); err != nil {
		return o, err
	}
	selectors := 0
	for _, flag := range []bool{o.ephemeral, o.latest, o.resume, o.session != "", o.sessionID != ""} {
		if flag {
			selectors++
		}
	}
	if o.approve && o.ignoreProject {
		return o, errors.New("choose either --approve or --no-approve")
	}
	if o.sourceFork != "" && (o.resume || o.latest || o.ephemeral || o.session != "") {
		return o, errors.New("--fork accepts a new --session-id or an automatically generated destination")
	}
	if o.compactTokens < 0 || o.keepMessages < 0 {
		return o, errors.New("compaction limits must be non-negative")
	}
	if selectors > 1 {
		return o, errors.New("choose one session selector")
	}
	if o.sessionID != "" && !validSessionID.MatchString(o.sessionID) {
		return o, errors.New("invalid session ID")
	}
	if o.trust != "" && o.trust != "yes" && o.trust != "no" {
		return o, errors.New("--trust expects yes or no")
	}
	if o.noTools {
		o.tools = ""
	}
	return o, nil
}

func offlineEnv() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("DURA_OFFLINE"))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func agentHome() (string, error) {
	if dir := os.Getenv("DURA_HOME"); dir != "" {
		return filepath.Abs(dir)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".dura"), nil
}

func splitOption(arg string) (name string, inline bool) {
	if arg == "-" || arg == "--" || !strings.HasPrefix(arg, "-") {
		return "", false
	}
	name, _, inline = strings.Cut(strings.TrimPrefix(strings.TrimPrefix(arg, "-"), "-"), "=")
	return name, inline
}

func boolOption(f *flag.Flag) bool {
	b, ok := f.Value.(interface{ IsBoolFlag() bool })
	return ok && b.IsBoolFlag()
}

// splitArguments keeps command-owned arguments and everything after -- literal.
func splitArguments(f *flag.FlagSet, args []string) (flags, operands []string) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			operands = append(operands, args[i+1:]...)
			break
		}
		name, inline := splitOption(arg)
		if name == "" {
			operands = append(operands, arg)
			continue
		}
		flags = append(flags, arg)
		if inline || i+1 == len(args) {
			continue
		}
		opt := f.Lookup(name)
		if opt != nil && !boolOption(opt) {
			i++
			flags = append(flags, args[i])
		}
	}
	return flags, operands
}
func (o options) frontendMode(in, out *os.File) string {
	mode := o.mode
	if mode == "auto" || (mode == "text" && !o.print) {
		if !o.print && isTerminal(in) && isTerminal(out) {
			return "tui"
		}
		return "text"
	}
	return mode
}
