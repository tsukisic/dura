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

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/extensions"
	"github.com/tsukisic/gopi/provider"
)

type options struct {
	models           string
	modelsExplicit   bool
	modelPreferences modelPreferences
	flagOverrides    extensions.FlagOverrides
	sessionTrust     projectTrust
	helpRequested    bool
	resourceOptions
	version                                                    bool
	offline                                                    bool
	tuiMode                                                    string
	tuiModeExplicit, themeExplicit                             bool
	engineExplicit                                             bool // selected by the executable name or --engine
	sourceFork, sessionName                                    string
	compactTokens, keepMessages                                int
	compactTokensExplicit                                      bool
	thinking, providerName, apiKey                             string
	listModels                                                 bool
	toolExecution                                              string
	toolsExplicit                                              bool
	excludeTools                                               string
	mode, engine, api, endpoint, model, session, system, tools string
	print, ephemeral, deepSeekThinking                         bool
	openAIGrammarTools                                         bool
	latest, resume, noTools, noMCP, noExtensions               bool
	sessionID, sessionDir, exportPath, trust                   string
	args                                                       []string
}

var validSessionID = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9_.-]*[a-zA-Z0-9])?$`)

func newOptionsFlagSet(o *options, stderr io.Writer) *flag.FlagSet {
	f := flag.NewFlagSet("gopi", flag.ContinueOnError)
	f.SetOutput(stderr)
	if o.engine == "" {
		o.engine = "session"
	}
	o.resourceFlags(f)
	f.StringVar(&o.models, "models", "", "comma-separated models to cycle in this session")
	f.StringVar(&o.sourceFork, "fork", "", "start a new session from a saved transcript")
	f.StringVar(&o.sessionName, "name", "", "display name for this session")
	f.IntVar(&o.compactTokens, "compact-at", 0, "override the model's automatic compaction threshold in input tokens (0 disables proactive compaction)")
	f.IntVar(&o.keepMessages, "keep-messages", 4, "recent messages to retain during automatic compaction")
	f.StringVar(&o.thinking, "thinking", "", "model reasoning level")
	f.StringVar(&o.providerName, "provider", "", "provider name from models.json")
	f.StringVar(&o.apiKey, "api-key", "", "API key override")
	f.BoolVar(&o.listModels, "list-models", false, "list registered models and exit")
	f.StringVar(&o.mode, "mode", "auto", "auto, tui, text, json or rpc")
	f.StringVar(&o.tuiMode, "tui-mode", "", "terminal display: fullscreen or regular")
	f.BoolVar(&o.offline, "offline", offlineEnv(), "skip automatic network activity")
	f.StringVar(&o.engine, "engine", o.engine, "session or durable")
	f.StringVar(&o.api, "api", os.Getenv("GOPI_API"), "openai-responses, openai-completions or anthropic-messages")
	f.StringVar(&o.endpoint, "base-url", os.Getenv("GOPI_BASE_URL"), "model API base URL")
	f.StringVar(&o.model, "model", os.Getenv("GOPI_MODEL"), "model ID sent to the provider")
	f.StringVar(&o.session, "session", "", "open a session by path or ID prefix")
	f.StringVar(&o.system, "system-prompt", "", "use system text or a file in place of the default prompt")
	f.StringVar(&o.toolExecution, "tool-execution", "", "tool batch policy: parallel (default) or sequential")
	f.StringVar(&o.tools, "tools", "read,write,edit,bash", "comma-separated tool names")
	f.StringVar(&o.tools, "t", "read,write,edit,bash", "tool selection")
	f.StringVar(&o.excludeTools, "exclude-tools", "", "tool patterns to disable")
	f.BoolVar(&o.ephemeral, "no-session", false, "use an ephemeral session")
	f.BoolVar(&o.print, "print", false, "print the final reply")
	f.BoolVar(&o.print, "p", false, "print the final reply")
	f.BoolVar(&o.openAIGrammarTools, "openai-grammar-tools", false, "enable native grammar tools on the direct OpenAI Responses endpoint")
	f.BoolVar(&o.deepSeekThinking, "deepseek-thinking", false, "enable DeepSeek thinking with Chat Completions")
	f.BoolVar(&o.latest, "continue", false, "continue the most recent session in this directory")
	f.BoolVar(&o.latest, "c", false, "continue the most recent session")
	f.BoolVar(&o.resume, "resume", false, "select a saved session")
	f.BoolVar(&o.resume, "r", false, "select a saved session")
	f.StringVar(&o.sessionDir, "session-dir", "", "directory for this project's sessions")
	f.StringVar(&o.sessionID, "session-id", "", "open or create a named session")
	f.StringVar(&o.exportPath, "export", "", "export a saved session to HTML or JSONL and exit")
	f.StringVar(&o.trust, "trust", "", "save the project trust decision (yes or no)")
	f.BoolVar(&o.noTools, "no-tools", false, "disable all tool calls")
	f.BoolVar(&o.noMCP, "no-mcp", false, "disable MCP servers")
	f.BoolVar(&o.noExtensions, "no-extensions", false, "disable executable extensions")
	f.BoolVar(&o.version, "version", false, "print build version")
	f.BoolVar(&o.version, "v", false, "print build version")
	f.Usage = func() {
		fmt.Fprintln(stderr, "Usage: gopi [options] [@file ...] [prompt ...]")
		fmt.Fprintln(stderr, "       gopi install|remove SOURCE [--local]")
		fmt.Fprintln(stderr, "       gopi list | config [--local]")
		fmt.Fprintln(stderr, "      ", connectUsage)
		fmt.Fprintln(stderr, "       gopi update [--extensions | --models | --self | --all | SOURCE]")
		fmt.Fprintln(stderr, "       gopi mcp add|remove|list|enable|disable|exposure|login|logout")
		fmt.Fprintln(stderr, "      ", importDurableUsage)
		f.PrintDefaults()
	}
	return f
}

func parseOptions(args []string, stderr io.Writer, specs []extensions.Flag, launchEngine string) (options, error) {
	o := options{engine: launchEngine, engineExplicit: launchEngine != ""}
	f := newOptionsFlagSet(&o, stderr)
	if err := addExtensionFlags(f, specs, stderr); err != nil {
		return o, err
	}
	flags, operands := splitArguments(f, args, false)
	if err := validateExtensionFlagSyntax(f, flags, specs); err != nil {
		return o, err
	}
	if err := f.Parse(flags); err != nil {
		return o, err
	}
	o.args = operands
	f.Visit(func(opt *flag.Flag) {
		if opt.Name == "compact-at" {
			o.compactTokensExplicit = true
		}
		if opt.Name == "tui-mode" {
			o.tuiModeExplicit = true
		}
		if opt.Name == "use-theme" {
			o.themeExplicit = true
		}
		if opt.Name == "engine" {
			o.engineExplicit = true
		}
		if opt.Name == "models" {
			o.modelsExplicit = true
		}
		if opt.Name == "tools" || opt.Name == "t" {
			o.toolsExplicit = true
		}
	})
	o.flagOverrides = extensionFlagOverrides(f, specs)
	if o.print {
		if o.mode == "auto" {
			o.mode = "text"
		}
		if o.mode == "tui" || o.mode == "rpc" {
			return o, errors.New("--print conflicts with --mode " + o.mode)
		}
	}
	switch o.mode {
	case "auto", "text", "json", "rpc", "tui":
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
	switch o.engine {
	case "session", "durable":
	default:
		return o, fmt.Errorf("unknown engine %q", o.engine)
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
	if o.mode == "rpc" && len(o.args) > 0 {
		return o, errors.New("RPC reads commands from stdin")
	}
	if o.noTools {
		o.tools = ""
	}
	return o, nil
}

func offlineEnv() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("GOPI_OFFLINE"))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func (o options) explicitEndpoint() bool {
	return o.endpoint != "" || o.api != "" || o.deepSeekThinking || o.apiKey != "" || os.Getenv("GOPI_API_KEY") != ""
}

func (o options) providerConfig() (provider.Config, string, error) {
	api := provider.API(o.api)
	if api == "" {
		api = provider.OpenAIResponses
	}
	model := o.model
	key := os.Getenv("GOPI_API_KEY")
	if o.endpoint == "" {
		switch api {
		case provider.AnthropicMessages:
			if key == "" {
				key = os.Getenv("ANTHROPIC_API_KEY")
			}
			if model == "" {
				model = "claude-opus-5-5"
			}
		case provider.OpenAIResponses, provider.OpenAIChatCompletions:
			if o.deepSeekThinking {
				if key == "" {
					key = os.Getenv("DEEPSEEK_API_KEY")
				}
				if model == "" {
					model = "deepseek-flash"
				}
			} else {
				if key == "" {
					key = os.Getenv("OPENAI_API_KEY")
				}
				if model == "" {
					model = "gpt-6.2-sol"
				}
			}
		}
	}
	if strings.TrimSpace(model) == "" {
		return provider.Config{}, "", errors.New("set --model or GOPI_MODEL for this endpoint")
	}
	return provider.Config{
		API: api, BaseURL: o.endpoint, APIKey: key, DeepSeekThinking: o.deepSeekThinking,
		SupportsOpenAIGrammarTools: o.openAIGrammarTools,
	}, model, nil
}

func agentHome() (string, error) {
	if dir := os.Getenv("GOPI_HOME"); dir != "" {
		return filepath.Abs(dir)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".gopi"), nil
}
