package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/tsukisic/gopi/mcptools"
)

const mcpUsage = `Usage: gopi mcp <command>
  add NAME [--local] [--env KEY=VALUE] [--cwd PATH] -- PROGRAM [ARG...]
  add NAME [--local] --url URL [--header KEY=VALUE] [--bearer-token-env-var NAME]
  remove NAME [--local]
  list [--local] [--json]
  enable|disable NAME [--local]
  exposure NAME direct|deferred|codemode|hidden [--tool PATTERN] [--local]
  login NAME [--local] [--timeout SECONDS]
  logout NAME [--local]`

func mcpCommand(ctx context.Context, args []string, cwd, home string, out io.Writer) (bool, error) {
	if len(args) == 0 || args[0] != "mcp" {
		return false, nil
	}
	_, err := runMCPCommand(ctx, args[1:], cwd, home, trustUnresolved, out)
	return true, err
}

// mcpSlash runs the same command grammar using a raw slash-command argument
// string. On a successful change in the active scope it calls reload.
func mcpSlash(ctx context.Context, args, cwd, home string, trusted bool, out io.Writer, reload func(context.Context) error) error {
	fields, err := splitMCPArgs(args)
	if err != nil {
		return err
	}
	if len(fields) == 1 && fields[0] == "reload" {
		if reload != nil {
			return reload(ctx)
		}
		return nil
	}
	changed, err := runMCPCommand(ctx, fields, cwd, home, trustState(trusted), out)
	if !changed || reload == nil {
		return err
	}
	return errors.Join(err, reload(ctx))
}

type mcpArguments struct {
	local, json bool
	operands    []string
	command     []string
	values      map[string]string
	env         map[string]string
	headers     map[string]string
}

func runMCPCommand(ctx context.Context, args []string, cwd, home string, trust projectTrust, out io.Writer) (changed bool, err error) {
	action := "list"
	if len(args) != 0 {
		action, args = args[0], args[1:]
	}
	if action == "help" || action == "--help" || action == "-h" {
		_, err := fmt.Fprintln(out, mcpUsage)
		return false, err
	}
	var wantOperands int
	switch action {
	case "list":
	case "add", "remove", "enable", "disable", "login", "logout":
		wantOperands = 1
	case "exposure":
		wantOperands = 2
	default:
		return false, fmt.Errorf("unknown MCP command %q", action)
	}
	parsed, err := parseMCPArguments(action, args)
	if err != nil {
		return false, err
	}
	if len(parsed.operands) != wantOperands {
		return false, fmt.Errorf("invalid operands for mcp %s\n%s", action, mcpUsage)
	}
	if trust == trustUnresolved {
		trust, _, err = (options{}).resolveProjectTrust(cwd, home)
		if err != nil {
			return false, err
		}
	}
	trusted := trust == trustAllowed
	editor := mcptools.ConfigEditor{CWD: cwd, Home: home, Trusted: trusted}
	if action == "list" {
		list, err := editor.List(ctx, parsed.local)
		return false, errors.Join(writeMCPList(out, list, parsed.json), err)
	}
	name := parsed.operands[0]
	switch action {
	case "add":
		var server mcptools.ServerConfig
		server, err = parsed.server()
		if err == nil {
			err = editor.Add(ctx, parsed.local, name, server)
		}
	case "remove":
		err = editor.Remove(ctx, parsed.local, name)
	case "enable", "disable":
		err = editor.SetEnabled(ctx, parsed.local, name, action == "enable")
	case "exposure":
		err = editor.SetExposure(ctx, parsed.local, name, mcptools.Exposure(parsed.operands[1]), parsed.values["tool"])
	case "login":
		duration, timeoutErr := mcpLoginTimeout(parsed.values["timeout"])
		if timeoutErr != nil {
			return false, timeoutErr
		}
		loginCtx, cancel := context.WithTimeout(ctx, duration)
		defer cancel()
		err = editor.Login(loginCtx, name, parsed.local, func(url string) error {
			if _, err := fmt.Fprintln(out, "Open this URL to sign in to MCP\n"+url); err != nil {
				return err
			}
			openMCPBrowser(url)
			return nil
		})
	case "logout":
		err = editor.Logout(ctx, name, parsed.local)
	}
	if err != nil {
		return false, err
	}
	scope := "user"
	if parsed.local {
		scope = "project"
	}
	_, err = fmt.Fprintf(out, "%s %s (%s)\n", action, name, scope)
	if parsed.local && !trusted {
		_, noteErr := fmt.Fprintln(out, "Project configuration takes effect after project trust is granted.")
		return false, errors.Join(err, noteErr)
	}
	return true, err
}

func parseMCPArguments(action string, argv []string) (mcpArguments, error) {
	parsed := mcpArguments{values: make(map[string]string), env: make(map[string]string), headers: make(map[string]string)}
	for i := 0; i < len(argv); i++ {
		arg := argv[i]
		if action == "add" && (arg == "--" || (len(parsed.operands) == 1 && !strings.HasPrefix(arg, "-"))) {
			if arg == "--" {
				i++
			}
			parsed.command = argv[i:]
			break
		}
		switch arg {
		case "--local", "-l":
			parsed.local = true
			continue
		case "--json":
			if action != "list" {
				return parsed, fmt.Errorf("%s only applies to mcp list", arg)
			}
			parsed.json = true
			continue
		}
		if !strings.HasPrefix(arg, "-") {
			parsed.operands = append(parsed.operands, arg)
			continue
		}
		option, value, hasValue := strings.Cut(strings.TrimPrefix(arg, "--"), "=")
		if !strings.HasPrefix(arg, "--") || !mcpValueOption(action, option) {
			return parsed, fmt.Errorf("unknown option %q for mcp %s", arg, action)
		}
		if !hasValue {
			i++
			if i == len(argv) || strings.HasPrefix(argv[i], "--") {
				return parsed, fmt.Errorf("--%s requires a value", option)
			}
			value = argv[i]
		}
		if option == "env" || option == "header" {
			key, val, ok := strings.Cut(value, "=")
			if !ok || key == "" {
				return parsed, fmt.Errorf("--%s expects KEY=VALUE", option)
			}
			if option == "env" {
				if !envName.MatchString(key) {
					return parsed, fmt.Errorf("invalid environment variable name %q", key)
				}
				parsed.env[key] = val
			} else {
				parsed.headers[http.CanonicalHeaderKey(key)] = val
			}
			continue
		}
		if value == "" {
			return parsed, fmt.Errorf("--%s requires a nonempty value", option)
		}
		parsed.values[option] = value
	}
	return parsed, nil
}

func mcpValueOption(action, option string) bool {
	switch action {
	case "add":
		switch option {
		case "env", "cwd", "url", "header", "bearer-token-env-var", "exposure", "description",
			"oauth-client-id", "oauth-client-secret", "oauth-client-name", "oauth-client-registration",
			"oauth-client-metadata-url", "oauth-callback-port", "oauth-callback-url", "oauth-scope":
			return true
		}
	case "exposure":
		return option == "tool"
	case "login":
		return option == "timeout"
	}
	return false
}

var envName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func (p mcpArguments) server() (mcptools.ServerConfig, error) {
	option := p.values
	server := mcptools.ServerConfig{
		URL: option["url"], Description: option["description"],
		Exposure: mcptools.Exposure(option["exposure"]),
	}
	httpMode := server.URL != ""
	if httpMode == (len(p.command) != 0) {
		return server, errors.New("provide one --url URL or a stdio command after --")
	}
	hasOAuth := false
	for key := range option {
		if strings.HasPrefix(key, "oauth-") {
			hasOAuth = true
		}
	}
	if !httpMode {
		if hasOAuth || len(p.headers) != 0 || option["bearer-token-env-var"] != "" {
			return server, errors.New("OAuth and headers apply to HTTP servers")
		}
		server.Command, server.Args = p.command[0], p.command[1:]
		server.CWD, server.Env = option["cwd"], p.env
		return server, nil
	}
	if len(p.env) != 0 || option["cwd"] != "" {
		return server, errors.New("--env and --cwd apply to stdio servers")
	}
	server.Headers = p.headers
	if variable := option["bearer-token-env-var"]; variable != "" {
		if !envName.MatchString(variable) {
			return server, fmt.Errorf("invalid bearer token environment variable %q", variable)
		}
		if _, ok := server.Headers["Authorization"]; ok {
			return server, errors.New("choose one Authorization header or bearer token environment variable")
		}
		server.Headers["Authorization"] = "Bearer ${" + variable + "}"
	}
	if hasOAuth {
		port := 0
		if value := option["oauth-callback-port"]; value != "" {
			n, err := strconv.Atoi(value)
			if err != nil || n < 1 || n > 65535 {
				return server, errors.New("--oauth-callback-port must be between 1 and 65535")
			}
			port = n
		}
		server.OAuth = &mcptools.OAuthConfig{
			ClientID: option["oauth-client-id"], ClientSecret: option["oauth-client-secret"],
			ClientName: option["oauth-client-name"], ClientRegistration: option["oauth-client-registration"],
			ClientMetadataURL: option["oauth-client-metadata-url"], CallbackPort: port,
			CallbackURL: option["oauth-callback-url"], Scope: option["oauth-scope"],
		}
	}
	return server, nil
}

func writeMCPList(out io.Writer, list mcptools.ServerList, jsonMode bool) error {
	if jsonMode {
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(list)
	}
	var result strings.Builder
	if len(list.Servers) == 0 && len(list.Errors) == 0 {
		fmt.Fprintln(&result, "No MCP servers configured.")
	}
	for _, server := range list.Servers {
		fmt.Fprintf(&result, "%s\t%s\t%s\t%s\t%s\n", server.Name, server.State, server.Transport, server.Exposure, server.Scope)
		for _, tool := range server.Tools {
			if exposure, ok := server.Overrides[tool]; ok {
				fmt.Fprintf(&result, "  %s [%s]\n", tool, exposure)
			} else {
				fmt.Fprintln(&result, "  "+tool)
			}
		}
		if server.Error != "" {
			fmt.Fprintln(&result, "  "+server.Error)
		}
	}
	for _, err := range list.Errors {
		fmt.Fprintln(&result, err)
	}
	_, err := io.WriteString(out, result.String())
	return err
}

func mcpLoginTimeout(value string) (time.Duration, error) {
	if value == "" {
		return 5 * time.Minute, nil
	}
	seconds, err := strconv.ParseInt(value, 10, 32)
	if err != nil || seconds <= 0 {
		return 0, errors.New("--timeout requires positive seconds")
	}
	return time.Duration(seconds) * time.Second, nil
}

func openMCPBrowser(url string) error {
	command := "xdg-open"
	if runtime.GOOS == "darwin" {
		command = "open"
	}
	process := exec.Command(command, url)
	if err := process.Start(); err != nil {
		return err
	}
	go process.Wait()
	return nil
}

func splitMCPArgs(input string) ([]string, error) {
	var args []string
	var word strings.Builder
	var quote rune
	var started, escaped bool
	for _, r := range input {
		switch {
		case escaped:
			if quote == '"' && r != '"' && r != '\\' && r != '$' {
				word.WriteRune('\\')
			}
			word.WriteRune(r)
			escaped = false
		case r == '\\' && quote != '\'':
			escaped = true
			started = true
		case quote != 0:
			if r == quote {
				quote = 0
			} else {
				word.WriteRune(r)
			}
		case r == '\'' || r == '"':
			quote = r
			started = true
		case unicode.IsSpace(r):
			if started {
				args = append(args, word.String())
				word.Reset()
				started = false
			}
		default:
			word.WriteRune(r)
			started = true
		}
	}
	if quote != 0 || escaped {
		return nil, errors.New("unterminated quote or escape in MCP command")
	}
	if started {
		args = append(args, word.String())
	}
	return args, nil
}
