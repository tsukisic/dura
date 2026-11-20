package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"

	"github.com/charmbracelet/x/term"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
)

const authUsage = `Usage: gopi auth login [PROVIDER] [--api-key [KEY] | --stdin]
       gopi auth logout [PROVIDER]
       gopi auth check [--provider NAME] [--model MODEL] [--json] [--credentials] [--no-refresh]
       gopi auth print-api-key [--provider NAME] [--model MODEL]
       Use --base-url URL to select an endpoint-specific key.`

const maxAPIKeyLength = 16 << 10

var (
	authProviderName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]*$`)
	errAPIKeyMissing = errors.New("API key is not configured")
)

type apiKeyScope struct {
	provider string
	endpoint string
}

func newAPIKeyScope(name, baseURL string) (apiKeyScope, error) {
	if !authProviderName.MatchString(name) {
		return apiKeyScope{}, errors.New("invalid API key provider name")
	}
	scope := apiKeyScope{provider: name}
	if baseURL == "" {
		return scope, nil
	}
	endpoint, err := url.Parse(baseURL)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.Fragment != "" ||
		(endpoint.Scheme != "https" && endpoint.Scheme != "http") {
		return apiKeyScope{}, errors.New("invalid API key endpoint URL")
	}
	endpoint.Host = strings.ToLower(endpoint.Host)
	path := strings.TrimRight(endpoint.EscapedPath(), "/")
	for _, suffix := range []string{"/chat/completions", "/responses", "/messages"} {
		if root, found := strings.CutSuffix(path, suffix); found {
			path = root
			break
		}
	}
	scope.endpoint = endpoint.Scheme + "://" + endpoint.Host + path
	if endpoint.RawQuery != "" {
		scope.endpoint += "?" + endpoint.RawQuery
	}
	if scope.endpoint == defaultAuthEndpoint(name) {
		scope.endpoint = ""
	}
	return scope, nil
}

func defaultAuthEndpoint(name string) string {
	switch name {
	case "openai":
		return "https://api.openai.com/v1"
	case "anthropic":
		return "https://api.anthropic.com/v1"
	case "deepseek":
		return "https://api.deepseek.com"
	}
	return ""
}

func directAuthProvider(cfg provider.Config) string {
	if cfg.API == provider.AnthropicMessages {
		return "anthropic"
	}
	if cfg.DeepSeekThinking {
		return "deepseek"
	}
	return "openai"
}

func authScopeForConfig(name string, cfg provider.Config) (apiKeyScope, error) {
	endpoint := cfg.BaseURL
	if endpoint == "" {
		endpoint = defaultAuthEndpoint(directAuthProvider(cfg))
	}
	return newAPIKeyScope(name, endpoint)
}

func (s apiKeyScope) path(home string) string {
	digest := sha256.Sum256([]byte(s.provider + "\x00" + s.endpoint))
	return filepath.Join(home, "api-keys", fmt.Sprintf("%x.key", digest))
}

func (s apiKeyScope) storedKey(home string) (string, error) {
	key, err := readStoredAPIKey(s.path(home))
	if err != nil || key != "" || s.endpoint == "" || defaultAuthEndpoint(s.provider) != "" {
		return key, err
	}
	// A custom provider name identifies a user-configured endpoint. An
	// endpoint-specific key can override its provider-wide key.
	return readStoredAPIKey((apiKeyScope{provider: s.provider}).path(home))
}

func readStoredAPIKey(path string) (string, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		return "", errors.New("stored API key must be a regular file with mode 0600")
	}
	key, err := io.ReadAll(io.LimitReader(file, maxAPIKeyLength+1))
	if err != nil {
		return "", err
	}
	if err := validateAPIKey(string(key)); err != nil {
		return "", errors.New("stored API key is invalid")
	}
	return string(key), nil
}

func validateAPIKey(key string) error {
	if len(key) == 0 || len(key) > maxAPIKeyLength {
		return errors.New("API key is empty or too long")
	}
	for _, b := range []byte(key) {
		if b < 33 || b > 126 {
			return errors.New("API key contains whitespace or characters invalid in an HTTP header")
		}
	}
	return nil
}

func (s apiKeyScope) save(home, key string) error {
	if err := validateAPIKey(key); err != nil {
		return err
	}
	path := s.path(home)
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, ".api-key-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	err = file.Chmod(0600)
	if err == nil {
		_, err = file.WriteString(key)
	}
	if err == nil {
		err = file.Sync()
	}
	if err := errors.Join(err, file.Close()); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

type authOptions struct {
	action      string
	provider    string
	model       string
	baseURL     string
	key         string
	inline      bool
	stdin       bool
	json        bool
	credentials bool
}

func parseAuthOptions(args []string) (authOptions, error) {
	var opts authOptions
	if len(args) == 0 {
		return opts, errors.New(authUsage)
	}
	opts.action = args[0]
	switch opts.action {
	case "login", "logout", "check", "print-api-key":
	case "help", "--help", "-h":
		return authOptions{action: "help"}, nil
	default:
		return opts, errors.New(authUsage)
	}
	for i := 1; i < len(args); i++ {
		arg := args[i]
		flag, value, equal := strings.Cut(arg, "=")
		switch flag {
		case "--provider", "--model", "--base-url", "--api-key":
			if !equal && i+1 < len(args) && !strings.HasPrefix(args[i+1], "--") {
				i++
				value = args[i]
				equal = true
			}
			if !equal && flag != "--api-key" {
				return opts, fmt.Errorf("%s requires a value", flag)
			}
			if equal && value == "" {
				return opts, fmt.Errorf("%s requires a nonempty value", flag)
			}
			switch flag {
			case "--provider":
				if opts.provider != "" {
					return opts, errors.New("choose one provider")
				}
				opts.provider = value
			case "--model":
				opts.model = value
			case "--base-url":
				opts.baseURL = value
			case "--api-key":
				opts.key, opts.inline = value, equal
				opts.stdin = opts.stdin || !equal
			}
		case "--stdin":
			if equal {
				return opts, errors.New("--stdin takes no value")
			}
			opts.stdin = true
		case "--json", "--credentials", "--no-refresh":
			if equal {
				return opts, fmt.Errorf("%s takes no value", flag)
			}
			if opts.action != "check" {
				return opts, fmt.Errorf("%s applies to auth check", flag)
			}
			if flag == "--json" {
				opts.json = true
			} else if flag == "--credentials" {
				opts.credentials = true
			}
		default:
			if strings.HasPrefix(arg, "-") || opts.provider != "" {
				return opts, errors.New(authUsage)
			}
			opts.provider = arg
		}
	}
	if opts.action != "login" && (opts.inline || opts.stdin) {
		return opts, errors.New("API key input applies to auth login")
	}
	if opts.inline && opts.stdin {
		return opts, errors.New("choose one of --api-key KEY or stdin")
	}
	if opts.model != "" && (opts.action == "login" || opts.action == "logout" || opts.baseURL != "") {
		return opts, errors.New("--model applies to auth check or print-api-key without --base-url")
	}
	if opts.provider == "" && opts.model == "" {
		opts.provider = "openai"
	}
	if opts.provider != "" && !authProviderName.MatchString(opts.provider) {
		return opts, errors.New("invalid API key provider name")
	}
	return opts, nil
}

// authCommand handles the shell command before session and model setup.
func authCommand(ctx context.Context, args []string, cwd, home string, in io.Reader, out, stderr io.Writer) (bool, error) {
	if len(args) == 0 || args[0] != "auth" {
		return false, nil
	}
	opts, err := parseAuthOptions(args[1:])
	if err != nil {
		if opts.action == "check" {
			err = &AuthCheckExit{Code: 2, cause: err}
		}
		return true, err
	}
	var registry *provider.Registry
	if opts.action == "login" || opts.action == "check" {
		registry, err = loadAuthRegistry(ctx, opts, cwd, home)
		if err != nil {
			if opts.action == "check" && ctx.Err() == nil {
				return true, writeAuthCheck(out, opts, opts.checkName(), "invalid", "invalid_state", "", err)
			}
			return true, err
		}
	}
	err = runAuth(ctx, opts, home, registry, out, func(context.Context) (string, error) {
		return readAPIKey(in, stderr)
	})
	return true, err
}

func loadAuthRegistry(ctx context.Context, opts authOptions, cwd, home string) (_ *provider.Registry, err error) {
	var cliOpts options
	trusted, err := cliOpts.effectiveTrust(cwd, home)
	if err != nil {
		return nil, err
	}
	registry, err := loadModelRegistry(cwd, home, trusted)
	if err != nil {
		return nil, err
	}
	if opts.model == "" && authProviderKnown(registry, opts.provider) {
		return registry, nil
	}
	if opts.model != "" {
		if _, err := registry.Resolve(opts.modelSelector()); err == nil {
			return registry, nil
		}
	}
	res, err := resources.Load(cwd, home, trusted)
	if err != nil {
		return nil, err
	}
	generation, err := startExtensionGeneration(ctx, res, nil)
	if err != nil {
		return nil, err
	}
	if generation == nil {
		return registry, nil
	}
	defer func() { err = errors.Join(err, generation.host.Close()) }()
	catalog, err := generation.discover(ctx, res.CWD, "startup", nil)
	if err != nil {
		return nil, err
	}
	return withExtensionModels(registry, catalog.Resources())
}

// authSlash uses a frontend's masked prompt for login. Its output is safe to
// render in the conversation UI.
func authSlash(ctx context.Context, args, home string, registry *provider.Registry, readKey func(context.Context) (string, error)) (string, error) {
	fields, err := splitMCPArgs(args)
	if err != nil {
		return "", err
	}
	if len(fields) == 0 {
		fields = []string{"check"}
	}
	opts, err := parseAuthOptions(fields)
	if err != nil {
		return "", err
	}
	if opts.inline || opts.stdin {
		return "", errors.New("use the masked login prompt or the shell auth login command for API key input")
	}
	if opts.action == "print-api-key" || opts.credentials {
		return "", errors.New("use the shell auth print-api-key command to read the API key")
	}
	var out strings.Builder
	err = runAuth(ctx, opts, home, registry, &out, readKey)
	return strings.TrimSpace(out.String()), err
}

func readAPIKey(in io.Reader, stderr io.Writer) (string, error) {
	if in == nil {
		return "", errors.New("provide an API key on stdin")
	}
	var raw []byte
	var err error
	if file, ok := in.(*os.File); ok && term.IsTerminal(file.Fd()) {
		if _, err := fmt.Fprint(stderr, "API key: "); err != nil {
			return "", err
		}
		raw, err = term.ReadPassword(file.Fd())
		fmt.Fprintln(stderr)
	} else {
		raw, err = io.ReadAll(io.LimitReader(in, maxAPIKeyLength+3))
	}
	if err != nil {
		return "", err
	}
	value := bytes.TrimSuffix(bytes.TrimSuffix(raw, []byte("\n")), []byte("\r"))
	return string(value), nil
}

func runAuth(ctx context.Context, opts authOptions, home string, registry *provider.Registry, out io.Writer, readKey func(context.Context) (string, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if opts.action == "help" {
		_, err := fmt.Fprintln(out, authUsage)
		return err
	}
	if (opts.action == "login" || opts.action == "check") && opts.provider != "" && !authProviderKnown(registry, opts.provider) {
		err := fmt.Errorf("unknown provider %q", opts.provider)
		if opts.action == "check" {
			return writeAuthCheck(out, opts, opts.provider, "not_ready", "provider_not_found", "", err)
		}
		return err
	}
	if opts.model == "" && opts.baseURL == "" {
		opts.baseURL = os.Getenv("GOPI_BASE_URL")
	}
	switch opts.action {
	case "login", "logout":
		scope, err := newAPIKeyScope(opts.provider, opts.baseURL)
		if err != nil {
			return err
		}
		if opts.action == "logout" {
			err := os.Remove(scope.path(home))
			if errors.Is(err, os.ErrNotExist) {
				_, err = fmt.Fprintf(out, "No saved API key for %s at the selected endpoint\n", scope.provider)
				return err
			}
			if err != nil {
				return err
			}
			_, err = fmt.Fprintf(out, "Removed saved API key for %s\n", scope.provider)
			return err
		}
		key := opts.key
		if !opts.inline {
			if readKey == nil {
				return errors.New("use the shell auth login command or a masked prompt to enter the API key")
			}
			key, err = readKey(ctx)
			if err != nil {
				return err
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := scope.save(home, key); err != nil {
			return err
		}
		_, err = fmt.Fprintf(out, "Saved API key for %s\n", scope.provider)
		return err
	}
	key, name, err := resolveAuthCommand(opts, home, registry)
	if err != nil && opts.action == "check" {
		return writeAuthCheck(out, opts, opts.checkName(), "invalid", "invalid_state", "", err)
	}
	if err != nil {
		return err
	}
	if opts.action == "print-api-key" {
		if key == "" {
			return errAPIKeyMissing
		}
		_, err := fmt.Fprintln(out, key)
		return err
	}
	if key == "" {
		return writeAuthCheck(out, opts, name, "not_ready", "credentials_not_configured", "", errAPIKeyMissing)
	}
	return writeAuthCheck(out, opts, name, "ready", "", key, nil)
}

func (opts authOptions) checkName() string {
	if opts.provider != "" {
		return opts.provider
	}
	return opts.model
}

// AuthCheckExit carries the shell status. Reported means stdout already contains the result.
type AuthCheckExit struct {
	Code     int
	Reported bool
	cause    error
}

func (e *AuthCheckExit) Error() string { return e.cause.Error() }
func (e *AuthCheckExit) Unwrap() error { return e.cause }

func writeAuthCheck(out io.Writer, opts authOptions, name, status, reason, key string, cause error) error {
	result := struct {
		Provider    string `json:"provider"`
		Status      string `json:"status"`
		Reason      string `json:"reason,omitempty"`
		AuthType    string `json:"authType,omitempty"`
		Credentials string `json:"credentials,omitempty"`
	}{Provider: name, Status: status, Reason: reason}
	output := status
	if key != "" {
		result.AuthType = "api_key"
		if opts.credentials {
			result.Credentials, output = key, key
		}
	}
	var err error
	if opts.json {
		err = json.NewEncoder(out).Encode(result)
	} else {
		_, err = fmt.Fprintln(out, output)
	}
	if err != nil || cause == nil {
		return err
	}
	code := 1
	if status == "invalid" {
		code = 2
	}
	return &AuthCheckExit{Code: code, Reported: true, cause: cause}
}

func authProviderKnown(registry *provider.Registry, name string) bool {
	return name == llamaProvider || registry.HasProvider(name)
}

func (opts authOptions) modelSelector() string {
	if opts.provider != "" && !strings.HasPrefix(opts.model, opts.provider+"/") {
		return opts.provider + "/" + opts.model
	}
	return opts.model
}

func resolveAuthCommand(opts authOptions, home string, registry *provider.Registry) (key, name string, err error) {
	name = opts.provider
	var configured string
	var extension bool
	scope, err := newAPIKeyScope(name, opts.baseURL)
	if err != nil && name != "" {
		return "", name, err
	}
	if opts.baseURL == "" {
		if registry == nil {
			registry, err = provider.LoadCachedRegistry(home, provider.ModelConfigPath(home))
			if err != nil {
				return "", name, err
			}
		}
		var model provider.Model
		if opts.model != "" {
			model, err = registry.Resolve(opts.modelSelector())
			if err != nil {
				return "", name, err
			}
			name = model.Provider
		} else {
			for _, candidate := range registry.List() {
				if candidate.Provider == name {
					model = candidate
					break
				}
			}
		}
		if model.Provider != "" {
			extension = model.FromExtension() && !model.IsCallback()
			cfg := model.Config()
			configured = cfg.APIKey
			if model.IsCallback() {
				scope, err = newAPIKeyScope(name, "")
			} else {
				scope, err = authScopeForConfig(name, cfg)
			}
			if err != nil {
				return "", name, err
			}
		}
	}
	if override := os.Getenv("GOPI_API_KEY"); override != "" {
		return override, name, nil
	}
	if configured != "" {
		return configured, name, nil
	}
	if extension {
		key, err = readStoredAPIKey(scope.path(home))
	} else {
		key, err = scope.storedKey(home)
	}
	return key, name, err
}
