package mcptools

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/modelcontextprotocol/go-sdk/oauthex"
	"github.com/tsukisic/gopi/resources"
	"golang.org/x/oauth2"
)

// ConfigEditor edits the two MCP scopes and probes the effective configuration.
type ConfigEditor struct {
	CWD, Home string
	Trusted   bool
}

type ServerConfig struct {
	Command     string            `json:"command,omitempty"`
	Args        []string          `json:"args,omitempty"`
	Env         map[string]string `json:"env,omitempty"`
	CWD         string            `json:"cwd,omitempty"`
	URL         string            `json:"url,omitempty"`
	Headers     map[string]string `json:"headers,omitempty"`
	Exposure    Exposure          `json:"exposure,omitempty"`
	Description string            `json:"description,omitempty"`
	OAuth       *OAuthConfig      `json:"oauth,omitempty"`
}

type OAuthConfig struct {
	ClientID           string `json:"clientId,omitempty"`
	ClientSecret       string `json:"clientSecret,omitempty"`
	ClientName         string `json:"clientName,omitempty"`
	ClientRegistration string `json:"clientRegistration,omitempty"`
	ClientMetadataURL  string `json:"clientMetadataUrl,omitempty"`
	CallbackPort       int    `json:"callbackPort,omitempty"`
	CallbackURL        string `json:"callbackUrl,omitempty"`
	Scope              string `json:"scope,omitempty"`
}

func (e ConfigEditor) path(project bool) string {
	dir := e.Home
	if project {
		dir = filepath.Join(e.CWD, resources.ProjectDir)
	}
	return filepath.Join(dir, "mcp.json")
}

type configFile struct {
	fields  map[string]json.RawMessage
	servers map[string]json.RawMessage
}

func readConfigFile(path string) (configFile, error) {
	file := configFile{fields: make(map[string]json.RawMessage), servers: make(map[string]json.RawMessage)}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return file, nil
	}
	if err != nil {
		return file, err
	}
	if err := json.Unmarshal(bytes.TrimPrefix(data, []byte("\xef\xbb\xbf")), &file.fields); err != nil {
		return file, fmt.Errorf("%s: %w", path, err)
	}
	if file.fields == nil {
		return file, fmt.Errorf("%s: expected a JSON object", path)
	}
	if raw, ok := file.fields["mcpServers"]; ok {
		if err := json.Unmarshal(raw, &file.servers); err != nil || file.servers == nil {
			return file, fmt.Errorf("%s: mcpServers must be an object", path)
		}
	}
	return file, nil
}

func (e ConfigEditor) edit(ctx context.Context, project bool, name string, change func(*configFile) error) error {
	if !serverName.MatchString(name) {
		return errors.New("server name must use letters, digits, underscores or hyphens")
	}
	path := e.path(project)
	if project {
		dir := filepath.Dir(path)
		if info, err := os.Lstat(dir); err == nil && !info.IsDir() {
			return fmt.Errorf("%s must be a directory", dir)
		} else if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return withConfigLock(ctx, path, func() error {
		if info, err := os.Lstat(path); err == nil && !info.Mode().IsRegular() {
			return fmt.Errorf("%s must be a regular file", path)
		} else if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		file, err := readConfigFile(path)
		if err != nil {
			return err
		}
		if err := change(&file); err != nil {
			return err
		}
		file.fields["mcpServers"], err = json.Marshal(file.servers)
		if err != nil {
			return err
		}
		return writeConfigJSON(path, file.fields)
	})
}

func (e ConfigEditor) Add(ctx context.Context, project bool, name string, input ServerConfig) error {
	data, err := json.Marshal(input)
	if err != nil {
		return err
	}
	if err := mergeServer(make(map[string]config), make(map[string]string), name, data); err != nil {
		return err
	}
	for key, value := range input.Headers {
		if http.CanonicalHeaderKey(key) == "" || strings.ContainsAny(key, " \t\r\n:") || strings.ContainsAny(value, "\r\n\x00") {
			return fmt.Errorf("invalid HTTP header %q", key)
		}
	}
	if input.OAuth != nil {
		if input.URL == "" || staticAuthorization(input.Headers) {
			return errors.New("OAuth requires an HTTP server without a configured Authorization header")
		}
		if err := input.OAuth.validate(); err != nil {
			return err
		}
	}
	if project {
		inherited, err := readConfigFile(e.path(false))
		if err != nil {
			return err
		}
		for other := range inherited.servers {
			if other != name && namespace(other) == namespace(name) {
				return fmt.Errorf("server %q shares a tool namespace with user server %q", name, other)
			}
		}
	}
	return e.edit(ctx, project, name, func(file *configFile) error {
		for other := range file.servers {
			if other != name && namespace(other) == namespace(name) {
				return fmt.Errorf("server %q shares a tool namespace with %q", name, other)
			}
		}
		file.servers[name] = data
		return nil
	})
}

func (e ConfigEditor) Remove(ctx context.Context, project bool, name string) error {
	return e.edit(ctx, project, name, func(file *configFile) error {
		if _, ok := file.servers[name]; !ok {
			return fmt.Errorf("%s: no server %q", e.path(project), name)
		}
		delete(file.servers, name)
		return nil
	})
}

func (e ConfigEditor) SetEnabled(ctx context.Context, project bool, name string, enabled bool) error {
	return e.changeServer(ctx, project, name, func(fields, inherited map[string]json.RawMessage) error {
		fields["enabled"], _ = json.Marshal(enabled)
		return nil
	})
}

// SetExposure sets the server exposure, or updates an exact tool or glob rule
// when tool is nonempty. Existing glob order is preserved.
func (e ConfigEditor) SetExposure(ctx context.Context, project bool, name string, exposure Exposure, tool string) error {
	value, err := parseExposure(exposure)
	if err != nil || exposure == "" {
		return fmt.Errorf("invalid exposure %q", exposure)
	}
	return e.changeServer(ctx, project, name, func(fields, inherited map[string]json.RawMessage) error {
		if tool == "" {
			fields["exposure"], _ = json.Marshal(value)
			return nil
		}
		raw := fields["toolExposure"]
		if raw == nil && fields["command"] == nil && fields["url"] == nil && fields["type"] == nil {
			raw = inherited["toolExposure"]
		}
		var rules exposureRules
		if len(raw) != 0 {
			if err := json.Unmarshal(raw, &rules); err != nil {
				return err
			}
		}
		index := slices.IndexFunc(rules, func(rule exposureRule) bool { return rule.pattern == tool })
		if index < 0 {
			rules = append(rules, exposureRule{pattern: tool, exposure: value})
		} else {
			rules[index].exposure = value
		}
		var buf bytes.Buffer
		buf.WriteByte('{')
		for i, rule := range rules {
			if i > 0 {
				buf.WriteByte(',')
			}
			key, _ := json.Marshal(rule.pattern)
			val, _ := json.Marshal(rule.exposure)
			buf.Write(key)
			buf.WriteByte(':')
			buf.Write(val)
		}
		buf.WriteByte('}')
		fields["toolExposure"] = buf.Bytes()
		return nil
	})
}

func (e ConfigEditor) changeServer(ctx context.Context, project bool, name string, update func(fields, inherited map[string]json.RawMessage) error) error {
	var inherited map[string]json.RawMessage
	if project {
		global, err := readConfigFile(e.path(false))
		if err != nil {
			return err
		}
		if raw := global.servers[name]; raw != nil {
			if err := json.Unmarshal(raw, &inherited); err != nil {
				return err
			}
		}
	}
	return e.edit(ctx, project, name, func(file *configFile) error {
		fields := make(map[string]json.RawMessage)
		if raw := file.servers[name]; raw != nil {
			if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
				return fmt.Errorf("server %q must be an object", name)
			}
		} else if inherited == nil {
			return fmt.Errorf("%s: no server %q", e.path(project), name)
		}
		if err := update(fields, inherited); err != nil {
			return err
		}
		raw, err := json.Marshal(fields)
		if err == nil {
			file.servers[name] = raw
		}
		return err
	})
}

func withConfigLock(ctx context.Context, path string, action func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	for {
		err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			if err := ctx.Err(); err != nil {
				return err
			}
			return action()
		}
		if err != syscall.EWOULDBLOCK && err != syscall.EINTR {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func writeConfigJSON(path string, data any) error {
	encoded, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".mcp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(append(encoded, '\n')); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

type serverEntry struct {
	name, path string
	cfg        config
	oauth      *OAuthConfig
	err        error
}

func readServerEntries(paths []string, declarations ...ServerDeclarations) (map[string]serverEntry, bool, error) {
	entries := make(map[string]serverEntry)
	cfgs := make(map[string]config)
	namespaces := make(map[string]string)
	autoCode := true
	var report []error
	add := func(path, name string, raw json.RawMessage) {
		entry := serverEntry{name: name, path: path, oauth: entries[name].oauth}
		var fields struct {
			Command json.RawMessage `json:"command"`
			URL     json.RawMessage `json:"url"`
			Type    json.RawMessage `json:"type"`
			OAuth   json.RawMessage `json:"oauth"`
		}
		entry.err = mergeServer(cfgs, namespaces, name, raw)
		if entry.err == nil {
			entry.cfg = cfgs[name]
			entry.err = json.Unmarshal(raw, &fields)
		}
		if fields.Command != nil || fields.URL != nil || fields.Type != nil || fields.OAuth != nil {
			entry.oauth = nil
		}
		if entry.err == nil && len(fields.OAuth) != 0 {
			if entry.err = json.Unmarshal(fields.OAuth, &entry.oauth); entry.err == nil && entry.oauth != nil {
				entry.err = entry.oauth.validate()
			}
		}
		if entry.err != nil {
			entry.err = fmt.Errorf("%s: server %q: %w", path, name, entry.err)
		}
		entries[name] = entry
	}
	for _, path := range paths {
		file, err := readConfigFile(path)
		if err != nil {
			report = append(report, err)
			continue
		}
		if raw, ok := file.fields["autoEnableCodemode"]; ok {
			if err := json.Unmarshal(raw, &autoCode); err != nil {
				report = append(report, fmt.Errorf("%s: autoEnableCodemode: %w", path, err))
			}
		}
		for _, name := range slices.Sorted(maps.Keys(file.servers)) {
			add(path, name, file.servers[name])
		}
	}
	for _, declaration := range declarations {
		for _, name := range slices.Sorted(maps.Keys(declaration.Servers)) {
			if previous, exists := entries[name]; exists {
				report = append(report, fmt.Errorf("mcptools: %s: server %q is already registered by %s", declaration.Source, name, previous.path))
				continue
			}
			add(declaration.Source, name, declaration.Servers[name])
		}
	}
	return entries, autoCode, errors.Join(report...)
}

type ServerStatus struct {
	Name      string              `json:"name"`
	Scope     string              `json:"scope"`
	Source    string              `json:"source"`
	State     string              `json:"state"`
	Transport string              `json:"transport,omitempty"`
	Exposure  Exposure            `json:"exposure,omitempty"`
	Enabled   bool                `json:"enabled"`
	Resources bool                `json:"resources,omitempty"`
	Tools     []string            `json:"tools"`
	Overrides map[string]Exposure `json:"toolExposure,omitempty"`
	CanLogin  bool                `json:"-"`
	Error     string              `json:"error,omitempty"`
}

type ServerList struct {
	Servers []ServerStatus `json:"servers"`
	Errors  []string       `json:"errors,omitempty"`
}

// List probes every enabled server in the requested trust scope.
func (e ConfigEditor) List(ctx context.Context, projectOnly bool) (ServerList, error) {
	result := ServerList{Servers: []ServerStatus{}}
	if projectOnly && !e.Trusted {
		return result, fmt.Errorf("%w: %s is ignored. Run gopi --trust yes in the project to enable it", resources.ErrUntrusted, e.path(true))
	}
	paths := []string{e.path(false)}
	if e.Trusted {
		paths = append(paths, e.path(true))
	}
	entries, _, readErr := readServerEntries(paths)
	var failures []error
	if readErr != nil {
		result.Errors = append(result.Errors, readErr.Error())
		failures = append(failures, readErr)
	}
	var selected []serverEntry
	for _, name := range slices.Sorted(maps.Keys(entries)) {
		entry := entries[name]
		if projectOnly && entry.path != e.path(true) {
			continue
		}
		selected = append(selected, entry)
	}
	result.Servers = make([]ServerStatus, len(selected))
	probeErrors := make([]error, len(selected))
	var probes sync.WaitGroup
	for index, entry := range selected {
		probes.Go(func() {
			status, err := probeServer(ctx, e.CWD, e.Home, entry)
			if entry.path == e.path(true) {
				status.Scope = "project"
			}
			result.Servers[index], probeErrors[index] = status, err
		})
	}
	probes.Wait()
	for index, err := range probeErrors {
		if err != nil {
			failures = append(failures, fmt.Errorf("server %q: %w", selected[index].name, err))
		}
	}
	return result, errors.Join(failures...)
}

func statusForEntry(entry serverEntry) ServerStatus {
	cfg := entry.cfg
	status := ServerStatus{
		Name: entry.name, Scope: "user", Source: entry.path, Enabled: cfg.enabled(), State: "disabled",
		Exposure: cfg.Exposure, Tools: []string{},
	}
	if cfg.URL != "" {
		status.Transport = "http"
	} else if cfg.Command != "" {
		status.Transport = "stdio"
	}
	if entry.err != nil {
		status.State, status.Error = "invalid", entry.err.Error()
	}
	status.CanLogin = entry.err == nil && canOAuth(cfg)
	return status
}

func probeServer(ctx context.Context, cwd, home string, entry serverEntry) (status ServerStatus, err error) {
	status = statusForEntry(entry)
	if entry.err != nil {
		return status, entry.err
	}
	if !status.Enabled {
		return status, nil
	}
	connected, tools, err := openServer(ctx, cwd, home, entry)
	if connected != nil {
		defer connected.session.Close()
	}
	status.recordConnection(connected, tools, err)
	return status, err
}

// OpenWithCredentials connects the approved paths and reuses stored OAuth tokens.
func OpenWithCredentials(ctx context.Context, cwd, home string, paths []string) (*Manager, error) {
	return OpenWithDeclaredServers(ctx, cwd, home, paths, nil)
}

// ServerDeclarations holds the mcpServers entries supplied by one extension.
type ServerDeclarations struct {
	Source  string
	Servers map[string]json.RawMessage
}

// OpenWithDeclaredServers connects file-based and extension-declared servers
// in one catalog. Extension names must be distinct from file and extension names.
func OpenWithDeclaredServers(ctx context.Context, cwd, home string, paths []string, declarations []ServerDeclarations) (*Manager, error) {
	return OpenConfigured(ctx, cwd, home, paths, declarations, OpenOptions{})
}

// OpenOptions controls which servers are opened and how individual failures
// are reported. With no error callback the entire catalog opens atomically.
type OpenOptions struct {
	LocalOnly     bool
	OnServerError func(error)
}

// OpenConfigured connects each enabled server permitted by opts.
func OpenConfigured(ctx context.Context, cwd, home string, paths []string, declarations []ServerDeclarations, opts OpenOptions) (*Manager, error) {
	cwd, paths, err := configuredPaths(cwd, paths)
	if err != nil {
		return nil, err
	}
	entries, autoCode, err := readServerEntries(paths, declarations...)
	if err != nil {
		return nil, err
	}
	m := &Manager{cwd: cwd, configured: newConfiguredServers(home, paths, declarations, opts, entries, nil)}
	g := &generation{servers: make(map[string]*server), autoCode: autoCode}
	fail := func(err error) (*Manager, error) { return nil, errors.Join(err, g.close()) }
	var tools []toolDefinition
	for _, name := range slices.Sorted(maps.Keys(entries)) {
		entry := entries[name]
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		if entry.err != nil {
			if opts.OnServerError == nil {
				return fail(entry.err)
			}
			opts.OnServerError(entry.err)
			continue
		}
		if !entry.cfg.enabled() || (opts.LocalOnly && entry.cfg.URL != "") {
			continue
		}
		connected, discovered, err := openServer(ctx, cwd, home, entry)
		if err != nil {
			err = fmt.Errorf("mcptools: server %q: %w", name, err)
			if opts.OnServerError == nil {
				return fail(err)
			}
			opts.OnServerError(err)
			status := m.configured.status[name]
			status.recordConnection(nil, nil, err)
			m.configured.status[name] = status
			continue
		}
		g.order = append(g.order, name)
		g.servers[name] = connected
		tools = append(tools, discovered...)
		status := m.configured.status[name]
		status.recordConnection(connected, discovered, nil)
		m.configured.status[name] = status
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	if err := g.installTools(m, g, tools); err != nil {
		return fail(err)
	}
	m.current = g
	for _, name := range g.order {
		m.watchServer(g, name, g.servers[name])
	}
	return m, nil
}

func configuredPaths(cwd string, paths []string) (string, []string, error) {
	cwd, err := filepath.Abs(cwd)
	if err != nil {
		return "", nil, err
	}
	absolute := make([]string, 0, len(paths))
	for _, path := range paths {
		if path == "" {
			return "", nil, errors.New("mcptools: empty config path")
		}
		if !filepath.IsAbs(path) {
			path = filepath.Join(cwd, path)
		}
		absolute = append(absolute, path)
	}
	return cwd, absolute, nil
}

func openServer(ctx context.Context, cwd, home string, entry serverEntry) (*server, []toolDefinition, error) {
	connected, err := connectConfigured(ctx, cwd, home, entry, nil)
	if err != nil {
		return nil, nil, err
	}
	tools, err := discover(ctx, entry.name, connected)
	if err != nil {
		return nil, nil, errors.Join(err, connected.session.Close())
	}
	return connected, tools, nil
}

func connectConfigured(ctx context.Context, cwd, home string, entry serverEntry, login auth.OAuthHandler) (*server, error) {
	cfg := entry.cfg
	if cfg.URL == "" || staticAuthorization(cfg.Headers) {
		return connect(ctx, cwd, cfg)
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.timeout())
	defer cancel()
	transport, err := httpTransport(cfg)
	if err != nil {
		return nil, err
	}
	stream := transport.(*mcp.StreamableClientTransport)
	if login == nil {
		store := credentialStore{home: home, name: entry.name, endpoint: cfg.URL}
		login = cachedOAuth{store: store}
	}
	stream.OAuthHandler = login
	client := mcp.NewClient(&mcp.Implementation{Name: "gopi", Version: "1"}, &mcp.ClientOptions{Capabilities: &mcp.ClientCapabilities{}})
	session, err := connectClient(ctx, client, stream)
	if err != nil {
		return nil, err
	}
	info := session.InitializeResult()
	description := strings.TrimSpace(cfg.Description)
	if description == "" {
		description = strings.TrimSpace(info.Instructions)
	}
	description, _, _ = strings.Cut(description, "\n")
	return &server{
		config: cfg, session: session, description: strings.TrimSpace(description),
		resources: info.Capabilities != nil && info.Capabilities.Resources != nil,
	}, nil
}

func staticAuthorization(headers map[string]string) bool {
	for header := range headers {
		if strings.EqualFold(header, "Authorization") {
			return true
		}
	}
	return false
}

var ErrSignIn = errors.New("MCP server requires sign-in")

func (c OAuthConfig) validate() error {
	switch c.ClientRegistration {
	case "", "auto", "dcr", "cimd":
	default:
		return errors.New("OAuth client registration must be auto, dcr or cimd")
	}
	if c.ClientRegistration == "cimd" && (c.ClientMetadataURL == "" || c.ClientID != "" || c.ClientName != "") {
		return errors.New("cimd requires clientMetadataUrl and is exclusive with clientId and clientName")
	}
	if c.ClientSecret != "" && c.ClientID == "" {
		return errors.New("OAuth clientSecret requires clientId")
	}
	if c.CallbackPort < 0 || c.CallbackPort > 65535 {
		return errors.New("OAuth callback port is outside 0–65535")
	}
	_, err := c.callback()
	return err
}

func (c OAuthConfig) callback() (*url.URL, error) {
	value := c.CallbackURL
	if value == "" {
		value = "http://127.0.0.1/callback"
	}
	u, err := url.Parse(value)
	if err != nil || u.Scheme != "http" || !loopback(u.Hostname()) ||
		u.Path == "" || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		return nil, errors.New("OAuth callback must be a loopback HTTP URL with a path")
	}
	return u, nil
}

func loopback(host string) bool {
	return strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback()
}

func safeOAuthURL(u *url.URL) bool {
	return u != nil && u.Hostname() != "" && u.User == nil && u.Fragment == "" &&
		(u.Scheme == "https" || (u.Scheme == "http" && loopback(u.Hostname())))
}

type oauthTransport struct{}

func (oauthTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !safeOAuthURL(req.URL) {
		return nil, errors.New("OAuth endpoints require HTTPS or loopback HTTP")
	}
	return http.DefaultTransport.RoundTrip(req)
}

var oauthHTTPClient = &http.Client{
	Timeout: 20 * time.Second, Transport: oauthTransport{},
	CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
}

type credentialStore struct {
	home, name, endpoint string
}

type savedOAuth struct {
	Config oauth2.Config `json:"config"`
	Token  oauth2.Token  `json:"token"`
}

func (s credentialStore) path() string {
	key := sha256.Sum256([]byte(s.name + "\x00" + s.endpoint))
	return filepath.Join(s.home, "mcp-auth", fmt.Sprintf("%x.json", key[:]))
}

func (s credentialStore) read() (*savedOAuth, error) {
	data, err := os.ReadFile(s.path())
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var record savedOAuth
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, fmt.Errorf("read MCP credentials for %q: %w", s.name, err)
	}
	return &record, nil
}

func (s credentialStore) save(ctx context.Context, cfg *oauth2.Config, token *oauth2.Token) error {
	return withConfigLock(ctx, s.path(), func() error {
		return writeConfigJSON(s.path(), savedOAuth{Config: *cfg, Token: *token})
	})
}

func (s credentialStore) getToken(ctx context.Context, rejected string) (*oauth2.Token, error) {
	record, err := s.read()
	if err != nil || record == nil {
		return nil, err
	}
	valid := func() bool {
		return record.Token.Valid() && (rejected == "" || record.Token.AccessToken != rejected)
	}
	if valid() {
		return &record.Token, nil
	}
	var token *oauth2.Token
	err = withConfigLock(ctx, s.path(), func() error {
		record, err = s.read()
		if err != nil || record == nil {
			return err
		}
		if valid() {
			token = &record.Token
			return nil
		}
		if record.Token.RefreshToken == "" {
			return fmt.Errorf("%w: %s", ErrSignIn, s.name)
		}
		refreshContext := context.WithValue(ctx, oauth2.HTTPClient, oauthHTTPClient)
		// Clearing expiry alone would make an expired token appear indefinite.
		initial := record.Token
		initial.Expiry = time.Unix(1, 0)
		token, err = record.Config.TokenSource(refreshContext, &initial).Token()
		if err != nil {
			var response *oauth2.RetrieveError
			if errors.As(err, &response) && (response.ErrorCode == "invalid_grant" || response.ErrorCode == "invalid_client") {
				return fmt.Errorf("%w: %s", ErrSignIn, s.name)
			}
			if errors.As(err, &response) {
				return fmt.Errorf("MCP token refresh rejected (%s)", response.ErrorCode)
			}
			return err
		}
		record.Token = *token
		return writeConfigJSON(s.path(), record)
	})
	return token, err
}

type cachedOAuth struct {
	store credentialStore
}

type storedTokenSource struct {
	ctx   context.Context
	store credentialStore
}

func (s storedTokenSource) Token() (*oauth2.Token, error) {
	return s.store.getToken(s.ctx, "")
}

func (h cachedOAuth) TokenSource(ctx context.Context) (oauth2.TokenSource, error) {
	record, err := h.store.read()
	if err != nil || record == nil {
		return nil, err
	}
	return storedTokenSource{ctx: ctx, store: h.store}, nil
}

func (h cachedOAuth) Authorize(ctx context.Context, req *http.Request, resp *http.Response) error {
	defer resp.Body.Close()
	rejected, _ := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	if resp.StatusCode == http.StatusUnauthorized && rejected != "" {
		token, err := h.store.getToken(ctx, rejected)
		if err != nil {
			return err
		}
		if token != nil {
			return nil
		}
	}
	if resp.StatusCode == http.StatusUnauthorized || strings.Contains(resp.Header.Get("WWW-Authenticate"), "insufficient_scope") {
		return fmt.Errorf("%w: %s", ErrSignIn, h.store.name)
	}
	return fmt.Errorf("MCP server %q returned HTTP %d", h.store.name, resp.StatusCode)
}

func (e ConfigEditor) loginEntry(name string, project bool) (serverEntry, error) {
	if project && !e.Trusted {
		return serverEntry{}, resources.ErrUntrusted
	}
	paths := []string{e.path(false)}
	if e.Trusted {
		paths = append(paths, e.path(true))
	}
	entries, _, err := readServerEntries(paths)
	if err != nil {
		return serverEntry{}, err
	}
	entry, ok := entries[name]
	if !ok || (project && entry.path != e.path(true)) {
		return serverEntry{}, fmt.Errorf("no configured MCP server %q in the selected scope", name)
	}
	if entry.err != nil {
		return serverEntry{}, entry.err
	}
	if entry.cfg.Command != "" {
		return serverEntry{}, fmt.Errorf("MCP server %q uses stdio. Configure authentication in the server command or its environment. MCP OAuth applies to HTTP servers", name)
	}
	if !canOAuth(entry.cfg) {
		return serverEntry{}, errors.New("OAuth requires HTTPS or loopback HTTP and no static Authorization header")
	}
	return entry, nil
}

func canOAuth(cfg config) bool {
	endpoint, err := url.Parse(cfg.URL)
	return err == nil && safeOAuthURL(endpoint) && !staticAuthorization(cfg.Headers)
}

// Login runs the SDK's OAuth authorization code flow with PKCE and stores a
// reusable credential bound to the selected server name and URL.
func (e ConfigEditor) Login(ctx context.Context, name string, project bool, openURL func(string) error) error {
	entry, err := e.loginEntry(name, project)
	if err != nil {
		return err
	}
	return loginServer(ctx, e.CWD, e.Home, entry, openURL)
}

// Login authorizes the named server from the manager's approved sources.
func (m *Manager) Login(ctx context.Context, name string, openURL func(string) error) error {
	m.mu.Lock()
	configured, closed := m.configured, m.closed
	m.mu.Unlock()
	if closed {
		return ErrClosed
	}
	if configured == nil {
		return errors.New("MCP server configuration is unavailable")
	}
	entry, err := configured.readEntry(name)
	if err != nil {
		return err
	}
	if entry.err != nil {
		return entry.err
	}
	if configured.localOnly || !canOAuth(entry.cfg) {
		return fmt.Errorf("OAuth is unavailable for MCP server %q in this session", name)
	}
	return loginServer(ctx, m.cwd, configured.home, entry, openURL)
}

func loginServer(ctx context.Context, cwd, home string, entry serverEntry, openURL func(string) error) error {
	if openURL == nil {
		return errors.New("OAuth login requires a browser URL handler")
	}
	store := credentialStore{home: home, name: entry.name, endpoint: entry.cfg.URL}
	options := OAuthConfig{}
	if entry.oauth != nil {
		options = *entry.oauth
	}
	redirect, err := options.callback()
	if err != nil {
		return err
	}
	port := redirect.Port()
	if port == "" {
		port = strconv.Itoa(options.CallbackPort)
	}
	listenHost := redirect.Hostname()
	if strings.EqualFold(listenHost, "localhost") {
		listenHost = "127.0.0.1"
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", net.JoinHostPort(listenHost, port))
	if err != nil {
		return err
	}
	defer listener.Close()
	if redirect.Port() == "" {
		redirect.Host = net.JoinHostPort(redirect.Hostname(), strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
	}

	var exchanged atomic.Bool
	handler := &auth.AuthorizationCodeHandlerConfig{
		RedirectURL: redirect.String(), Client: oauthHTTPClient, RequestRefreshToken: true,
		ScopeFilter: func(discovered []string) []string {
			for _, scope := range strings.Fields(options.Scope) {
				if !slices.Contains(discovered, scope) {
					discovered = append(discovered, scope)
				}
			}
			return discovered
		},
		AuthorizationCodeFetcher: func(ctx context.Context, args *auth.AuthorizationArgs) (*auth.AuthorizationResult, error) {
			return awaitOAuth(ctx, redirect, listener, args.URL, openURL)
		},
		NewTokenSource: func(refreshCtx context.Context, cfg *oauth2.Config, token *oauth2.Token) (oauth2.TokenSource, error) {
			if err := store.save(ctx, cfg, token); err != nil {
				return nil, err
			}
			exchanged.Store(true)
			return storedTokenSource{ctx: refreshCtx, store: store}, nil
		},
	}
	switch {
	case options.ClientID != "":
		handler.PreregisteredClient = &oauthex.ClientCredentials{ClientID: options.ClientID}
		if options.ClientSecret != "" {
			secret, err := expandEnv(options.ClientSecret)
			if err != nil {
				return err
			}
			handler.PreregisteredClient.ClientSecretAuth = &oauthex.ClientSecretAuth{ClientSecret: secret}
		}
	default:
		if options.ClientMetadataURL != "" && options.ClientRegistration != "dcr" {
			handler.ClientIDMetadataDocumentConfig = &auth.ClientIDMetadataDocumentConfig{URL: options.ClientMetadataURL}
		}
		if options.ClientRegistration != "cimd" {
			name := options.ClientName
			if name == "" {
				name = "GoPi"
			}
			handler.DynamicClientRegistrationConfig = &auth.DynamicClientRegistrationConfig{
				Metadata: &oauthex.ClientRegistrationMetadata{
					ClientName: name, RedirectURIs: []string{redirect.String()},
					TokenEndpointAuthMethod: "none", GrantTypes: []string{"authorization_code", "refresh_token"},
					ResponseTypes: []string{"code"},
				},
			}
		}
	}
	oauth, err := auth.NewAuthorizationCodeHandler(handler)
	if err != nil {
		return err
	}
	// Login uses its explicit command deadline so browser approval can take
	// longer than the configured per-request MCP timeout.
	entry.cfg.Timeout = nil
	if deadline, ok := ctx.Deadline(); ok {
		seconds := max(time.Until(deadline).Seconds(), 0.001)
		entry.cfg.Timeout = &seconds
	}
	connected, err := connectConfigured(ctx, cwd, home, entry, oauth)
	if err != nil {
		var response *oauth2.RetrieveError
		if errors.As(err, &response) {
			return fmt.Errorf("MCP token exchange rejected (%s)", response.ErrorCode)
		}
		return err
	}
	defer connected.session.Close()
	if !exchanged.Load() {
		return errors.New("MCP endpoint connected without an OAuth challenge")
	}
	return nil
}

func (e ConfigEditor) Logout(ctx context.Context, name string, project bool) error {
	entry, err := e.loginEntry(name, project)
	if err != nil {
		return err
	}
	store := credentialStore{home: e.Home, name: name, endpoint: entry.cfg.URL}
	return withConfigLock(ctx, store.path(), func() error {
		err := os.Remove(store.path())
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	})
}

func awaitOAuth(ctx context.Context, redirect *url.URL, listener net.Listener, value string, openURL func(string) error) (*auth.AuthorizationResult, error) {
	u, err := url.Parse(value)
	if err != nil || !safeOAuthURL(u) {
		return nil, errors.New("invalid OAuth browser URL")
	}
	state := u.Query().Get("state")
	if state == "" {
		return nil, errors.New("missing OAuth state")
	}
	result := make(chan *auth.AuthorizationResult, 1)
	denied := make(chan error, 1)
	var received sync.Once
	server := &http.Server{
		ReadHeaderTimeout: 5 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != redirect.Path {
				http.NotFound(w, r)
				return
			}
			query := r.URL.Query()
			if query.Get("state") != state {
				http.Error(w, "Unexpected OAuth state.", http.StatusBadRequest)
				return
			}
			if code := query.Get("code"); code != "" {
				fmt.Fprintln(w, "GoPi received the authorization. Return to your terminal.")
				_ = http.NewResponseController(w).Flush()
				received.Do(func() { result <- &auth.AuthorizationResult{Code: code, State: state, Iss: query.Get("iss")} })
				return
			}
			if query.Get("error") != "" {
				http.Error(w, "OAuth authorization was declined.", http.StatusBadRequest)
				_ = http.NewResponseController(w).Flush()
				received.Do(func() { denied <- errors.New("OAuth authorization was declined") })
				return
			}
			http.Error(w, "Missing OAuth authorization code.", http.StatusBadRequest)
		}),
	}
	serverErr := make(chan error, 1)
	go func() { serverErr <- server.Serve(listener) }()
	defer server.Close()
	if err := openURL(value); err != nil {
		return nil, err
	}
	select {
	case response := <-result:
		return response, nil
	case err := <-denied:
		return nil, err
	case err := <-serverErr:
		return nil, err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
