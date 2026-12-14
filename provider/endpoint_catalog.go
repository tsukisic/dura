package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"
	"unicode"
)

// EndpointProfile describes a personal discoverable model endpoint.
type EndpointProfile struct {
	SameOriginMCP bool   `json:"sameOriginMCP,omitempty"`
	BaseURL       string `json:"baseUrl"`
	API           API    `json:"api,omitempty"`
	APIKeyEnv     string `json:"apiKeyEnv,omitempty"`
}

type endpointProfiles struct {
	Default   string                     `json:"defaultEndpoint,omitempty"`
	Endpoints map[string]EndpointProfile `json:"endpoints,omitempty"`
}

var (
	endpointName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]*$`)
	envName      = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	endpointHTTP = http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
)

func (p EndpointProfile) normalized(name string) (EndpointProfile, error) {
	if !endpointName.MatchString(name) || name == "openai" || name == "deepseek" {
		return EndpointProfile{}, fmt.Errorf("provider: invalid or reserved endpoint name %q", name)
	}
	root, err := url.Parse(p.BaseURL)
	if err != nil || root.Hostname() == "" || root.User != nil ||
		root.RawQuery != "" || root.ForceQuery || root.Fragment != "" || root.RawPath != "" ||
		(root.Scheme != "http" && root.Scheme != "https") {
		return EndpointProfile{}, errors.New("provider: endpoint requires an HTTP or HTTPS API root without credentials, query or fragment")
	}
	root.Host = strings.ToLower(root.Host)
	root.Path = strings.TrimSuffix(strings.TrimRight(root.Path, "/"), "/models")
	if root.Path == "" {
		root.Path = "/v1"
	}
	if p.API == "" {
		p.API = OpenAIResponses
	}
	switch p.API {
	case OpenAIResponses, OpenAIChatCompletions:
	default:
		return EndpointProfile{}, fmt.Errorf("provider: unsupported endpoint API %q", p.API)
	}
	if p.APIKeyEnv != "" && !envName.MatchString(p.APIKeyEnv) {
		return EndpointProfile{}, errors.New("provider: apiKeyEnv must name an environment variable")
	}
	p.BaseURL = root.String()
	return p, nil
}

func readPersonalModels(home string) (map[string]json.RawMessage, endpointProfiles, error) {
	var profiles endpointProfiles
	path := ModelConfigPath(home)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, profiles, nil
	}
	if err != nil {
		return nil, profiles, err
	}
	data = bytes.TrimPrefix(data, []byte("\ufeff"))
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, profiles, fmt.Errorf("%s: %w", path, err)
	}
	if err := json.Unmarshal(data, &profiles); err != nil {
		return nil, profiles, fmt.Errorf("%s: %w", path, err)
	}
	if err := profiles.normalize(); err != nil {
		return nil, profiles, fmt.Errorf("%s: %w", path, err)
	}
	if _, found := profiles.Endpoints[profiles.Default]; profiles.Default != "" && !found {
		return nil, profiles, fmt.Errorf("%s: unknown default endpoint %q", path, profiles.Default)
	}
	return fields, profiles, nil
}

func (profiles endpointProfiles) normalize() error {
	for name, profile := range profiles.Endpoints {
		profile, err := profile.normalized(name)
		if err != nil {
			return fmt.Errorf("endpoint %q: %w", name, err)
		}
		profiles.Endpoints[name] = profile
	}
	return nil
}

// EndpointKey supplies an endpoint-scoped key when a profile has no available
// environment credential. The API root has already been normalized.
type EndpointKey func(name, baseURL string) (string, error)

// ConnectEndpoint discovers an endpoint and saves it as the personal default.
// Existing endpoint names keep their base URL so saved selectors keep routing
// to the same endpoint.
func ConnectEndpoint(ctx context.Context, home, name string, profile EndpointProfile, key EndpointKey) (int, error) {
	requested := profile
	profile, err := profile.normalized(name)
	if err != nil {
		return 0, err
	}
	_, profiles, err := readPersonalModels(home)
	if err != nil {
		return 0, err
	}
	if err := checkEndpointName(name, profile, profiles); err != nil {
		return 0, err
	}
	if existing, found := profiles.Endpoints[name]; found {
		if requested.API == "" {
			profile.API = existing.API
		}
		if requested.APIKeyEnv == "" {
			profile.APIKeyEnv = existing.APIKeyEnv
		}
	}
	models, err := fetchEndpointModels(ctx, name, profile, key)
	if err != nil {
		return 0, err
	}
	lock, err := lockEndpointConfig(home)
	if err != nil {
		return 0, err
	}
	defer func() { _ = lock.Close() }()
	fields, profiles, err := readPersonalModels(home)
	if err != nil {
		return 0, err
	}
	if err := checkEndpointName(name, profile, profiles); err != nil {
		return 0, err
	}
	if fields == nil {
		fields = make(map[string]json.RawMessage)
	}
	if profiles.Endpoints == nil {
		profiles.Endpoints = make(map[string]EndpointProfile)
	}
	profiles.Endpoints[name] = profile
	fields["endpoints"], err = json.Marshal(profiles.Endpoints)
	if err != nil {
		return 0, err
	}
	fields["defaultEndpoint"], err = json.Marshal(name)
	if err != nil {
		return 0, err
	}
	if err := writeEndpointJSON(ctx, ModelConfigPath(home), fields); err != nil {
		return 0, err
	}
	return len(models), nil
}

func lockEndpointConfig(home string) (*os.File, error) {
	if err := os.MkdirAll(home, 0700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(ModelConfigPath(home)+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	for {
		err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err != nil {
		_ = lock.Close()
		return nil, err
	}
	return lock, nil
}

func checkEndpointName(name string, profile EndpointProfile, profiles endpointProfiles) error {
	if existing, found := profiles.Endpoints[name]; found && existing.BaseURL != profile.BaseURL {
		return fmt.Errorf("endpoint %q is already connected to %s; choose a different --provider", name, existing.BaseURL)
	}
	return nil
}

const maxModelCatalogSize = 32 << 20

func catalogModelID(id string) bool {
	return id != "" && !strings.ContainsFunc(id, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	})
}

type endpointModel struct {
	ID                       string   `json:"id"`
	Kind                     string   `json:"kind,omitempty"`
	DisplayName              string   `json:"display_name,omitempty"`
	ContextWindow            int      `json:"context_window,omitempty"`
	MaxOutputTokens          int      `json:"max_output_tokens,omitempty"`
	NativeEndpoints          []string `json:"native_endpoints,omitempty"`
	ReasoningLevels          []string `json:"reasoning_levels,omitempty"`
	ThinkingLevels           []string `json:"thinking_levels,omitempty"`
	SupportedReasoningLevels []struct {
		Effort string `json:"effort"`
	} `json:"supported_reasoning_levels,omitempty"`
}

func isChatEndpointModel(m endpointModel) bool {
	if kind := strings.ToLower(strings.TrimSpace(m.Kind)); kind != "" && kind != "chat" {
		return false
	}
	if len(m.NativeEndpoints) > 0 {
		for _, ep := range m.NativeEndpoints {
			ep = strings.TrimSpace(ep)
			if strings.HasSuffix(ep, "/responses") || strings.HasSuffix(ep, "/chat/completions") {
				return true
			}
		}
		return false
	}
	return true
}

func fetchEndpointModels(ctx context.Context, name string, profile EndpointProfile, lookup EndpointKey) ([]endpointModel, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	key := os.Getenv(profile.APIKeyEnv)
	if key == "" && lookup != nil {
		var err error
		key, err = lookup(name, profile.BaseURL)
		if err != nil {
			return nil, err
		}
	}
	root, err := url.Parse(profile.BaseURL)
	if err != nil {
		return nil, errors.New("invalid model catalog URL")
	}
	path := strings.TrimRight(root.Path, "/")
	path = strings.TrimSuffix(strings.TrimSuffix(path, "/chat/completions"), "/responses")
	root.Path, root.RawPath = path+"/models", ""
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, root.String(), nil)
	if err != nil {
		return nil, err
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := endpointHTTP.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// A transport error may quote a header value.
		err = errors.Unwrap(err)
		if err != nil && (key == "" || !strings.Contains(err.Error(), key)) {
			return nil, fmt.Errorf("fetch model catalog: %w", err)
		}
		return nil, errors.New("fetch model catalog: HTTP request failed")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("model catalog returned HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxModelCatalogSize+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxModelCatalogSize {
		return nil, errors.New("model catalog exceeds the size limit")
	}
	var catalog struct {
		Data []endpointModel `json:"data"`
	}
	if err := json.Unmarshal(data, &catalog); err != nil {
		return nil, errors.New("invalid model catalog response")
	}
	models := make([]endpointModel, 0, len(catalog.Data))
	seen := make(map[string]bool, len(catalog.Data))
	hadValidID := false
	for _, model := range catalog.Data {
		if !catalogModelID(model.ID) || seen[model.ID] {
			continue
		}
		hadValidID = true
		seen[model.ID] = true
		if !isChatEndpointModel(model) {
			continue
		}
		models = append(models, model)
	}
	if len(models) == 0 {
		if hadValidID {
			return nil, errors.New("model catalog contains no chat models")
		}
		return nil, errors.New("model catalog contains no model IDs")
	}
	return models, nil
}

func (entry endpointModel) route(profile Model) Model {
	model := profile
	model.ID = entry.ID
	model.Name = strings.TrimSpace(entry.DisplayName)
	if model.Name == "" {
		model.Name = model.ID
	}
	model.ContextWindow = max(0, entry.ContextWindow)
	model.MaxTokens = max(0, entry.MaxOutputTokens)
	for _, path := range entry.NativeEndpoints {
		switch {
		case strings.HasSuffix(path, "/responses"):
			model.API = OpenAIResponses
		case strings.HasSuffix(path, "/chat/completions"):
			model.API = OpenAIChatCompletions
		default:
			continue
		}
		break
	}
	levels := entry.ReasoningLevels
	if len(levels) == 0 {
		levels = entry.ThinkingLevels
	}
	if len(levels) == 0 {
		for _, value := range entry.SupportedReasoningLevels {
			levels = append(levels, value.Effort)
		}
	}
	for _, value := range levels {
		level, err := ParseThinkingLevel(value)
		if err != nil || level == ThinkingDefault {
			continue
		}
		if model.thinkingMap == nil {
			model.thinkingMap = make(map[ThinkingLevel]*string)
		}
		effort := string(level)
		if level == ThinkingOff {
			effort = "none"
		}
		model.thinkingMap[level] = &effort
	}
	for _, level := range thinkingOrder {
		if _, ok := model.thinkingMap[level]; ok {
			model.ThinkingLevels = append(model.ThinkingLevels, level)
		}
	}
	return model
}

// HasEndpointProfiles reports whether any personal endpoints are configured.
func (r *Registry) HasEndpointProfiles() bool { return len(r.profiles) != 0 || r.flagEndpoint != "" }

// DefaultEndpoint is the name of the active personal endpoint.
func (r *Registry) DefaultEndpoint() string { return r.defaultEndpoint }

// PreferredEndpointModel returns the first discovered model for a personal
// endpoint, or its first explicitly declared model when discovery is absent.
// An empty name uses the active endpoint.
func (r *Registry) PreferredEndpointModel(name string) string {
	if name == "" {
		name = r.defaultEndpoint
	}
	for _, id := range r.endpointOrder[name] {
		if i := r.index(name, id); i >= 0 {
			return r.models[i].Selector()
		}
	}
	for _, model := range r.models {
		if model.Provider == name {
			return model.Selector()
		}
	}
	return ""
}

func writeEndpointJSON(ctx context.Context, path string, value any) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, ".endpoint-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(file.Name()) }()
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	err = encoder.Encode(value)
	if err == nil {
		err = file.Sync()
	}
	if err := errors.Join(err, file.Close(), ctx.Err()); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}
