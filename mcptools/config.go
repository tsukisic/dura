package mcptools

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// Exposure controls how an MCP tool is offered to the model.
type Exposure string

const (
	Direct   Exposure = "direct"
	Deferred Exposure = "deferred"
	Codemode Exposure = "codemode"
	Hidden   Exposure = "hidden"
)

type config struct {
	Command      string            `json:"command"`
	Args         []string          `json:"args"`
	Env          map[string]string `json:"env"`
	CWD          string            `json:"cwd"`
	Type         string            `json:"type"`
	URL          string            `json:"url"`
	Headers      map[string]string `json:"headers"`
	Enabled      *bool             `json:"enabled"`
	Exposure     Exposure          `json:"exposure"`
	ToolExposure exposureRules     `json:"toolExposure"`
	Description  string            `json:"description"`
	Timeout      *float64          `json:"timeout"`
}

type exposureRule struct {
	pattern  string
	exposure Exposure
}

type exposureRules []exposureRule

func (r *exposureRules) UnmarshalJSON(data []byte) error {
	if bytes.Equal(data, []byte("null")) {
		*r = nil
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return errors.New("toolExposure must be an object")
	}
	rules := exposureRules{}
	seen := make(map[string]bool)
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		pattern := tok.(string)
		if pattern == "" || seen[pattern] {
			return errors.New("toolExposure keys must be nonempty and unique")
		}
		seen[pattern] = true
		var exposure Exposure
		if err := dec.Decode(&exposure); err != nil {
			return err
		}
		exposure, err = parseExposure(exposure)
		if err != nil {
			return err
		}
		rules = append(rules, exposureRule{pattern, exposure})
	}
	*r = rules
	return nil
}

func parseExposure(exposure Exposure) (Exposure, error) {
	switch exposure {
	case "", "codemode-deferred", Codemode:
		return Codemode, nil
	case Direct, Deferred, Hidden:
		return exposure, nil
	default:
		return "", fmt.Errorf("unknown exposure %q", exposure)
	}
}

var serverName = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

type configuration struct {
	servers  map[string]config
	autoCode bool
}

func loadConfig(cwd string, paths []string) (configuration, error) {
	out := configuration{servers: make(map[string]config), autoCode: true}
	namespaces := make(map[string]string)
	for _, path := range paths {
		if path == "" {
			return configuration{}, errors.New("mcptools: empty config path")
		}
		if !filepath.IsAbs(path) {
			path = filepath.Join(cwd, path)
		}
		data, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return configuration{}, err
		}
		var file struct {
			Servers  map[string]json.RawMessage `json:"mcpServers"`
			AutoCode *bool                      `json:"autoEnableCodemode"`
		}
		if err := json.Unmarshal(bytes.TrimPrefix(data, []byte("\xef\xbb\xbf")), &file); err != nil {
			return configuration{}, fmt.Errorf("mcptools: %s: %w", path, err)
		}
		if file.AutoCode != nil {
			out.autoCode = *file.AutoCode
		}
		for name, raw := range file.Servers {
			if err := mergeServer(out.servers, namespaces, name, raw); err != nil {
				return configuration{}, fmt.Errorf("mcptools: %s: server %q: %w", path, name, err)
			}
		}
	}
	return out, nil
}

func mergeServer(servers map[string]config, namespaces map[string]string, name string, raw json.RawMessage) error {
	if !serverName.MatchString(name) {
		return errors.New("server name must use letters, digits, underscores or hyphens")
	}
	namespace := namespace(name)
	if other, ok := namespaces[namespace]; ok && name != other {
		return fmt.Errorf("shares a tool namespace with %q", other)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	if fields == nil {
		return errors.New("server definition must be an object")
	}
	var cfg config
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return err
	}
	_, command := fields["command"]
	_, endpoint := fields["url"]
	_, transport := fields["type"]
	if !command && !endpoint && !transport {
		if previous, ok := servers[name]; ok {
			if _, ok := fields["enabled"]; ok {
				previous.Enabled = cfg.Enabled
			}
			if _, ok := fields["exposure"]; ok {
				previous.Exposure = cfg.Exposure
			}
			if _, ok := fields["toolExposure"]; ok {
				previous.ToolExposure = cfg.ToolExposure
			}
			cfg = previous
		}
	}
	exposure, err := parseExposure(cfg.Exposure)
	if err != nil {
		return err
	}
	cfg.Exposure = exposure
	if err := cfg.validate(); err != nil {
		return err
	}
	namespaces[namespace] = name
	servers[name] = cfg
	return nil
}

func (c config) enabled() bool { return c.Enabled == nil || *c.Enabled }

func (c config) validate() error {
	if strings.TrimSpace(c.Command) == "" && c.URL == "" && !c.enabled() && c.Type == "" {
		return nil
	}
	switch c.Type {
	case "":
	case "stdio":
		if c.Command == "" {
			return errors.New("stdio transport requires a command")
		}
	case "http", "streamable-http":
		if c.URL == "" {
			return errors.New("HTTP transport requires a URL")
		}
	default:
		return fmt.Errorf("unsupported transport %q", c.Type)
	}
	if (strings.TrimSpace(c.Command) != "") == (c.URL != "") {
		return errors.New("configure one executable or one HTTP URL")
	}
	if c.URL != "" {
		u, err := url.Parse(c.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
			return errors.New("invalid MCP HTTP URL")
		}
	}
	if c.Timeout != nil && (*c.Timeout < 0.001 || *c.Timeout >= float64(math.MaxInt64)/float64(time.Second)) {
		return errors.New("timeout must be at least 0.001 seconds and representable as a duration")
	}
	return nil
}

func (c config) timeout() time.Duration {
	if c.Timeout == nil {
		return 60 * time.Second
	}
	return time.Duration(*c.Timeout * float64(time.Second))
}

var envReference = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

func expandEnv(value string) (string, error) {
	var missing string
	out := envReference.ReplaceAllStringFunc(value, func(ref string) string {
		name := ref[2 : len(ref)-1]
		value, ok := os.LookupEnv(name)
		if !ok && missing == "" {
			missing = name
		}
		return value
	})
	if missing != "" {
		return "", fmt.Errorf("environment variable %s is unset", missing)
	}
	return out, nil
}

func (c config) toolExposure(name string) Exposure {
	for _, rule := range c.ToolExposure {
		if rule.pattern == name {
			return rule.exposure
		}
	}
	for _, rule := range c.ToolExposure {
		if strings.Contains(rule.pattern, "*") && matchGlob(rule.pattern, name) {
			return rule.exposure
		}
	}
	return c.Exposure
}

func matchGlob(pattern, name string) bool {
	prefix, rest, _ := strings.Cut(pattern, "*")
	if !strings.HasPrefix(name, prefix) {
		return false
	}
	name = name[len(prefix):]
	for {
		part, remaining, more := strings.Cut(rest, "*")
		if !more {
			return strings.HasSuffix(name, part)
		}
		index := strings.Index(name, part)
		if index < 0 {
			return false
		}
		name = name[index+len(part):]
		rest = remaining
	}
}
