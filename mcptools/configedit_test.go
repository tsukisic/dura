package mcptools_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/gopi/mcptools"
)

func TestConfigEditorPreservesLayers(t *testing.T) {
	ctx := context.Background()
	home, cwd := t.TempDir(), t.TempDir()
	endpoint := serve(t, testServer("fixture", nil))
	editor := mcptools.ConfigEditor{CWD: cwd, Home: home}
	global := filepath.Join(home, "mcp.json")
	if err := os.WriteFile(global, []byte(`{"vendor":{"keep":true},"mcpServers":{"fixture":{"url":"`+endpoint+`","headers":{"Authorization":"Bearer local-fixture"},"toolExposure":{"get_*":"hidden","*":"codemode"},"unknown":true}}}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := editor.SetExposure(ctx, true, "fixture", mcptools.Direct, "search_it"); err != nil {
		t.Fatal(err)
	}
	if err := editor.SetEnabled(ctx, true, "fixture", false); err != nil {
		t.Fatal(err)
	}
	status, err := editor.List(ctx, false)
	if err != nil || len(status.Servers) != 1 || status.Servers[0].State != "connected" || status.Servers[0].Scope != "user" {
		t.Fatalf("untrusted status = %+v, %v", status, err)
	}
	editor.Trusted = true
	status, err = editor.List(ctx, true)
	if err != nil || len(status.Servers) != 1 || status.Servers[0].State != "disabled" {
		t.Fatalf("trusted project status = %+v, %v", status, err)
	}
	if err := editor.SetEnabled(ctx, true, "fixture", true); err != nil {
		t.Fatal(err)
	}
	status, err = editor.List(ctx, true)
	if err != nil || len(status.Servers) != 1 || status.Servers[0].Overrides["get_it"] != mcptools.Hidden ||
		status.Servers[0].Overrides["search_it"] != mcptools.Direct {
		t.Fatalf("project tool exposure = %+v, %v", status, err)
	}
	if err := editor.Remove(ctx, true, "fixture"); err != nil {
		t.Fatal(err)
	}
	if err := editor.SetEnabled(ctx, false, "fixture", false); err != nil {
		t.Fatal(err)
	}
	var file struct {
		Vendor  map[string]bool           `json:"vendor"`
		Servers map[string]map[string]any `json:"mcpServers"`
	}
	raw, err := os.ReadFile(global)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	if !file.Vendor["keep"] || file.Servers["fixture"]["unknown"] != true || file.Servers["fixture"]["enabled"] != false {
		t.Fatalf("unrelated configuration was changed: %+v", file)
	}
}

func TestMCPManagerOAuthPKCEAndReuse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	editor := mcptools.ConfigEditor{CWD: t.TempDir(), Home: t.TempDir()}
	mcpServer := testServer("authenticated", nil)
	mcpHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpServer }, nil)
	var origin string
	var rejectFirst atomic.Bool
	var refreshes atomic.Int32
	challenge := make(chan string, 1)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mcp":
			token := r.Header.Get("Authorization")
			if token == "Bearer refreshed-access" || (token == "Bearer first-access" && !rejectFirst.Load()) {
				mcpHandler.ServeHTTP(w, r)
				return
			}
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer resource_metadata="%s/.well-known/oauth-protected-resource/mcp"`, origin))
			w.WriteHeader(http.StatusUnauthorized)
		case "/.well-known/oauth-protected-resource/mcp":
			fmt.Fprintf(w, `{"resource":%q,"authorization_servers":[%q]}`, origin+"/mcp", origin)
		case "/.well-known/oauth-authorization-server":
			fmt.Fprintf(w, `{"issuer":%q,"authorization_endpoint":%q,"token_endpoint":%q,"code_challenge_methods_supported":["S256"],"token_endpoint_auth_methods_supported":["none"]}`, origin, origin+"/authorize", origin+"/token")
		case "/token":
			if err := r.ParseForm(); err != nil {
				t.Error(err)
				http.Error(w, "bad form", http.StatusBadRequest)
				return
			}
			switch r.Form.Get("grant_type") {
			case "authorization_code":
				digest := sha256.Sum256([]byte(r.Form.Get("code_verifier")))
				if r.Form.Get("code") != "approved" || r.Form.Get("resource") != origin+"/mcp" ||
					base64.RawURLEncoding.EncodeToString(digest[:]) != <-challenge {
					t.Error("token exchange failed PKCE or resource binding")
					http.Error(w, "invalid exchange", http.StatusBadRequest)
					return
				}
				fmt.Fprint(w, `{"access_token":"first-access","refresh_token":"fixture-refresh","token_type":"Bearer","expires_in":3600}`)
			case "refresh_token":
				if r.Form.Get("refresh_token") != "fixture-refresh" {
					t.Error("wrong stored refresh token")
				}
				refreshes.Add(1)
				fmt.Fprint(w, `{"access_token":"refreshed-access","refresh_token":"new-refresh","token_type":"Bearer","expires_in":3600}`)
			default:
				http.Error(w, "unsupported grant", http.StatusBadRequest)
			}
		default:
			http.NotFound(w, r)
		}
	})
	fixture := httptest.NewUnstartedServer(handler)
	origin = "http://" + fixture.Listener.Addr().String()
	fixture.Start()
	defer fixture.Close()
	if err := editor.Add(ctx, false, "fixture", mcptools.ServerConfig{
		URL: origin + "/mcp", Exposure: mcptools.Direct, OAuth: &mcptools.OAuthConfig{ClientID: "fixture-client"},
	}); err != nil {
		t.Fatal(err)
	}
	status, err := editor.List(ctx, false)
	if !errors.Is(err, mcptools.ErrSignIn) || len(status.Servers) != 1 || status.Servers[0].State != "needs-auth" {
		t.Fatalf("anonymous status = %+v, %v", status, err)
	}
	startup, err := mcptools.PrepareStartup(editor.CWD, editor.Home, []string{filepath.Join(editor.Home, "mcp.json")}, nil, mcptools.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	manager := startup.Manager
	defer manager.Close()
	startup.Run(ctx, nil)
	live := manager.Status().Servers
	if len(live) != 1 || live[0].State != "needs-auth" || !live[0].CanLogin {
		t.Fatalf("live anonymous status = %+v", live)
	}
	err = manager.Login(ctx, "fixture", func(browserURL string) error {
		authorize, err := url.Parse(browserURL)
		if err != nil {
			return err
		}
		params := authorize.Query()
		if params.Get("code_challenge_method") != "S256" || params.Get("code_challenge") == "" {
			return errors.New("browser request was missing PKCE")
		}
		challenge <- params.Get("code_challenge")
		callback, err := url.Parse(params.Get("redirect_uri"))
		if err != nil {
			return err
		}
		values := url.Values{"code": {"approved"}, "state": {"wrong"}}
		for _, state := range []string{"wrong", params.Get("state")} {
			values.Set("state", state)
			callback.RawQuery = values.Encode()
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, callback.String(), nil)
			if err != nil {
				return err
			}
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				return err
			}
			response.Body.Close()
			want := http.StatusOK
			if state == "wrong" {
				want = http.StatusBadRequest
			}
			if response.StatusCode != want {
				return fmt.Errorf("callback returned %d, want %d", response.StatusCode, want)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	rejectFirst.Store(true)
	if err := manager.Reconnect(ctx, "fixture", nil); err != nil {
		t.Fatal(err)
	}
	if len(manager.DirectTools()) != 2 || refreshes.Load() != 1 {
		t.Fatalf("connected tools = %d, refreshes = %d", len(manager.DirectTools()), refreshes.Load())
	}
	status, err = editor.List(ctx, false)
	if err != nil || status.Servers[0].State != "connected" || refreshes.Load() != 1 {
		t.Fatalf("stored credential was not reused: %+v, %v", status, err)
	}
	if err := editor.Logout(ctx, "fixture", false); err != nil {
		t.Fatal(err)
	}
	if _, err := editor.List(ctx, false); !errors.Is(err, mcptools.ErrSignIn) {
		t.Fatalf("logout should require sign-in: %v", err)
	}
}

func TestStartupReportsBrokenServerAndKeepsLocalTools(t *testing.T) {
	dir := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	config := configFile(t, dir, "mcp.json", map[string]any{
		"broken": map[string]any{"command": filepath.Join(dir, "missing")},
		"remote": map[string]any{"url": "http://127.0.0.1:1/mcp"},
		"stdio":  map[string]any{"command": exe, "args": []string{"-test.run=^TestMCPStdioHelper$"}, "env": map[string]string{"GOPI_MCP_STDIO_HELPER": "healthy"}, "exposure": "direct"},
	})
	var diagnostics []error
	m, err := mcptools.OpenConfigured(t.Context(), dir, dir, []string{config}, nil, mcptools.OpenOptions{LocalOnly: true, OnServerError: func(err error) { diagnostics = append(diagnostics, err) }})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if len(diagnostics) != 1 || !strings.Contains(diagnostics[0].Error(), "broken") {
		t.Fatalf("diagnostics: %v", diagnostics)
	}
	tools := m.DirectTools()
	if len(tools) != 2 {
		t.Fatalf("healthy direct tools: %v", tools)
	}
	out, err := tools[0].Execute(t.Context(), nil, nil)
	if err != nil || len(out) != 1 || out[0].Text != "healthy" {
		t.Fatalf("output: %v, %v", out, err)
	}
}
