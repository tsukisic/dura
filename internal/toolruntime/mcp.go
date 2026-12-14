package toolruntime

import (
	"context"
	"errors"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/provider"
)

func ConnectMCP(ctx context.Context, resolved policy.ResolvedConfig, configs map[string]mcpclient.Config, model provider.Model) (*mcpclient.Manager, error) {
	mgr, err := mcpclient.NewManager(ctx, configs, mcpclient.WithReservedToolNames(ReservedBuiltinToolNames()...))
	if err != nil {
		return nil, err
	}
	for _, d := range resolved.MCPDiagnostics {
		mgr.AddDiagnostic(d)
	}
	if explicit := strings.TrimSpace(resolved.Policy.MCPURL); explicit != "" {
		connectExplicitMCP(ctx, mgr, explicit, os.Getenv(strings.TrimSpace(resolved.Policy.MCPTokenEnv)))
		return mgr, nil
	}
	if !model.SameOriginMCP || !mcpclient.IsLoopbackEndpoint(model.BaseURL) {
		return mgr, nil
	}
	endpoint, err := mcpclient.SameOriginEndpoint(model.BaseURL)
	if err != nil {
		mgr.AddDiagnostic(mcpclient.Diagnostic{Server: "same-origin", Stage: "config", Err: err})
	}
	if endpoint == "" {
		return mgr, nil
	}
	for _, cfg := range configs {
		if strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/") == endpoint {
			return mgr, nil
		}
	}
	client, tools, err := mcpclient.ProbeSameOrigin(ctx, model.BaseURL, mcpclient.Config{
		Trusted: true, BearerToken: model.Config().APIKey,
		HTTPClient: &http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	})
	if err == nil && client != nil {
		if err = mgr.AttachClient("same-origin", client, tools); err != nil {
			err = errors.Join(err, client.Close(context.WithoutCancel(ctx)))
		}
	}
	if err != nil {
		mgr.AddDiagnostic(mcpclient.Diagnostic{Server: "same-origin", Stage: "probe", Err: err})
	}
	return mgr, nil
}

func connectExplicitMCP(ctx context.Context, mgr *mcpclient.Manager, endpoint, token string) {
	client, err := mcpclient.New(mcpclient.Config{Endpoint: endpoint, Trusted: true, BearerToken: token})
	if err != nil {
		mgr.AddDiagnostic(mcpclient.Diagnostic{Server: endpoint, Stage: "config", Err: err})
		return
	}
	if err := client.Initialize(ctx); err != nil {
		mgr.AddDiagnostic(mcpclient.Diagnostic{Server: endpoint, Stage: "initialize", Err: errors.Join(err, client.Close(context.WithoutCancel(ctx)))})
		return
	}
	tools, err := client.Tools(ctx)
	if err == nil {
		err = mgr.AttachClient("mcp-url", client, tools)
	}
	if err != nil {
		mgr.AddDiagnostic(mcpclient.Diagnostic{Server: endpoint, Stage: "list_tools", Err: errors.Join(err, client.Close(context.WithoutCancel(ctx)))})
	}
}
