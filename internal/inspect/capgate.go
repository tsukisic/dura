package inspect

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// EnrichGateway reads CapGate's trace view and preserves its JSON contract.
// Per-trace lookup failures are included in the report for offline use.
func EnrichGateway(ctx context.Context, report *Report, baseURL, project, token string) error {
	base, err := url.Parse(baseURL)
	if err != nil || base.Hostname() == "" || (base.Scheme != "http" && base.Scheme != "https") ||
		base.User != nil || base.RawQuery != "" || base.ForceQuery || base.Fragment != "" {
		return fmt.Errorf("CapGate URL 必须是 HTTP(S) 基址")
	}
	client := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	for _, id := range report.TraceIDs {
		row := GatewayTrace{TraceID: id}
		err := fetchGatewayTrace(ctx, client, base, project, token, &row)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			row.Error = err.Error()
		}
		report.Gateway = append(report.Gateway, row)
	}
	return nil
}

func fetchGatewayTrace(ctx context.Context, client *http.Client, base *url.URL, project, token string, row *GatewayTrace) error {
	id := row.TraceID
	if id == "." || id == ".." {
		return fmt.Errorf("无效 trace ID")
	}
	path := strings.TrimRight(base.String(), "/") + "/admin/traces/" + url.PathEscape(id)
	if project != "" {
		path += "?" + url.Values{"project_id": {project}}.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, path, nil)
	if err != nil {
		return fmt.Errorf("构造 CapGate 请求: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("CapGate 请求失败: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("CapGate 返回 HTTP %d", resp.StatusCode)
	}
	const maxSize = 16 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxSize+1))
	if err != nil {
		return fmt.Errorf("读取 CapGate 响应: %w", err)
	}
	if len(data) > maxSize {
		return fmt.Errorf("CapGate trace 响应超过 16 MiB")
	}
	var identity struct {
		TraceID   string           `json:"trace_id"`
		ProjectID string           `json:"project_id"`
		Requests  []gatewayRequest `json:"requests"`
	}
	if err := json.Unmarshal(data, &identity); err != nil || identity.TraceID != id ||
		(project != "" && identity.ProjectID != project) {
		return fmt.Errorf("CapGate 返回的 trace 或项目标识不匹配")
	}
	row.Detail = data
	row.Requests = identity.Requests
	return nil
}
