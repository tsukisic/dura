package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/sdk"
)

const llamaProvider = "llama.cpp"

type llamaRouter struct {
	baseURL, apiKey string
}

type llamaModel struct {
	ID     string
	Status struct {
		Value    string
		Failed   bool
		Progress map[string]llamaFileProgress
	}
}

func (m llamaModel) loaded() bool {
	return m.Status.Value == "loaded" || m.Status.Value == "sleeping"
}

func (r *modelRoutes) llamaRouter() (llamaRouter, error) {
	raw := strings.TrimSpace(os.Getenv("LLAMA_BASE_URL"))
	key := os.Getenv("LLAMA_API_KEY")
	if raw == "" && r.direct != nil && r.directProvider == llamaProvider {
		raw = r.direct.BaseURL
		if key == "" {
			key = r.direct.APIKey
		}
	}
	if raw == "" {
		for _, model := range r.registry.List() {
			if model.Provider == llamaProvider && model.BaseURL != "" {
				raw = model.BaseURL
				if key == "" {
					key = model.Config().APIKey
				}
				break
			}
		}
	}
	if raw == "" {
		return llamaRouter{}, errors.New("set LLAMA_BASE_URL or configure a llama.cpp provider in models.json")
	}
	base, err := url.Parse(raw)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Hostname() == "" || base.User != nil {
		return llamaRouter{}, errors.New("llama.cpp server URL must be an HTTP or HTTPS URL without inline credentials")
	}
	base.RawQuery, base.Fragment = "", ""
	base.Path = strings.TrimSuffix(strings.TrimRight(base.Path, "/"), "/v1")
	base.RawPath = ""
	router := llamaRouter{baseURL: base.String(), apiKey: key}
	if key == "" {
		scope, err := newAPIKeyScope(llamaProvider, router.baseURL+"/v1")
		if err != nil {
			return llamaRouter{}, err
		}
		router.apiKey, err = scope.storedKey(r.home)
		if err != nil {
			return llamaRouter{}, err
		}
	}
	return router, nil
}

var llamaHTTPClient = http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func (r llamaRouter) request(ctx context.Context, action, id string, result any) error {
	method := http.MethodGet
	var body io.Reader
	if id != "" {
		method = http.MethodPost
		payload, _ := json.Marshal(map[string]string{"model": id})
		body = strings.NewReader(string(payload))
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	response, err := r.open(ctx, method, action, body)
	if err != nil {
		return fmt.Errorf("llama.cpp router: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("llama.cpp router returned HTTP %d", response.StatusCode)
	}
	if result != nil {
		return json.NewDecoder(io.LimitReader(response.Body, 4<<20)).Decode(result)
	}
	return nil
}

func (r llamaRouter) open(ctx context.Context, method, action string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, r.baseURL+"/models"+action, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if r.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+r.apiKey)
	}
	return llamaHTTPClient.Do(req)
}

func (r llamaRouter) list(ctx context.Context, reload bool) ([]llamaModel, error) {
	var result struct{ Data []llamaModel }
	var query string
	if reload {
		query = "?reload=1"
	}
	if err := r.request(ctx, query, "", &result); err != nil {
		return nil, err
	}
	if result.Data == nil || slices.ContainsFunc(result.Data, func(model llamaModel) bool {
		return model.ID == "" || model.Status.Value == ""
	}) {
		return nil, errors.New("server did not return a llama.cpp router model catalog")
	}
	return result.Data, nil
}

func (c *commandSet) llamaCommand(ctx context.Context, arg string) (string, error) {
	if !c.interactive {
		return "", errors.New("/llama is available in interactive mode")
	}
	router, err := c.routes.llamaRouter()
	if err != nil {
		return "", err
	}
	models, err := router.list(ctx, false)
	if err != nil {
		return "", err
	}
	c.routes.saveLlamaCatalog(router, models)
	arg = strings.TrimSpace(arg)
	switch arg {
	case "list":
		var lines []string
		for _, model := range models {
			lines = append(lines, model.ID+"  "+model.Status.Value)
		}
		if len(lines) == 0 {
			return "No models on the llama.cpp router", nil
		}
		return strings.Join(lines, "\n"), nil
	case "":
		const download = "Download a model"
		options := make([]string, 0, len(models)+1)
		for _, model := range models {
			options = append(options, model.ID+"  ["+model.Status.Value+"]")
		}
		options = append(options, download)
		call, err := c.ui.Submit(ctx, sdk.UIRequest{Method: sdk.UISelect, Title: "llama.cpp router", Options: options})
		if err != nil {
			return "", err
		}
		answer := call.Wait()
		if answer.Value == nil {
			return "", ctx.Err()
		}
		if *answer.Value == download {
			return c.selectLlamaDownload(ctx, router)
		}
		selected := models[slices.Index(options, *answer.Value)]
		action := "load"
		if selected.loaded() {
			action = "unload"
		} else if selected.Status.Value != "unloaded" {
			return selected.ID + " is " + selected.Status.Value, nil
		}
		call, err = c.ui.Submit(ctx, sdk.UIRequest{Method: sdk.UIConfirm, Title: action + " " + selected.ID + "?"})
		if err != nil {
			return "", err
		}
		answer = call.Wait()
		if answer.Confirmed == nil || !*answer.Confirmed {
			return "", ctx.Err()
		}
		return c.changeLlamaModel(ctx, router, action, selected.ID)
	default:
		action, id, ok := strings.Cut(arg, " ")
		id = strings.TrimSpace(id)
		if !ok || id == "" || !slices.Contains([]string{"load", "unload", "download"}, action) {
			return "", errors.New("usage: /llama [list | load ID | unload ID | download OWNER/REPO[:QUANT]]")
		}
		if action == "download" {
			if _, _, valid := parseGGUFRepo(id); !valid {
				return "", errors.New("expected OWNER/REPO[:QUANT]")
			}
			return c.downloadLlamaModel(ctx, router, id)
		}
		return c.changeLlamaModel(ctx, router, action, id)
	}
}

func (c *commandSet) changeLlamaModel(ctx context.Context, router llamaRouter, action, id string) (string, error) {
	if err := router.request(ctx, "/"+action, id, nil); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		models, err := router.list(ctx, false)
		if err != nil {
			return "", err
		}
		c.routes.saveLlamaCatalog(router, models)
		index := slices.IndexFunc(models, func(model llamaModel) bool { return model.ID == id })
		if action == "unload" && (index == -1 || models[index].Status.Value == "unloaded") {
			return "Unloaded " + id, nil
		}
		if index >= 0 && action == "load" {
			model := models[index]
			if model.loaded() {
				return "Loaded " + id + ". Select it with /model " + llamaProvider + "/" + id, nil
			}
			if model.Status.Failed {
				return "", fmt.Errorf("llama.cpp could not load %q", id)
			}
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-ticker.C:
		}
	}
}

type llamaCatalog struct {
	router llamaRouter
	models []provider.Model
}

func (r *modelRoutes) saveLlamaCatalog(router llamaRouter, entries []llamaModel) {
	catalog := &llamaCatalog{router: router}
	for _, entry := range entries {
		if entry.loaded() {
			catalog.models = append(catalog.models, llamaRoute(router, entry.ID))
		}
	}
	r.llama.Store(catalog)
}

func llamaRoute(router llamaRouter, id string) provider.Model {
	return provider.Model{Provider: llamaProvider, ID: id, Name: id, API: provider.OpenAIChatCompletions, BaseURL: router.baseURL + "/v1"}
}

func (r *modelRoutes) list() []provider.Model {
	models := r.registry.List()
	if catalog := r.llama.Load(); catalog != nil {
		models = slices.DeleteFunc(models, func(model provider.Model) bool { return model.Provider == llamaProvider })
		models = append(models, catalog.models...)
	}
	return models
}

func (r *modelRoutes) lookup(selector string) (provider.Model, error) {
	id, llama := strings.CutPrefix(selector, llamaProvider+"/")
	if !llama || id == "" {
		return r.registry.Resolve(selector)
	}
	if catalog := r.llama.Load(); catalog != nil {
		for _, model := range catalog.models {
			if model.ID == id {
				return model, nil
			}
		}
		return provider.Model{}, fmt.Errorf("llama.cpp model %q is not loaded", id)
	}
	if model, err := r.registry.Resolve(selector); err == nil {
		return model, nil
	}
	router, err := r.llamaRouter()
	if err != nil {
		return provider.Model{}, err
	}
	return llamaRoute(router, id), nil
}
