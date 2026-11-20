package provider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode"
)

const (
	publicModelCatalog  = "https://models.dev/experimental/v2.0/api.json"
	maxModelCatalogSize = 32 << 20
)

// The cache holds display metadata and IDs. Routes and credentials come from
// our built-in definitions and the user's models.json files.
type modelCache map[string][]cachedModel

type cachedModel struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	ContextWindow int    `json:"contextWindow,omitempty"`
}

func modelCachePath(home string) string { return filepath.Join(home, "models-cache.json") }

// LoadCachedRegistry merges cached public and personal endpoint catalogs with
// built-in routes, then applies the supplied models.json overlays in order.
func LoadCachedRegistry(home string, paths ...string) (*Registry, error) {
	var catalog modelCache
	path := modelCachePath(home)
	data, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return nil, err
	default:
		if err := json.Unmarshal(data, &catalog); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
	}
	return loadRegistry(catalog, home, paths...)
}

func (r *Registry) addCachedModels(catalog modelCache) {
	for name, models := range catalog {
		defaults, supported := r.routes[name]
		if !supported {
			continue
		}
		for _, entry := range models {
			if !catalogModelID(entry.ID) {
				continue
			}
			if i := r.index(name, entry.ID); i >= 0 {
				if r.models[i].ContextWindow == 0 {
					r.models[i].ContextWindow = max(0, entry.ContextWindow)
				}
				continue
			}
			model := Model{
				Provider: name, API: defaults.API, apiKeyEnv: defaults.apiKeyEnv,
				DeepSeekThinking: defaults.DeepSeekThinking, ID: entry.ID, Name: entry.Name,
				ContextWindow: max(0, entry.ContextWindow),
			}
			r.models = append(r.models, model)
		}
	}
}

type publicCatalogModel struct {
	ID, Name, Type string
	Modalities     struct{ Input, Output []string }
	API            map[string]json.RawMessage
	Limit          struct{ Context int }
}

func catalogModelID(id string) bool {
	return id != "" && !strings.ContainsFunc(id, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	})
}

func parsePublicModelCatalog(data []byte) (modelCache, error) {
	var public map[string]struct{ Models map[string]publicCatalogModel }
	if err := json.Unmarshal(data, &public); err != nil {
		return nil, fmt.Errorf("invalid public model catalog: %w", err)
	}
	catalog := make(modelCache)
	for name, protocol := range map[string]string{"openai": "responses", "anthropic": "messages", "deepseek": "chat-completions"} {
		for _, entry := range public[name].Models {
			if entry.Type != "chat" || !catalogModelID(entry.ID) ||
				!slices.Contains(entry.Modalities.Input, "text") || !slices.Contains(entry.Modalities.Output, "text") {
				continue
			}
			if _, ok := entry.API[protocol]; !ok {
				continue
			}
			// Pi's OpenAI catalog also excludes this unsupported alias.
			if name == "openai" && entry.ID == "gpt-5.6" {
				continue
			}
			modelName := strings.TrimSpace(entry.Name)
			if modelName == "" {
				modelName = entry.ID
			}
			catalog[name] = append(catalog[name], cachedModel{
				ID: entry.ID, Name: modelName, ContextWindow: max(0, entry.Limit.Context),
			})
		}
		slices.SortFunc(catalog[name], func(a, b cachedModel) int { return strings.Compare(a.ID, b.ID) })
	}
	if len(catalog) == 0 {
		return nil, errors.New("public model catalog contains no supported text chat models")
	}
	return catalog, nil
}

// RefreshModelCache downloads public metadata and publishes a validated
// snapshot. Any error before publication leaves the previous snapshot intact.
func RefreshModelCache(ctx context.Context, home string, paths ...string) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, publicModelCatalog, nil)
	if err != nil {
		return 0, err
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("fetch public model catalog: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("public model catalog returned HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxModelCatalogSize+1))
	if err != nil {
		return 0, err
	}
	if len(data) > maxModelCatalogSize {
		return 0, errors.New("public model catalog exceeds the size limit")
	}
	catalog, err := parsePublicModelCatalog(data)
	if err != nil {
		return 0, err
	}
	registry, err := loadRegistry(catalog, home, paths...)
	if err != nil {
		return 0, err
	}
	data, err = json.Marshal(catalog)
	if err != nil {
		return 0, err
	}
	if err := os.MkdirAll(home, 0700); err != nil {
		return 0, err
	}
	temp, err := os.CreateTemp(home, ".models-cache-*")
	if err != nil {
		return 0, err
	}
	defer os.Remove(temp.Name())
	_, writeErr := temp.Write(append(data, '\n'))
	if err := errors.Join(writeErr, temp.Close(), ctx.Err()); err != nil {
		return 0, err
	}
	if err := os.Rename(temp.Name(), modelCachePath(home)); err != nil {
		return 0, err
	}
	return len(registry.models), nil
}
