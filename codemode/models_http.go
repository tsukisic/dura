package codemode

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/agent"
)

const (
	SystemOneAPI        = "typesafe-system-one"
	LlamaClassifierAPI  = "llama-cpp-classify"
	OpenAIDecisionsAPI  = "openai-decisions"
	OpenAIImagesAPI     = "openai-images"
	OpenRouterImagesAPI = "openrouter-images"
)

// HTTPModel configures one explicit endpoint. APIKey is host-side only.
type HTTPModel struct {
	ModelInfo
	BaseURL     string `json:"baseUrl"`
	APIKey      string `json:"-"`
	RequiresKey bool   `json:"requiresKey,omitempty"`
	ImageInput  string `json:"imageInput,omitempty"`
	OutputText  bool   `json:"outputText,omitempty"`
}

type HTTPModels struct {
	client  http.Client
	catalog []ModelInfo
	routes  map[ModelRef]HTTPModel
	version string
}

// NewHTTPModels constructs a catalog without issuing network requests.
// Chat models are catalog entries only. HTTP requests use explicit routes.
func NewHTTPModels(routes []HTTPModel, chat []ModelInfo, client *http.Client) (*HTTPModels, error) {
	if client == nil {
		client = http.DefaultClient
	}
	models := &HTTPModels{client: *client, routes: make(map[ModelRef]HTTPModel)}
	models.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	seen := make(map[ModelRef]bool)
	for _, model := range chat {
		if model.Type != ModelChat || seen[model.ModelRef] {
			return nil, fmt.Errorf("invalid or duplicate chat model %s/%s", model.Provider, model.ID)
		}
		seen[model.ModelRef] = true
		model.Input = slices.Clone(model.Input)
		models.catalog = append(models.catalog, model)
	}

	type routeIdentity struct {
		ModelInfo
		BaseURL     string
		ImageInput  string
		OutputText  bool
		RequiresKey bool
	}
	identities := make([]routeIdentity, 0, len(routes)+len(chat))
	for _, model := range models.catalog {
		model.Available = false
		identities = append(identities, routeIdentity{ModelInfo: model})
	}
	for _, route := range routes {
		if err := validateHTTPModel(route); err != nil {
			return nil, fmt.Errorf("codemode model %s/%s: %w", route.Provider, route.ID, err)
		}
		if seen[route.ModelRef] {
			return nil, fmt.Errorf("duplicate codemode model %s/%s", route.Provider, route.ID)
		}
		seen[route.ModelRef] = true
		if route.Name == "" {
			route.Name = route.ID
		}
		route.Input = slices.Clone(route.Input)
		if len(route.Input) == 0 {
			route.Input = []string{"text"}
		}
		route.Available = !route.RequiresKey || route.APIKey != ""
		models.routes[route.ModelRef] = route
		models.catalog = append(models.catalog, route.ModelInfo)
		identity := route.ModelInfo
		identity.Available = false // Credentials can be refreshed without changing the endpoint.
		identities = append(identities, routeIdentity{
			ModelInfo: identity, BaseURL: route.BaseURL, ImageInput: route.ImageInput,
			OutputText: route.OutputText, RequiresKey: route.RequiresKey,
		})
	}
	slices.SortFunc(models.catalog, compareModelInfo)
	slices.SortFunc(identities, func(a, b routeIdentity) int { return compareModelInfo(a.ModelInfo, b.ModelInfo) })
	fingerprint, _ := json.Marshal(identities)
	digest := sha256.Sum256(fingerprint)
	models.version = "1/" + hex.EncodeToString(digest[:])
	return models, nil
}

func compareModelInfo(a, b ModelInfo) int {
	if diff := strings.Compare(a.Provider, b.Provider); diff != 0 {
		return diff
	}
	return strings.Compare(a.ID, b.ID)
}

func validateHTTPModel(model HTTPModel) error {
	if strings.TrimSpace(model.Provider) == "" || strings.TrimSpace(model.ID) == "" {
		return errors.New("provider and id are required")
	}
	switch model.API {
	case SystemOneAPI:
		if model.Type != ModelClassifier {
			return errors.New("typesafe-system-one requires type classifier")
		}
		if model.ImageInput != "" && model.ImageInput != "assets" && model.ImageInput != "state-image-urls" {
			return errors.New("imageInput must be assets or state-image-urls")
		}
	case OpenAIDecisionsAPI:
		if model.Type != ModelClassifier {
			return errors.New("openai-decisions requires type classifier")
		}
	case LlamaClassifierAPI:
		if model.Type != ModelClassifier || slices.Contains(model.Input, "image") {
			return errors.New("llama-cpp-classify requires type classifier and text input")
		}
	case OpenAIImagesAPI, OpenRouterImagesAPI:
		if model.Type != ModelImage {
			return errors.New("image APIs require type image")
		}
	default:
		return fmt.Errorf("unsupported model API %q", model.API)
	}
	for _, input := range model.Input {
		if input != "text" && input != "image" {
			return fmt.Errorf("unsupported input %q", input)
		}
	}
	endpoint, err := url.Parse(model.BaseURL)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.Fragment != "" ||
		(endpoint.Scheme != "http" && endpoint.Scheme != "https") {
		return errors.New("baseUrl must be an explicit HTTP or HTTPS endpoint")
	}
	return nil
}

func (m *HTTPModels) ModelCatalogVersion() string { return m.version }

func (m *HTTPModels) ListModels(ctx context.Context) ([]ModelInfo, error) {
	catalog := slices.Clone(m.catalog)
	for i := range catalog {
		catalog[i].Input = slices.Clone(catalog[i].Input)
	}
	return catalog, ctx.Err()
}

func (m *HTTPModels) route(ref ModelRef, kind ModelType) (HTTPModel, error) {
	model, ok := m.routes[ref]
	if !ok || model.Type != kind {
		return HTTPModel{}, fmt.Errorf("%s model %s/%s is not configured", kind, ref.Provider, ref.ID)
	}
	if !model.Available {
		return HTTPModel{}, fmt.Errorf("credentials are unavailable for %s/%s", ref.Provider, ref.ID)
	}
	return model, nil
}

func (m *HTTPModels) postJSON(ctx context.Context, route HTTPModel, path string, payload any, imageOptIn bool, result any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return m.post(ctx, route, path, "application/json", bytes.NewReader(body), imageOptIn, result)
}

func (m *HTTPModels) post(ctx context.Context, route HTTPModel, path, contentType string, body io.Reader, imageOptIn bool, result any) error {
	endpoint, err := url.Parse(route.BaseURL)
	if err != nil {
		return err
	}
	endpoint.Path = strings.TrimRight(endpoint.Path, "/")
	if !strings.HasSuffix(endpoint.Path, path) {
		if path == "/images/edits" {
			endpoint.Path = strings.TrimSuffix(endpoint.Path, "/images/generations")
		}
		endpoint.Path += path
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", contentType)
	if route.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+route.APIKey)
	}
	if imageOptIn {
		req.Header.Set("TypeSafe-Danger-Zone-Images", "true")
	}
	response, err := m.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var failure *url.Error
		if errors.As(err, &failure) {
			return fmt.Errorf("model HTTP request failed: %v", failure.Err)
		}
		return errors.New("model HTTP request failed")
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("model endpoint returned HTTP %d", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, maxModelResponseBytes+1))
	if err != nil {
		return err
	}
	if len(data) > maxModelResponseBytes {
		return errors.New("model response exceeds the byte limit")
	}
	if err := json.Unmarshal(data, result); err != nil {
		return errors.New("model endpoint returned invalid JSON")
	}
	return nil
}

type wireUsage struct {
	Input       int64           `json:"input_tokens"`
	Output      int64           `json:"output_tokens"`
	Prompt      int64           `json:"prompt_tokens"`
	Completion  int64           `json:"completion_tokens"`
	TotalTokens int64           `json:"total_tokens"`
	Cost        json.RawMessage `json:"cost"`
}

func (u *wireUsage) public() *ModelUsage {
	if u == nil {
		return nil
	}
	usage := &ModelUsage{Input: max(u.Input, u.Prompt), Output: max(u.Output, u.Completion), TotalTokens: u.TotalTokens}
	if usage.TotalTokens == 0 {
		usage.TotalTokens = usage.Input + usage.Output
	}
	if len(u.Cost) > 0 && json.Unmarshal(u.Cost, &usage.Cost.Total) != nil {
		_ = json.Unmarshal(u.Cost, &usage.Cost)
	}
	return usage
}

func stoppedModel(ref ModelRef) ModelOutcome {
	return ModelOutcome{Provider: ref.Provider, Model: ref.ID, StopReason: "stop"}
}

func validateImage(block agent.Block) error {
	if block.Type != "image" || block.Data == "" {
		return errors.New("image input requires a base64 image block")
	}
	_, err := imageBlock(block.MIMEType, block.Data)
	return err
}

func imageBlock(mimeType, data string) (agent.Block, error) {
	if len(data) == 0 || len(data) > maxModelResponseBytes {
		return agent.Block{}, errors.New("image data is empty or exceeds the byte limit")
	}
	decoded, err := base64.StdEncoding.DecodeString(data)
	if err != nil {
		return agent.Block{}, errors.New("invalid base64 image data")
	}
	detected := http.DetectContentType(decoded)
	switch detected {
	case "image/png", "image/jpeg", "image/gif", "image/webp":
	default:
		return agent.Block{}, errors.New("unsupported image format")
	}
	if mimeType != "" && detected != mimeType {
		return agent.Block{}, errors.New("image data does not match its MIME type")
	}
	return agent.Block{Type: "image", MIMEType: detected, Data: data}, nil
}

func imageDataURL(block agent.Block) string {
	return "data:" + block.MIMEType + ";base64," + block.Data
}

func imageURLBlock(uri string) (agent.Block, error) {
	header, data, ok := strings.Cut(uri, ";base64,")
	mimeType, inline := strings.CutPrefix(header, "data:")
	if !ok || !inline || mimeType == "" {
		return agent.Block{}, errors.New("image endpoint must return an inline base64 image")
	}
	return imageBlock(mimeType, data)
}
