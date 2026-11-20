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
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/tsukisic/gopi/sdk"
)

const huggingFaceURL = "https://huggingface.co"

var ggufRepo = regexp.MustCompile(`^([A-Za-z0-9_][A-Za-z0-9_.-]*/[A-Za-z0-9_][A-Za-z0-9_.-]*)(?::([A-Za-z0-9_-]+))?$`)
var ggufShard = regexp.MustCompile(`-[0-9]{5}-of-[0-9]{5}$`)
var ggufQuant = regexp.MustCompile(`(?i)(?:^|[-_.])((?:UD-)?(?:I?Q[0-9](?:_[A-Z0-9]+)+|BF16|F16|F32|MXFP[0-9](?:_[A-Z0-9]+)*))$`)

func parseGGUFRepo(value string) (repo, quant string, ok bool) {
	match := ggufRepo.FindStringSubmatch(value)
	if match == nil {
		return "", "", false
	}
	return match[1], match[2], true
}

type huggingFace struct {
	baseURL string
	token   string
}

func configuredHuggingFace() (huggingFace, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("HF_ENDPOINT")), "/")
	if baseURL == "" || baseURL == huggingFaceURL {
		return huggingFace{baseURL: huggingFaceURL, token: huggingFaceToken()}, nil
	}
	base, err := url.Parse(baseURL)
	if err != nil || base.Hostname() == "" || (base.Scheme != "http" && base.Scheme != "https") ||
		base.User != nil || base.RawQuery != "" || base.Fragment != "" {
		return huggingFace{}, errors.New("HF_ENDPOINT must be an HTTP or HTTPS URL without inline credentials")
	}
	// Mirrors may serve public metadata. Hugging Face credentials stay on its official origin.
	return huggingFace{baseURL: baseURL}, nil
}

func huggingFaceToken() string {
	if token := strings.TrimSpace(os.Getenv("HF_TOKEN")); token != "" {
		return token
	}
	paths := []string{os.Getenv("HF_TOKEN_PATH")}
	if dir := os.Getenv("HF_HOME"); dir != "" {
		paths = append(paths, filepath.Join(dir, "token"))
	}
	if dir := os.Getenv("XDG_CACHE_HOME"); dir != "" {
		paths = append(paths, filepath.Join(dir, "huggingface", "token"))
	}
	if dir, err := os.UserHomeDir(); err == nil {
		paths = append(paths, filepath.Join(dir, ".cache", "huggingface", "token"))
	}
	for _, path := range paths {
		if path == "" {
			continue
		}
		data, err := os.ReadFile(path)
		if token := strings.TrimSpace(string(data)); err == nil && token != "" {
			return token
		}
	}
	return ""
}

func (h huggingFace) get(ctx context.Context, endpoint string, target any) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.baseURL+endpoint, nil)
	if err != nil {
		return err
	}
	if h.token != "" {
		if err := validateAPIKey(h.token); err != nil {
			return errors.New("Hugging Face token is invalid")
		}
		req.Header.Set("Authorization", "Bearer "+h.token)
	}
	resp, err := llamaHTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("Hugging Face metadata request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests {
		return errors.New("Hugging Face rate limit reached. Try again later")
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("Hugging Face returned HTTP %d", resp.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(target); err != nil {
		return errors.New("Hugging Face returned invalid metadata")
	}
	return nil
}

type ggufSearchResult struct {
	ID        string
	Downloads int64
}

func (h huggingFace) search(ctx context.Context, query string) ([]ggufSearchResult, error) {
	params := url.Values{
		"search": {query}, "filter": {"gguf"}, "sort": {"downloads"},
		"direction": {"-1"}, "limit": {"20"},
	}
	var results []ggufSearchResult
	err := h.get(ctx, "/api/models?"+params.Encode(), &results)
	return slices.DeleteFunc(results, func(result ggufSearchResult) bool {
		repo, quant, valid := parseGGUFRepo(result.ID)
		return !valid || repo == "" || quant != ""
	}), err
}

type ggufFile struct {
	Name string `json:"rfilename"`
	Size *int64
}

type ggufDetails struct {
	Gated    json.RawMessage
	Private  bool
	Siblings []ggufFile
}

func (h huggingFace) details(ctx context.Context, repo string) (ggufDetails, error) {
	var details ggufDetails
	err := h.get(ctx, "/api/models/"+repo+"?blobs=true", &details)
	return details, err
}

type ggufQuantization struct {
	name    string
	size    int64
	unknown bool
}

func ggufQuantizations(files []ggufFile) []ggufQuantization {
	groups := make(map[string]ggufQuantization)
	for _, file := range files {
		name := path.Base(file.Name)
		if !strings.HasSuffix(strings.ToLower(name), ".gguf") || strings.HasPrefix(strings.ToLower(name), "mmproj") {
			continue
		}
		stem := ggufShard.ReplaceAllString(name[:len(name)-len(".gguf")], "")
		match := ggufQuant.FindStringSubmatch(stem)
		if match == nil {
			continue
		}
		quant := strings.ToUpper(match[1])
		group := groups[quant]
		group.name = quant
		if file.Size == nil || *file.Size < 0 {
			group.unknown = true
		} else {
			group.size += *file.Size
		}
		groups[quant] = group
	}
	var result []ggufQuantization
	for _, group := range groups {
		result = append(result, group)
	}
	slices.SortFunc(result, func(a, b ggufQuantization) int {
		switch {
		case a.name == b.name:
			return 0
		case a.name == "Q4_K_M":
			return -1
		case b.name == "Q4_K_M":
			return 1
		case a.unknown != b.unknown:
			if a.unknown {
				return 1
			}
			return -1
		case !a.unknown && a.size != b.size:
			if a.size < b.size {
				return -1
			}
			return 1
		default:
			return strings.Compare(a.name, b.name)
		}
	})
	return result
}

func (c *commandSet) llamaChoice(ctx context.Context, request sdk.UIRequest) (string, error) {
	call, err := c.ui.Submit(ctx, request)
	if err != nil {
		return "", err
	}
	answer := call.Wait()
	if answer.Value == nil {
		return "", ctx.Err()
	}
	return strings.TrimSpace(*answer.Value), nil
}

func (c *commandSet) selectLlamaDownload(ctx context.Context, router llamaRouter) (string, error) {
	hf, err := configuredHuggingFace()
	if err != nil {
		return "", err
	}
	query, err := c.llamaChoice(ctx, sdk.UIRequest{
		Method: sdk.UIInput, Title: "Search Hugging Face GGUF models",
		Placeholder: "Search or enter OWNER/REPO[:QUANT]",
	})
	if err != nil || query == "" {
		return "", err
	}
	repo, quant, exact := parseGGUFRepo(query)
	if !exact {
		results, err := hf.search(ctx, query)
		if err != nil {
			return "", err
		}
		if len(results) == 0 {
			return "No Hugging Face GGUF models found for " + query, nil
		}
		labels := make([]string, len(results))
		for i, result := range results {
			labels[i] = fmt.Sprintf("%s  (%d downloads)", result.ID, result.Downloads)
		}
		choice, err := c.llamaChoice(ctx, sdk.UIRequest{Method: sdk.UISelect, Title: "Hugging Face GGUF models", Options: labels})
		if err != nil || choice == "" {
			return "", err
		}
		repo = results[slices.Index(labels, choice)].ID
	}
	details, err := hf.details(ctx, repo)
	if err != nil {
		return "", err
	}
	switch gated := string(details.Gated); {
	case details.Private || gated == `"auto"` || gated == `"manual"` || gated == "true":
		choice, err := c.llamaChoice(ctx, sdk.UIRequest{
			Method: sdk.UISelect, Title: "Hugging Face access required", Options: []string{"Back", "Continue"},
			Message: huggingFaceURL + "/" + repo + "  The llama.cpp server needs HF_TOKEN with access.",
		})
		if err != nil || choice != "Continue" {
			return "", err
		}
	}
	if choices := ggufQuantizations(details.Siblings); quant == "" && len(choices) != 0 {
		labels := make([]string, len(choices))
		for i, choice := range choices {
			labels[i] = choice.name
			if !choice.unknown {
				labels[i] += "  " + llamaBytes(choice.size)
			}
			if choice.name == "Q4_K_M" {
				labels[i] += "  (recommended)"
			}
		}
		choice, err := c.llamaChoice(ctx, sdk.UIRequest{
			Method: sdk.UISelect, Title: "Select quantization", Message: repo, Options: labels,
		})
		if err != nil || choice == "" {
			return "", err
		}
		quant = choices[slices.Index(labels, choice)].name
	}
	id := repo
	if quant != "" {
		id += ":" + quant
	}
	return c.downloadLlamaModel(ctx, router, id)
}
