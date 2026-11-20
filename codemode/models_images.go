package codemode

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"mime/multipart"
	"net/textproto"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/agent"
)

func (m *HTTPModels) GenerateImages(ctx context.Context, ref ModelRef, input ImagesContext) (ImagesResult, error) {
	route, err := m.route(ref, ModelImage)
	if err != nil {
		return ImagesResult{}, err
	}
	if err := validateImageInput(input); err != nil {
		return ImagesResult{}, err
	}
	if !slices.Contains(route.Input, "image") && slices.ContainsFunc(input.Input, func(block agent.Block) bool { return block.Type == "image" }) {
		return ImagesResult{}, errors.New("image model is configured for text input")
	}
	if route.API == OpenRouterImagesAPI {
		return m.openRouterImages(ctx, route, input)
	}
	return m.openAIImages(ctx, route, input)
}

func (m *HTTPModels) openRouterImages(ctx context.Context, route HTTPModel, input ImagesContext) (ImagesResult, error) {
	var content []map[string]any
	for _, block := range input.Input {
		if block.Type == "text" {
			content = append(content, map[string]any{"type": "text", "text": block.Text})
		} else {
			content = append(content, map[string]any{"type": "image_url", "image_url": map[string]string{"url": imageDataURL(block)}})
		}
	}
	modalities := []string{"image"}
	if route.OutputText {
		modalities = append(modalities, "text")
	}
	payload := map[string]any{
		"model": route.ID, "stream": false, "modalities": modalities,
		"messages": []any{map[string]any{"role": "user", "content": content}},
	}
	var response struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
				Images  []struct {
					ImageURL struct {
						URL string `json:"url"`
					} `json:"image_url"`
				} `json:"images"`
			} `json:"message"`
		} `json:"choices"`
		Usage *wireUsage `json:"usage"`
	}
	if err := m.postJSON(ctx, route, "/chat/completions", payload, false, &response); err != nil {
		return ImagesResult{}, err
	}
	out := ImagesResult{ModelOutcome: stoppedModel(route.ModelRef)}
	out.Usage = response.Usage.public()
	for _, choice := range response.Choices {
		if choice.Message.Content != "" {
			out.Output = append(out.Output, agent.Block{Type: "text", Text: choice.Message.Content})
		}
		for _, image := range choice.Message.Images {
			block, err := imageURLBlock(image.ImageURL.URL)
			if err != nil {
				return invalidImages(out, err), nil
			}
			out.Output = append(out.Output, block)
		}
	}
	return requireGeneratedImage(out), nil
}

func (m *HTTPModels) openAIImages(ctx context.Context, route HTTPModel, input ImagesContext) (ImagesResult, error) {
	var text []string
	var images []agent.Block
	for _, block := range input.Input {
		if block.Type == "text" {
			text = append(text, block.Text)
		} else {
			images = append(images, block)
		}
	}
	prompt := strings.Join(text, "\n")
	var response struct {
		Data []struct {
			Base64 string `json:"b64_json"`
		} `json:"data"`
		Usage *wireUsage `json:"usage"`
	}
	var err error
	if len(images) == 0 {
		payload := map[string]any{"model": route.ID, "prompt": prompt, "n": 1}
		if strings.HasPrefix(route.ID, "dall-e-") {
			payload["response_format"] = "b64_json"
		}
		err = m.postJSON(ctx, route, "/images/generations", payload, false, &response)
	} else {
		var body bytes.Buffer
		form := multipart.NewWriter(&body)
		if err := writeImageEdit(form, route.ID, prompt, images); err != nil {
			return ImagesResult{}, err
		}
		err = m.post(ctx, route, "/images/edits", form.FormDataContentType(), &body, false, &response)
	}
	if err != nil {
		return ImagesResult{}, err
	}
	out := ImagesResult{ModelOutcome: stoppedModel(route.ModelRef)}
	out.Usage = response.Usage.public()
	for _, item := range response.Data {
		block, err := imageBlock("", item.Base64)
		if err != nil {
			return invalidImages(out, err), nil
		}
		out.Output = append(out.Output, block)
	}
	return requireGeneratedImage(out), nil
}

func writeImageEdit(form *multipart.Writer, model, prompt string, images []agent.Block) error {
	if err := form.WriteField("model", model); err != nil {
		return err
	}
	if err := form.WriteField("prompt", prompt); err != nil {
		return err
	}
	for i, image := range images {
		suffix := strings.TrimPrefix(image.MIMEType, "image/")
		header := make(textproto.MIMEHeader)
		header.Set("Content-Type", image.MIMEType)
		header.Set("Content-Disposition", fmt.Sprintf(`form-data; name="image[]"; filename="reference-%d.%s"`, i+1, suffix))
		part, err := form.CreatePart(header)
		if err != nil {
			return err
		}
		data, err := base64.StdEncoding.DecodeString(image.Data)
		if err != nil {
			return err
		}
		if _, err := part.Write(data); err != nil {
			return err
		}
	}
	return form.Close()
}

func requireGeneratedImage(out ImagesResult) ImagesResult {
	if !slices.ContainsFunc(out.Output, func(block agent.Block) bool { return block.Type == "image" }) {
		return invalidImages(out, errors.New("model endpoint returned no generated image"))
	}
	return out
}

func invalidImages(out ImagesResult, err error) ImagesResult {
	out.StopReason, out.ErrorMessage = "error", err.Error()
	out.Output = []agent.Block{}
	return out
}
