package codemode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
)

func (m *HTTPModels) Classify(ctx context.Context, ref ModelRef, input ClassifierContext) (ClassifierResult, error) {
	route, err := m.route(ref, ModelClassifier)
	if err != nil {
		return ClassifierResult{}, err
	}
	if err := validateClassifier(input); err != nil {
		return ClassifierResult{}, err
	}
	switch route.API {
	case LlamaClassifierAPI:
		return m.classifyLlama(ctx, route, input)
	case OpenAIDecisionsAPI:
		return m.classifyDecisions(ctx, route, input)
	}
	questions := make(map[string]ClassifierQuestion, len(input.Questions))
	for id, question := range input.Questions {
		if question.Type == "bool" {
			question.Type = "noul"
		}
		questions[id] = question
	}
	payload := map[string]any{"model": ref.ID, "state": input.State, "questions": questions}
	optIn, err := classifierImages(route, input, payload)
	if err != nil {
		return ClassifierResult{}, err
	}
	var response struct {
		Answers map[string]struct {
			ClassifierAnswer
			Noul *float64 `json:"noul"`
		} `json:"answers"`
		Usage *wireUsage `json:"usage"`
	}
	if err := m.postJSON(ctx, route, "/systemone", payload, optIn, &response); err != nil {
		return ClassifierResult{}, err
	}
	out := ClassifierResult{ModelOutcome: stoppedModel(ref), Answers: make(map[string]ClassifierAnswer, len(input.Questions))}
	out.Usage = response.Usage.public()
	for id, question := range input.Questions {
		wire, found := response.Answers[id]
		answer := wire.ClassifierAnswer
		if answer.Type == "noul" {
			answer.Type, answer.Probability = "bool", wire.Noul
		}
		if !found || answer.Type != question.Type || !validAnswer(answer, question) {
			out.StopReason = "error"
			out.ErrorMessage = fmt.Sprintf("model endpoint returned an invalid %s answer for %q", question.Type, id)
			out.Answers = map[string]ClassifierAnswer{}
			return out, nil
		}
		out.Answers[id] = answer
	}
	return out, nil
}

func validAnswer(answer ClassifierAnswer, question ClassifierQuestion) bool {
	switch answer.Type {
	case "choice":
		var options map[string]string
		_ = json.Unmarshal(question.Criteria, &options)
		if _, ok := options[answer.Choice]; !ok || !probability(answer.Confidence) || len(answer.Probabilities) != len(options) {
			return false
		}
		for label, value := range answer.Probabilities {
			if _, ok := options[label]; !ok || !probability(&value) {
				return false
			}
		}
		return true
	case "score":
		var criteria []string
		_ = json.Unmarshal(question.Criteria, &criteria)
		return answer.Score != nil && *answer.Score >= 0 && *answer.Score <= float64(len(criteria)-1) && probability(answer.Confidence)
	case "bool":
		return probability(answer.Probability)
	default:
		return false
	}
}

func probability(value *float64) bool { return value != nil && *value >= 0 && *value <= 1 }

func classifierImages(route HTTPModel, input ClassifierContext, payload map[string]any) (bool, error) {
	if len(input.Images) == 0 {
		return false, nil
	}
	if !slices.Contains(route.Input, "image") {
		return false, errors.New("classifier is configured for text input")
	}
	format := route.ImageInput
	if format == "" {
		endpoint, _ := url.Parse(route.BaseURL)
		host := strings.ToLower(endpoint.Hostname())
		if route.Provider == "openrouter" || host == "openrouter.ai" || strings.HasSuffix(host, ".openrouter.ai") {
			format = "state-image-urls"
		}
	}
	state := make([]any, 0, len(input.Images)+1)
	if format == "state-image-urls" {
		for _, image := range input.Images {
			state = append(state, map[string]any{"type": "image_url", "image_url": map[string]string{"url": imageDataURL(image)}})
		}
		payload["state"] = append(state, input.State)
		return false, nil
	}
	assets := make(map[string]any, len(input.Images))
	for i, image := range input.Images {
		if image.MIMEType != "image/png" && image.MIMEType != "image/jpeg" {
			return false, errors.New("System One assets require PNG or JPEG")
		}
		key := fmt.Sprintf("<image-%d>", i+1)
		assets[key] = map[string]string{"type": "image", "format": strings.TrimPrefix(image.MIMEType, "image/"), "data_base64": image.Data}
		state = append(state, key)
	}
	payload["assets"] = assets
	payload["state"] = append(state, input.State)
	return true, nil
}
