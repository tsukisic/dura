package codemode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

type decisionQuestion struct {
	Type         string           `json:"type"`
	Name         string           `json:"name"`
	Instructions string           `json:"instructions"`
	Choices      []decisionChoice `json:"choices,omitempty"`
	Levels       []decisionLevel  `json:"levels,omitempty"`
}

type decisionChoice struct {
	Value       string `json:"value"`
	Description string `json:"description,omitempty"`
}

type decisionLevel struct {
	Label string `json:"label"`
}

func (m *HTTPModels) classifyDecisions(ctx context.Context, route HTTPModel, input ClassifierContext) (ClassifierResult, error) {
	state, err := json.Marshal(input.State)
	if err != nil {
		return ClassifierResult{}, err
	}
	var prompt any = string(state)
	if len(input.Images) != 0 {
		if !slices.Contains(route.Input, "image") {
			return ClassifierResult{}, errors.New("classifier is configured for text input")
		}
		if len(input.Images) > 128 {
			return ClassifierResult{}, errors.New("OpenAI Decisions accepts at most 128 images")
		}
		content := []map[string]string{{"type": "input_text", "text": string(state)}}
		for _, image := range input.Images {
			content = append(content, map[string]string{"type": "input_image", "image_url": imageDataURL(image)})
		}
		prompt = []map[string]any{{"role": "user", "content": content}}
	}
	ids := slices.Sorted(maps.Keys(input.Questions))
	questions := make([]decisionQuestion, 0, len(ids))
	for _, id := range ids {
		source := input.Questions[id]
		question := decisionQuestion{Type: source.Type, Name: id, Instructions: source.Instructions}
		switch source.Type {
		case "bool":
			var criteria map[string]string
			_ = json.Unmarshal(source.Criteria, &criteria)
			question.Type = "predicate"
			question.Instructions += "\n\nTrue means: " + criteria["true"] + "\nFalse means: " + criteria["false"]
		case "choice":
			var criteria map[string]string
			_ = json.Unmarshal(source.Criteria, &criteria)
			for _, value := range slices.Sorted(maps.Keys(criteria)) {
				question.Choices = append(question.Choices, decisionChoice{Value: value, Description: criteria[value]})
			}
		case "score":
			var criteria []string
			_ = json.Unmarshal(source.Criteria, &criteria)
			for _, level := range criteria {
				question.Levels = append(question.Levels, decisionLevel{Label: level})
			}
		}
		questions = append(questions, question)
	}
	var response struct {
		Answers []struct {
			Name          string `json:"name"`
			Type          string `json:"type"`
			Choice        string `json:"choice"`
			Score         *float64
			Confidence    *float64
			Probability   *float64
			Probabilities []struct {
				Value       string
				Probability *float64
			}
		} `json:"answers"`
		Usage *wireUsage `json:"usage"`
	}
	if err := m.postJSON(ctx, route, "/decisions", map[string]any{
		"model": route.ID, "input": prompt, "questions": questions,
	}, false, &response); err != nil {
		return ClassifierResult{}, err
	}
	out := ClassifierResult{ModelOutcome: stoppedModel(route.ModelRef), Answers: make(map[string]ClassifierAnswer, len(ids))}
	out.Usage = response.Usage.public()
	for _, wire := range response.Answers {
		question, ok := input.Questions[wire.Name]
		if !ok {
			continue
		}
		answer := ClassifierAnswer{
			Type: wire.Type, Choice: wire.Choice, Score: wire.Score,
			Confidence: wire.Confidence, Probability: wire.Probability,
		}
		switch wire.Type {
		case "refusal":
			out.StopReason, out.ErrorMessage = "error", fmt.Sprintf("OpenAI Decisions refused to answer %q", wire.Name)
		case "predicate":
			answer.Type = "bool"
		case "choice":
			answer.Probabilities = make(map[string]float64, len(wire.Probabilities))
			for _, p := range wire.Probabilities {
				if p.Probability != nil {
					answer.Probabilities[p.Value] = *p.Probability
				}
			}
		}
		if answer.Type == question.Type && validAnswer(answer, question) {
			out.Answers[wire.Name] = answer
		}
	}
	if len(out.Answers) != len(ids) || out.StopReason == "error" {
		out.Answers = map[string]ClassifierAnswer{}
		out.StopReason = "error"
		if out.ErrorMessage == "" {
			out.ErrorMessage = "OpenAI Decisions returned missing or invalid answers for " + strings.Join(ids, ", ")
		}
	}
	return out, nil
}
