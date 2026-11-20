package codemode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
)

type ModelType string

const (
	ModelChat       ModelType = "chat"
	ModelClassifier ModelType = "classifier"
	ModelImage      ModelType = "image"
)

type ModelRef struct {
	Provider string `json:"provider"`
	ID       string `json:"id"`
}

type ModelInfo struct {
	ModelRef
	Type      ModelType `json:"type"`
	Name      string    `json:"name"`
	API       string    `json:"api"`
	Input     []string  `json:"input"`
	Available bool      `json:"available"`
}

type ClassifierContext struct {
	State     map[string]any                `json:"state"`
	Questions map[string]ClassifierQuestion `json:"questions"`
	Images    []agent.Block                 `json:"images,omitempty"`
}

type ClassifierQuestion struct {
	Type         string          `json:"type"`
	Instructions string          `json:"instructions"`
	Criteria     json.RawMessage `json:"criteria"`
}

type ClassifierAnswer struct {
	Type          string             `json:"type"`
	Choice        string             `json:"choice,omitempty"`
	Probabilities map[string]float64 `json:"probabilities,omitempty"`
	Confidence    *float64           `json:"confidence,omitempty"`
	Score         *float64           `json:"score,omitempty"`
	Probability   *float64           `json:"probability,omitempty"`
}

type ImagesContext struct {
	Input []agent.Block `json:"input"`
}

type ModelUsage struct {
	Input       int64 `json:"input"`
	Output      int64 `json:"output"`
	TotalTokens int64 `json:"totalTokens"`
	Cost        struct {
		Total float64 `json:"total"`
	} `json:"cost"`
}

type ModelOutcome struct {
	Provider     string      `json:"provider"`
	Model        string      `json:"model"`
	StopReason   string      `json:"stopReason"`
	ErrorMessage string      `json:"errorMessage,omitempty"`
	Usage        *ModelUsage `json:"usage,omitempty"`
}

type ClassifierResult struct {
	ModelOutcome
	Answers map[string]ClassifierAnswer `json:"answers"`
}

type ImagesResult struct {
	ModelOutcome
	Output []agent.Block `json:"output"`
}

// Models supplies catalog entries and executes non-chat models. Implementations
// must keep credentials and endpoint addresses out of catalog entries.
type Models interface {
	ListModels(context.Context) ([]ModelInfo, error)
	Classify(context.Context, ModelRef, ClassifierContext) (ClassifierResult, error)
	GenerateImages(context.Context, ModelRef, ImagesContext) (ImagesResult, error)
}

const (
	modelJournalPrefix    = "pi.codemode.models."
	maxModelCalls         = 16
	maxModelParallel      = 4
	maxModelArgumentBytes = 1 << 20
	maxModelInputBytes    = 4 << 20
	maxModelResponseBytes = 4 << 20
)

type modelCall struct {
	method string
	ref    ModelRef
}

func modelReference(args map[string]json.RawMessage) ModelRef {
	var ref ModelRef
	_ = json.Unmarshal(args["model"], &ref)
	return ref
}

func (r *execution) prepareModelCall(call preparedCall) preparedCall {
	call.model = &modelCall{method: call.req.Name}
	call.replay = durable.ReplaySafe
	switch call.req.Name {
	case "classify", "generateImages":
		call.replay = durable.ReplayUnsafe
	case "getAvailable", "getAvailableOfType", "getModelsOfType", "getModel", "getModelOfType":
	default:
		call.err = errors.New("unknown model method")
		return call
	}
	r.modelCalls++
	if r.modelCalls > maxModelCalls {
		call.err = errors.New("script model call limit exceeded")
		return call
	}
	r.modelInputBytes += len(call.req.Args)
	if len(call.req.Args) > maxModelArgumentBytes || r.modelInputBytes > maxModelInputBytes {
		call.err = errors.New("script model input byte limit exceeded")
		return call
	}
	if r.tool.models == nil {
		call.err = errors.New("models are not configured")
		return call
	}
	var args map[string]json.RawMessage
	if err := json.Unmarshal([]byte(call.req.Args), &args); err != nil || args == nil {
		call.err = errors.New("model arguments must be a JSON object")
		return call
	}
	call.args = args
	call.model.ref = modelReference(args)
	return call
}

func (r *execution) executeModel(ctx context.Context, call preparedCall, raw json.RawMessage) (nestedValue, error) {
	method := call.model.method
	if call.err != nil {
		return modelFailure(method, call.model.ref, call.err)
	}
	switch method {
	case "classify", "generateImages":
		select {
		case r.modelSlots <- struct{}{}:
			defer func() { <-r.modelSlots }()
		case <-ctx.Done():
			return nestedValue{}, ctx.Err()
		}
		if err := ctx.Err(); err != nil {
			return nestedValue{}, err
		}
	}
	var args struct {
		Model    ModelRef        `json:"model"`
		Context  json.RawMessage `json:"context"`
		Type     ModelType       `json:"type"`
		Provider string          `json:"provider"`
		ID       string          `json:"id"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return modelFailure(method, call.model.ref, err)
	}
	switch method {
	case "classify":
		var input ClassifierContext
		if err := json.Unmarshal(args.Context, &input); err != nil {
			return modelFailure(method, args.Model, errors.New("classify requires state and questions"))
		}
		if err := validateClassifier(input); err != nil {
			return modelFailure(method, args.Model, err)
		}
		result, err := r.tool.models.Classify(ctx, args.Model, input)
		if err != nil {
			return modelFailure(method, args.Model, err)
		}
		return modelJSON(result)
	case "generateImages":
		var input ImagesContext
		if err := json.Unmarshal(args.Context, &input); err != nil {
			return modelFailure(method, args.Model, errors.New("generateImages requires input blocks"))
		}
		if err := validateImageInput(input); err != nil {
			return modelFailure(method, args.Model, err)
		}
		result, err := r.tool.models.GenerateImages(ctx, args.Model, input)
		if err != nil {
			return modelFailure(method, args.Model, err)
		}
		return modelJSON(result)
	default:
		if args.Type != "" && args.Type != ModelChat && args.Type != ModelClassifier && args.Type != ModelImage {
			return nestedValue{}, fmt.Errorf("unknown model type %q", args.Type)
		}
		if (method == "getAvailableOfType" || method == "getModelsOfType" || method == "getModelOfType") && args.Type == "" {
			return nestedValue{}, errors.New("model type is required")
		}
		catalog, err := r.tool.models.ListModels(ctx)
		if err != nil {
			return nestedValue{}, err
		}
		matches := make([]ModelInfo, 0)
		for _, model := range catalog {
			if (args.Provider != "" && model.Provider != args.Provider) || (args.Type != "" && model.Type != args.Type) {
				continue
			}
			if method == "getModel" || method == "getModelOfType" {
				if model.Provider == args.Provider && model.ID == args.ID {
					return modelJSON(model)
				}
				continue
			}
			if (method == "getAvailable" || method == "getAvailableOfType") && !model.Available {
				continue
			}
			matches = append(matches, model)
		}
		if method == "getModel" || method == "getModelOfType" {
			return modelJSON(nil)
		}
		return modelJSON(matches)
	}
}

func modelJSON(value any) (nestedValue, error) {
	data, err := json.Marshal(value)
	if len(data) > maxModelResponseBytes {
		return nestedValue{}, errors.New("model result exceeds the byte limit")
	}
	return nestedValue{JSON: data}, err
}

func modelFailure(method string, ref ModelRef, err error) (nestedValue, error) {
	message := err.Error()
	if len(message) > 4096 {
		message = message[:4096]
	}
	outcome := ModelOutcome{Provider: ref.Provider, Model: ref.ID, StopReason: "error", ErrorMessage: message}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		outcome.StopReason = "aborted"
	}
	switch method {
	case "classify":
		return modelJSON(ClassifierResult{ModelOutcome: outcome, Answers: map[string]ClassifierAnswer{}})
	case "generateImages":
		return modelJSON(ImagesResult{ModelOutcome: outcome, Output: []agent.Block{}})
	default:
		return nestedValue{}, err
	}
}

func validateClassifier(input ClassifierContext) error {
	if input.State == nil || len(input.Questions) == 0 {
		return errors.New("classify requires a state object and at least one question")
	}
	for id, question := range input.Questions {
		valid := false
		switch question.Type {
		case "choice":
			var criteria map[string]string
			valid = json.Unmarshal(question.Criteria, &criteria) == nil && len(criteria) >= 2
		case "bool":
			var criteria map[string]string
			valid = json.Unmarshal(question.Criteria, &criteria) == nil && len(criteria) == 2 && criteria["true"] != "" && criteria["false"] != ""
		case "score":
			var criteria []string
			valid = json.Unmarshal(question.Criteria, &criteria) == nil && len(criteria) >= 2
		}
		if id == "" || !valid {
			return fmt.Errorf("invalid classifier question %q", id)
		}
	}
	for _, image := range input.Images {
		if err := validateImage(image); err != nil {
			return err
		}
	}
	return nil
}

func validateImageInput(input ImagesContext) error {
	for _, block := range input.Input {
		switch block.Type {
		case "text":
		case "image":
			if err := validateImage(block); err != nil {
				return err
			}
		default:
			return fmt.Errorf("invalid image input block %q", block.Type)
		}
	}
	if !slices.ContainsFunc(input.Input, func(block agent.Block) bool { return block.Type == "text" && block.Text != "" }) {
		return errors.New("generateImages requires a text prompt")
	}
	return nil
}
