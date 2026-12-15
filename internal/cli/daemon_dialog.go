package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/tui"
)

func (r *daemonRPC) dialog(ctx context.Context, frame daemonFrame) (any, error) {
	switch frame.Method {
	case "session/request_permission":
		var p acp.RequestPermissionParamsV2
		if err := json.Unmarshal(frame.Params, &p); err != nil {
			return nil, err
		}
		result := acp.RequestPermissionResult{Outcome: acp.PermissionOutcome{Outcome: "cancelled"}}
		title := strings.TrimSpace(p.Title + " " + p.Description)
		if title == "" {
			title = p.Subject.ToolCall.Title
		}
		labels := make([]string, 0, len(p.Options))
		for _, opt := range p.Options {
			labels = append(labels, opt.Name)
		}
		answer, ok := r.ask(ctx, tui.UIRequest{Method: tui.UISelect, Title: title, Options: labels})
		if ok {
			for _, option := range p.Options {
				if option.Name == answer {
					result.Outcome = acp.PermissionOutcome{Outcome: "selected", OptionID: option.OptionID}
					break
				}
			}
		}
		return result, nil
	case "elicitation/create":
		var p acp.ElicitationCreateParams
		if err := json.Unmarshal(frame.Params, &p); err != nil {
			return nil, err
		}
		if err := acp.ValidateElicitationSchema(p.RequestedSchema); err != nil {
			return nil, err
		}
		return r.elicit(ctx, p), nil
	default:
		return nil, fmt.Errorf("unsupported durad dialog %q", frame.Method)
	}
}

func (r *daemonRPC) ask(ctx context.Context, request tui.UIRequest) (string, bool) {
	call, err := r.ui.Submit(ctx, request)
	if err != nil {
		return "", false
	}
	response := call.Wait()
	if response.Cancelled || response.Value == nil {
		return "", false
	}
	return *response.Value, true
}

func (r *daemonRPC) elicit(ctx context.Context, p acp.ElicitationCreateParams) acp.ElicitationCreateResult {
	fields := p.RequestedSchema["properties"].(map[string]any) // validated by ValidateElicitationSchema
	required, _ := p.RequestedSchema["required"].([]any)
	result := acp.ElicitationCreateResult{Action: "accept", Content: make(map[string]any, len(fields))}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		prop := fields[name].(map[string]any)
		typ, _ := prop["type"].(string)
		title, _ := prop["title"].(string)
		if title == "" {
			title = name
		}
		request := tui.UIRequest{Method: tui.UIInput, Title: p.Message + " · " + title}
		options, _ := prop["enum"].([]any)
		if typ == "boolean" && len(options) == 0 {
			options = []any{true, false}
		}
		if len(options) > 0 {
			request.Method = tui.UISelect
			for _, v := range options {
				// Schema enums are validated JSON scalars.
				b, err := json.Marshal(v)
				if err != nil {
					return acp.ElicitationCreateResult{Action: "cancel"}
				}
				if str, ok := v.(string); ok {
					request.Options = append(request.Options, str)
				} else {
					request.Options = append(request.Options, string(b))
				}
			}
		} else if typ != "string" {
			request.Title += " (" + typ + " JSON)"
		}
		optional := !slices.Contains(required, any(name))
		if optional && request.Method == tui.UIInput {
			request.Title += " [optional]"
		}
		for {
			answer, ok := r.ask(ctx, request)
			if !ok {
				return acp.ElicitationCreateResult{Action: "cancel"}
			}
			if optional && request.Method == tui.UIInput && answer == "" {
				break
			}
			if request.Method == tui.UISelect {
				result.Content[name] = options[slices.Index(request.Options, answer)]
				break
			}
			if value, ok := parseElicitationValue(answer, prop); ok {
				result.Content[name] = value
				break
			}
			request.Title = "Invalid " + typ + " · " + p.Message + " · " + title
		}
	}
	return result
}

func parseElicitationValue(text string, schema map[string]any) (any, bool) {
	if schema["type"] == "string" {
		return text, true
	}
	var value any
	if err := json.Unmarshal([]byte(text), &value); err != nil {
		return nil, false
	}
	return value, elicitationValueMatches(value, schema)
}

func elicitationValueMatches(value any, schema map[string]any) bool {
	if options, ok := schema["enum"].([]any); ok && !slices.ContainsFunc(options, func(option any) bool { return reflect.DeepEqual(option, value) }) {
		return false
	}
	switch schema["type"] {
	case "string":
		_, ok := value.(string)
		return ok
	case "boolean":
		_, ok := value.(bool)
		return ok
	case "integer":
		n, ok := value.(float64)
		return ok && n == float64(int64(n))
	case "number":
		_, ok := value.(float64)
		return ok
	case "array":
		entries, ok := value.([]any)
		if !ok {
			return false
		}
		item := schema["items"].(map[string]any)
		return !slices.ContainsFunc(entries, func(v any) bool { return !elicitationValueMatches(v, item) })
	default:
		return false
	}
}
