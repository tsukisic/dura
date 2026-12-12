package acp

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Elicitation scalar property types; array items must resolve to one of these.
var elicitationScalarTypes = []string{"string", "number", "integer", "boolean"}

// ValidateElicitationSchema checks that a requested schema is a form ACP
// clients can render: a flat object of scalar (or scalar-array) properties.
// Regular-expression patterns are rejected because ACP v2 forbids them.
func ValidateElicitationSchema(schema map[string]any) error {
	if len(schema) == 0 {
		return errors.New("acp: elicitation schema is required")
	}
	if typ, _ := schema["type"].(string); typ != "object" {
		return fmt.Errorf("acp: elicitation schema type must be %q, got %q", "object", typ)
	}
	rawProperties, ok := schema["properties"]
	if !ok {
		return errors.New("acp: elicitation schema requires properties")
	}
	properties, ok := rawProperties.(map[string]any)
	if !ok || len(properties) == 0 {
		return errors.New("acp: elicitation schema properties must be a non-empty object")
	}
	for name, rawProperty := range properties {
		property, ok := rawProperty.(map[string]any)
		if !ok {
			return fmt.Errorf("acp: elicitation property %q must be an object", name)
		}
		if err := validateElicitationProperty(name, property); err != nil {
			return err
		}
	}
	return validateElicitationRequired(schema, properties)
}

func validateElicitationProperty(name string, property map[string]any) error {
	typ, _ := property["type"].(string)
	if typ == "" {
		return fmt.Errorf("acp: elicitation property %q is missing a type", name)
	}
	if typ == "string" {
		if _, ok := property["pattern"]; ok {
			return fmt.Errorf("acp: elicitation property %q must not use a regular-expression pattern", name)
		}
	}
	switch typ {
	case "string", "number", "integer", "boolean":
		return validateElicitationEnum(name, property)
	case "array":
		rawItems, ok := property["items"]
		if !ok {
			return fmt.Errorf("acp: elicitation array property %q requires items", name)
		}
		items, ok := rawItems.(map[string]any)
		if !ok {
			return fmt.Errorf("acp: elicitation array property %q items must be an object", name)
		}
		itemType, _ := items["type"].(string)
		if !slices.Contains(elicitationScalarTypes, itemType) {
			return fmt.Errorf("acp: elicitation array property %q items must be a scalar type, got %q", name, itemType)
		}
		if itemType == "string" {
			if _, ok := items["pattern"]; ok {
				return fmt.Errorf("acp: elicitation array property %q items must not use a regular-expression pattern", name)
			}
		}
		return validateElicitationEnum(name, items)
	default:
		return fmt.Errorf("acp: elicitation property %q has unsupported type %q", name, typ)
	}
}

func validateElicitationEnum(name string, definition map[string]any) error {
	rawEnum, ok := definition["enum"]
	if !ok {
		return nil
	}
	values, ok := rawEnum.([]any)
	if !ok || len(values) == 0 {
		return fmt.Errorf("acp: elicitation property %q enum must be a non-empty array", name)
	}
	for _, value := range values {
		switch value.(type) {
		case string, float64, int, int64, bool, nil:
		default:
			return fmt.Errorf("acp: elicitation property %q enum values must be scalars", name)
		}
	}
	return nil
}

// validateElicitationRequired checks that every required name exists in properties.
func validateElicitationRequired(schema map[string]any, properties map[string]any) error {
	rawRequired, ok := schema["required"]
	if !ok {
		return nil
	}
	values, ok := rawRequired.([]any)
	if !ok {
		return errors.New("acp: elicitation schema required must be an array of property names")
	}
	for _, raw := range values {
		name, ok := raw.(string)
		if !ok || strings.TrimSpace(name) == "" {
			return errors.New("acp: elicitation schema required entries must be non-empty strings")
		}
		if _, exists := properties[name]; !exists {
			return fmt.Errorf("acp: elicitation schema required names unknown property %q", name)
		}
	}
	return nil
}
