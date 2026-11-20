package mcptools

import (
	"encoding/json"
	"strings"
)

// resultSchema describes the MCP envelope that Codemode receives. The remote
// output schema applies to structuredContent inside that envelope.
func resultSchema(output any) (json.RawMessage, error) {
	schema := struct {
		Type                 string                     `json:"type"`
		Properties           map[string]json.RawMessage `json:"properties"`
		Required             []string                   `json:"required"`
		AdditionalProperties bool                       `json:"additionalProperties"`
	}{
		Type: "object", Required: []string{"content"}, AdditionalProperties: true,
		Properties: map[string]json.RawMessage{
			"content": json.RawMessage(`{"type":"array","items":{"type":"object","properties":{
				"type":{"enum":["text","image","audio","resource_link","resource"]},
				"text":{"type":"string"},"data":{"type":"string"},"mimeType":{"type":"string"}
			},"required":["type"],"additionalProperties":true}}`),
			"isError":           json.RawMessage(`{"type":"boolean"}`),
			"structuredContent": json.RawMessage("{}"),
		},
	}
	if output != nil {
		encoded, err := json.Marshal(relocateSchema(output))
		if err != nil {
			return nil, err
		}
		schema.Properties["structuredContent"] = encoded
	}
	return json.Marshal(schema)
}

// Work on a copy of the schema tree decoded by the MCP client. Local
// references now resolve from the result envelope.
func relocateSchema(value any) any {
	switch node := value.(type) {
	case map[string]any:
		relocated := make(map[string]any, len(node))
		for key, item := range node {
			switch key {
			case "$ref":
				if ref, ok := item.(string); ok && (ref == "#" || strings.HasPrefix(ref, "#/")) {
					item = "#/properties/structuredContent" + ref[1:]
				}
			case "const", "enum", "default", "examples":
				// These values contain data, including literal $ref keys.
			case "properties", "patternProperties", "dependentSchemas", "dependencies", "$defs", "definitions":
				if entries, ok := item.(map[string]any); ok {
					children := make(map[string]any, len(entries))
					for name, child := range entries {
						children[name] = relocateSchema(child)
					}
					item = children
				}
			default:
				item = relocateSchema(item)
			}
			relocated[key] = item
		}
		return relocated
	case []any:
		relocated := make([]any, len(node))
		for i, child := range node {
			relocated[i] = relocateSchema(child)
		}
		return relocated
	default:
		return value
	}
}
