package codemode

import (
	"encoding/json"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/tsukisic/gopi/agent"
)

const (
	inlineCatalogTokens = 3000
	maxTypeChars        = 16_000
	maxSchemaDepth      = 64
	maxRefExpansions    = 32
)

type discoveryTool struct {
	Name                 string `json:"name"`
	Identifier           string `json:"identifier"`
	Sample               string `json:"sample"`
	SearchText           string `json:"searchText"`
	Namespace            string `json:"namespace,omitempty"`
	NamespaceDescription string `json:"namespaceDescription,omitempty"`
}

func newDiscoveryTool(tool agent.Tool, spec agent.ToolSpec) discoveryTool {
	var input, output any
	_ = json.Unmarshal(spec.Parameters, &input)
	_ = json.Unmarshal(spec.OutputSchema, &output)
	outputType := "string | { type: \"image\"; data: string; mimeType: string; text?: string }"
	if _, structured := tool.(agent.StructuredTool); structured {
		outputType = schemaType(output)
	}
	sample := spec.Description + "\n\ncodemode tool declaration:\n```ts\n" +
		"declare const tools: { " + toolIdentifier(spec.Name) + "(args: " + schemaType(input) +
		"): Promise<" + outputType + ">; };\n```"
	text := []string{spec.Description}
	collectSchemaText(input, input, &text, make(map[string]bool), 0)
	return discoveryTool{
		Name: spec.Name, Identifier: toolIdentifier(spec.Name), Sample: sample, SearchText: strings.Join(text, " "),
		Namespace: spec.Namespace, NamespaceDescription: spec.NamespaceDescription,
	}
}

func toolIdentifier(name string) string {
	var out strings.Builder
	for _, ch := range name {
		switch {
		case ch == '_' || ch == '$' || ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || out.Len() > 0 && ch >= '0' && ch <= '9':
			out.WriteRune(ch)
		default:
			out.WriteByte('_')
		}
	}
	return out.String()
}

func (t *scriptTool) inlineCatalog() string {
	queues := make(map[string][]string)
	var namespaces []string
	for _, name := range t.names {
		entry := t.tools[name]
		if entry.spec.CodemodeDeferred {
			continue
		}
		ns := entry.spec.Namespace
		if _, ok := queues[ns]; !ok {
			namespaces = append(namespaces, ns)
		}
		queues[ns] = append(queues[ns], name)
	}
	slices.Sort(namespaces)
	remaining := inlineCatalogTokens
	visible := make(map[string][]string)
	// Give each namespace a chance to show a declaration before showing its next one.
	for active := slices.Clone(namespaces); len(active) > 0; {
		next := active[:0]
		for _, ns := range active {
			name := queues[ns][0]
			entry := t.tools[name]
			section := "### " + toolIdentifier(name) + "\n" + entry.discovery.Sample
			if ns != "" && len(visible[ns]) == 0 {
				header := "## " + ns
				if entry.spec.NamespaceDescription != "" {
					header += "\n" + entry.spec.NamespaceDescription
				}
				section = header + "\n\n" + section
			}
			characters := 2
			for _, ch := range section {
				characters += utf16Chars(ch)
			}
			cost := (characters + charsPerToken - 1) / charsPerToken
			if cost > remaining {
				continue
			}
			remaining -= cost
			visible[ns] = append(visible[ns], section)
			queues[ns] = queues[ns][1:]
			if len(queues[ns]) > 0 {
				next = append(next, ns)
			}
		}
		active = next
	}
	var sections []string
	for _, ns := range namespaces {
		sections = append(sections, visible[ns]...)
	}
	if len(sections) == 0 {
		return ""
	}
	return "\n\nNested tools:\n\n" + strings.Join(sections, "\n\n")
}

func schemaRef(root any, ref string) any {
	if ref == "#" {
		return root
	}
	if !strings.HasPrefix(ref, "#/") {
		return nil
	}
	for _, segment := range strings.Split(ref[2:], "/") {
		segment, err := url.PathUnescape(segment)
		if err != nil {
			return nil
		}
		key := strings.NewReplacer("~1", "/", "~0", "~").Replace(segment)
		switch parent := root.(type) {
		case map[string]any:
			root = parent[key]
		case []any:
			index, err := strconv.Atoi(key)
			if err != nil || index < 0 || index >= len(parent) {
				return nil
			}
			root = parent[index]
		default:
			return nil
		}
	}
	return root
}

func schemaKeys(properties map[string]any) []string {
	keys := make([]string, 0, len(properties))
	for key := range properties {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func collectSchemaText(root, node any, text *[]string, seen map[string]bool, depth int) {
	schema, ok := node.(map[string]any)
	if !ok || depth >= maxSchemaDepth {
		return
	}
	if ref, ok := schema["$ref"].(string); ok && !seen[ref] {
		seen[ref] = true
		collectSchemaText(root, schemaRef(root, ref), text, seen, depth+1)
	}
	if description, ok := schema["description"].(string); ok {
		*text = append(*text, description)
	}
	properties, _ := schema["properties"].(map[string]any)
	for _, name := range schemaKeys(properties) {
		*text = append(*text, name)
		collectSchemaText(root, properties[name], text, seen, depth+1)
	}
	collectSchemaText(root, schema["items"], text, seen, depth+1)
	for _, key := range []string{"anyOf", "oneOf", "allOf"} {
		variants, _ := schema[key].([]any)
		for _, variant := range variants {
			collectSchemaText(root, variant, text, seen, depth+1)
		}
	}
}

type typeRenderer struct {
	strings.Builder
	root       any
	resolving  map[string]bool
	expansions int
}

func schemaType(schema any) string {
	renderer := typeRenderer{root: schema, resolving: make(map[string]bool)}
	renderer.render(schema, 0)
	if renderer.Len() > maxTypeChars {
		return "unknown"
	}
	return renderer.String()
}

func (r *typeRenderer) render(node any, depth int) {
	if r.Len() > maxTypeChars {
		return
	}
	if depth >= maxSchemaDepth {
		r.WriteString("unknown")
		return
	}
	if node == false {
		r.WriteString("never")
		return
	}
	schema, ok := node.(map[string]any)
	if !ok {
		r.WriteString("unknown")
		return
	}
	if ref, ok := schema["$ref"].(string); ok {
		if r.resolving[ref] || r.expansions == maxRefExpansions {
			r.WriteString("unknown")
			return
		}
		r.resolving[ref] = true
		r.expansions++
		r.render(schemaRef(r.root, ref), depth+1)
		delete(r.resolving, ref)
		return
	}
	if value, ok := schema["const"]; ok {
		r.literal(value)
		return
	}
	if values, ok := schema["enum"].([]any); ok && len(values) != 0 {
		for i, value := range values {
			if r.Len() > maxTypeChars {
				return
			}
			if i != 0 {
				r.WriteString(" | ")
			}
			r.literal(value)
		}
		return
	}
	for _, key := range []string{"anyOf", "oneOf", "allOf"} {
		if variants, ok := schema[key].([]any); ok && len(variants) != 0 {
			separator := " | "
			if key == "allOf" {
				separator = " & "
			}
			r.joinTypes(variants, separator, depth)
			return
		}
	}
	if types, ok := schema["type"].([]any); ok && len(types) > 0 {
		var variants []any
		for _, kind := range types {
			variant := make(map[string]any, len(schema))
			for key, value := range schema {
				variant[key] = value
			}
			variant["type"] = kind
			variants = append(variants, variant)
		}
		r.joinTypes(variants, " | ", depth)
		return
	}
	switch schema["type"] {
	case "integer", "number":
		r.WriteString("number")
	case "string", "boolean", "null":
		r.WriteString(schema["type"].(string))
	case "array":
		r.WriteString("Array<")
		r.render(schema["items"], depth+1)
		r.WriteByte('>')
	case "object", nil:
		r.objectType(schema, depth)
	default:
		r.WriteString("unknown")
	}
}

func (r *typeRenderer) objectType(schema map[string]any, depth int) {
	properties, _ := schema["properties"].(map[string]any)
	additional, hasAdditional := schema["additionalProperties"]
	if len(properties) == 0 {
		if hasAdditional && additional != false {
			r.WriteString("Record<string, ")
			r.render(additional, depth+1)
			r.WriteByte('>')
		} else if schema["type"] == "object" {
			r.WriteString("Record<string, unknown>")
		} else {
			r.WriteString("unknown")
		}
		return
	}
	required := make(map[string]bool)
	if names, ok := schema["required"].([]any); ok {
		for _, name := range names {
			if key, ok := name.(string); ok {
				required[key] = true
			}
		}
	}
	r.WriteString("{ ")
	for _, key := range schemaKeys(properties) {
		if r.Len() > maxTypeChars {
			return
		}
		if key != "" && toolIdentifier(key) == key {
			r.WriteString(key)
		} else {
			r.literal(key)
		}
		if !required[key] {
			r.WriteByte('?')
		}
		r.WriteString(": ")
		r.render(properties[key], depth+1)
		r.WriteString("; ")
	}
	if additional == true {
		r.WriteString("[key: string]: unknown; ")
	}
	r.WriteByte('}')
}

func (r *typeRenderer) joinTypes(variants []any, separator string, depth int) {
	r.WriteByte('(')
	for i, variant := range variants {
		if r.Len() > maxTypeChars {
			return
		}
		if i != 0 {
			r.WriteString(separator)
		}
		r.render(variant, depth+1)
	}
	r.WriteByte(')')
}

func (r *typeRenderer) literal(value any) {
	data, _ := json.Marshal(value)
	r.Write(data)
}
