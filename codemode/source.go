package codemode

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
)

const optionsPrefix = "// @options:"

const sourceGrammar = `start: options_source | plain_source
options_source: OPTIONS_LINE NEWLINE SOURCE
plain_source: SOURCE

OPTIONS_LINE: /[ \t]*\/\/ @options:[^\r\n]*/
NEWLINE: /\r?\n/
SOURCE: /[\s\S]+/
`

type sourceOptions struct {
	timeout         int
	explicitTimeout bool
	maxTokens       int
}

func parseSource(source string) (string, sourceOptions, error) {
	options := sourceOptions{timeout: 30_000, maxTokens: defaultOutputTokens}
	if strings.TrimSpace(source) == "" {
		return "", options, errors.New("codemode: expected non-empty JavaScript source")
	}
	lines := strings.Split(source, "\n")
	for index, line := range lines[1:] {
		if strings.HasPrefix(strings.TrimLeft(line, " \t"), optionsPrefix) {
			return "", options, fmt.Errorf("codemode: @options must be the first line, found on line %d", index+2)
		}
	}
	directive, ok := strings.CutPrefix(strings.TrimLeft(lines[0], " \t"), optionsPrefix)
	if !ok {
		return source, options, nil
	}
	code := source[len(lines[0]):]
	if strings.TrimSpace(code) == "" {
		return "", options, errors.New("codemode: @options must be followed by JavaScript source")
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal([]byte(directive), &fields) != nil || fields == nil {
		return "", options, errors.New("codemode: @options must be a JSON object")
	}
	for name, raw := range fields {
		var value *float64
		if name != "timeout_ms" && name != "max_output_tokens" {
			return "", options, fmt.Errorf("codemode: unknown @options field %q", name)
		}
		if json.Unmarshal(raw, &value) != nil || value == nil || *value < 0 || *value > 1<<53-1 || math.Trunc(*value) != *value {
			return "", options, fmt.Errorf("codemode: @options %s must be a non-negative safe integer", name)
		}
		switch name {
		case "timeout_ms":
			if *value < 1 || *value > maxTimeoutMS {
				return "", options, fmt.Errorf("codemode: timeout_ms must be between 1 and %d", maxTimeoutMS)
			}
			options.timeout, options.explicitTimeout = int(*value), true
		case "max_output_tokens":
			options.maxTokens = int(min(*value, maxOutputChars))
		}
	}
	return code, options, nil
}
