// Package chord applies inline JSON operations shared by document edits and Pi import.
package chord

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
)

// MaxSafeInteger is the largest consecutive integer representable in JavaScript.
const MaxSafeInteger = 1<<53 - 1

// Pi's SQLite backend stores decoded Chord tuples with inline paths.
func Apply(root any, raw []byte) (any, error) {
	var ops []json.RawMessage
	if err := json.Unmarshal(raw, &ops); err != nil || ops == nil {
		return nil, fmt.Errorf("Chord delta must be an array")
	}
	for i, rawOp := range ops {
		op, err := Decode(rawOp)
		if err == nil {
			root, err = ApplyOp(root, op, false)
		}
		if err != nil {
			return nil, fmt.Errorf("Chord operation %d: %w", i+1, err)
		}
	}
	return root, nil
}

// ApplyOp applies a decoded tuple in place to an exclusively owned root.
func ApplyOp(root any, raw any, allowReservedKeys bool) (any, error) {
	op, ok := raw.([]any)
	if !ok || len(op) == 0 {
		return nil, fmt.Errorf("expected an operation tuple")
	}
	verb, _ := op[0].(string)
	var arity int
	switch verb {
	case "r", "d":
		arity = 2
	case "s", "a", "t", "m":
		arity = 3
	case "p":
		arity = 5
	default:
		return nil, fmt.Errorf("unsupported operation %q", verb)
	}
	if len(op) != arity {
		return nil, fmt.Errorf("%s expects %d tuple elements", verb, arity)
	}
	if verb == "r" {
		return op[1], nil
	}

	path, ok := op[1].([]any)
	arrayOp := verb == "p" || verb == "m"
	if !ok || (!arrayOp && len(path) == 0) {
		return nil, fmt.Errorf("%s requires an inline path", verb)
	}
	for _, segment := range path {
		if name, ok := segment.(string); ok {
			if !allowReservedKeys {
				switch name {
				case "__proto__", "constructor", "prototype":
					return nil, fmt.Errorf("unsafe path segment %q", name)
				}
			}
		} else if _, err := Index(segment); err != nil {
			return nil, fmt.Errorf("invalid path segment %v", segment)
		}
	}
	parentPath := path
	if !arrayOp {
		parentPath = path[:len(path)-1]
	}
	next, err := editChordPath(root, parentPath, func(parent any) (any, error) {
		if arrayOp {
			return editChordArray(parent, op, verb)
		}
		return editChordMember(parent, path[len(path)-1], op, verb)
	})
	if err != nil {
		return nil, fmt.Errorf("%s at %v: %w", verb, path, err)
	}
	return next, nil
}

// Return each edited container so resizing an array also updates its parent.
func editChordPath(node any, path []any, edit func(any) (any, error)) (any, error) {
	if len(path) == 0 {
		return edit(node)
	}
	switch node := node.(type) {
	case map[string]any:
		key := chordObjectKey(path[0])
		child, ok := node[key]
		if !ok {
			break
		}
		next, err := editChordPath(child, path[1:], edit)
		if err != nil {
			return nil, err
		}
		node[key] = next
		return node, nil
	case []any:
		i, err := Index(path[0])
		if err != nil || i >= len(node) {
			break
		}
		next, err := editChordPath(node[i], path[1:], edit)
		if err != nil {
			return nil, err
		}
		node[i] = next
		return node, nil
	}
	return nil, fmt.Errorf("unresolvable path segment %v", path[0])
}

func editChordMember(parent, segment any, op []any, verb string) (any, error) {
	switch node := parent.(type) {
	case map[string]any:
		key := chordObjectKey(segment)
		if verb == "d" {
			delete(node, key)
			return node, nil
		}
		value, err := chordMemberValue(node[key], op, verb)
		if err != nil {
			return nil, err
		}
		node[key] = value
		return node, nil
	case []any:
		i, err := Index(segment)
		if err != nil || i > len(node) || (i == len(node) && verb != "s") {
			return nil, fmt.Errorf("invalid array index %v", segment)
		}
		switch {
		case verb == "d":
			return slices.Delete(node, i, i+1), nil
		case i == len(node):
			return append(node, op[2]), nil
		default:
			value, err := chordMemberValue(node[i], op, verb)
			if err != nil {
				return nil, err
			}
			node[i] = value
			return node, nil
		}
	default:
		return nil, fmt.Errorf("expected an object or array")
	}
}

func chordMemberValue(current any, op []any, verb string) (any, error) {
	if verb == "s" {
		return op[2], nil
	}
	value, ok := current.(string)
	if !ok {
		return nil, fmt.Errorf("expected a string target")
	}
	if verb == "a" {
		suffix, ok := op[2].(string)
		if !ok {
			return nil, fmt.Errorf("expected a string suffix")
		}
		return value + suffix, nil
	}
	count, err := Index(op[2])
	if err != nil {
		return nil, err
	}
	// JavaScript slice counts UTF-16 code units.
	for offset, char := range value {
		if count == 0 {
			return value[offset:], nil
		}
		count -= utf16.RuneLen(char)
		if count < 0 {
			return nil, fmt.Errorf("unsupported truncation creates a lone UTF-16 surrogate")
		}
	}
	return "", nil
}

func editChordArray(target any, op []any, verb string) (any, error) {
	array, ok := target.([]any)
	if !ok {
		return nil, fmt.Errorf("expected an array target")
	}
	if verb == "m" {
		permutation, ok := op[2].([]any)
		if !ok || len(permutation) != len(array) {
			return nil, fmt.Errorf("permutation length must match the array")
		}
		next := make([]any, len(array))
		seen := make([]bool, len(array))
		for i, item := range permutation {
			index, err := Index(item)
			if err != nil || index >= len(array) || seen[index] {
				return nil, fmt.Errorf("permutation must be a bijection")
			}
			seen[index] = true
			next[i] = array[index]
		}
		return next, nil
	}
	index, err := Index(op[2])
	if err != nil {
		return nil, err
	}
	remove, err := Index(op[3])
	if err != nil {
		return nil, err
	}
	items, ok := op[4].([]any)
	if !ok {
		return nil, fmt.Errorf("splice items must be an array")
	}
	start := min(index, len(array))
	end := start + min(remove, len(array)-start)
	return slices.Replace(array, start, end, items...), nil
}

// Index validates a decoded nonnegative JavaScript-safe integer.
func Index(value any) (int, error) {
	if number, ok := value.(json.Number); ok {
		if index, err := number.Float64(); err == nil && index >= 0 && index <= MaxSafeInteger && index == float64(int(index)) {
			return int(index), nil
		}
	}
	return 0, fmt.Errorf("expected a nonnegative safe integer, got %v", value)
}

func chordObjectKey(segment any) string {
	if key, ok := segment.(string); ok {
		return key
	}
	index, _ := Index(segment)
	return strconv.Itoa(index)
}

// Decode validates JSON and preserves numeric tokens.
func Decode(raw []byte) (any, error) {
	if !json.Valid(raw) || !utf8.Valid(raw) {
		return nil, fmt.Errorf("invalid JSON")
	}
	// encoding/json silently replaces escaped lone surrogates. Reject them
	// before decoding so the value and object keys stay faithful to Pi.
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		i++
		if raw[i] != 'u' {
			continue
		}
		first, _ := strconv.ParseUint(string(raw[i+1:i+5]), 16, 16)
		i += 4
		switch {
		case first >= 0xD800 && first <= 0xDBFF:
			if i+6 >= len(raw) || raw[i+1] != '\\' || raw[i+2] != 'u' {
				return nil, fmt.Errorf("unsupported lone UTF-16 surrogate")
			}
			second, err := strconv.ParseUint(string(raw[i+3:i+7]), 16, 16)
			if err != nil || second < 0xDC00 || second > 0xDFFF {
				return nil, fmt.Errorf("unsupported lone UTF-16 surrogate")
			}
			i += 6
		case first >= 0xDC00 && first <= 0xDFFF:
			return nil, fmt.Errorf("unsupported lone UTF-16 surrogate")
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	err := decoder.Decode(&value)
	return value, err
}
