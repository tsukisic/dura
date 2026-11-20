package durable

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	"github.com/tsukisic/gopi/internal/chord"
)

// A write covers a subtree or a range of array indices under Path. A
// length-changing edit covers the suffix whose positions may change.
type patchWrite struct {
	Path  []string         `json:"path,omitempty"`
	Range *patchIndexRange `json:"range,omitempty"`
}

type patchIndexRange struct {
	Start int `json:"start"`
	End   int `json:"end,omitempty"` // Exclusive. Zero means through the end, including future positions.
}

// editWrite interprets an operation in the draft's current coordinates. The
// shared applier subsequently validates the operation before it is recorded.
func editWrite(root any, op []any) (patchWrite, bool) {
	verb := op[0].(string)
	if verb == "r" {
		return patchWrite{}, false
	}
	segments, _ := op[1].([]any)
	path := make([]string, 0, len(segments))
	node := root
	for pos, segment := range segments {
		switch value := segment.(type) {
		case string:
			path = append(path, value)
			object, _ := node.(map[string]any)
			node = object[value]
		case json.Number:
			index, err := chord.Index(value)
			if err != nil {
				return patchWrite{}, false
			}
			if array, ok := node.([]any); ok {
				if pos == len(segments)-1 && (verb == "d" || verb == "s" && index == len(array)) {
					return patchWrite{Path: path, Range: &patchIndexRange{Start: index}}, false
				}
				if index >= len(array) {
					return patchWrite{}, false
				}
				node = array[index]
			} else {
				object, _ := node.(map[string]any)
				node = object[strconv.Itoa(index)]
			}
			path = append(path, strconv.Itoa(index))
		}
	}
	if verb == "p" {
		array, ok := node.([]any)
		if !ok {
			return patchWrite{}, false
		}
		index, indexErr := chord.Index(op[2])
		remove, removeErr := chord.Index(op[3])
		if indexErr != nil || removeErr != nil {
			return patchWrite{}, false
		}
		index = min(index, len(array))
		remove = min(remove, len(array)-index)
		// Replay the captured bounds even if a concurrent, disjoint edit
		// extends the array after the removed range.
		op[2] = json.Number(strconv.Itoa(index))
		op[3] = json.Number(strconv.Itoa(remove))
		insert := len(op[4].([]any))
		if remove == 0 && insert == 0 {
			return patchWrite{}, true
		}
		span := &patchIndexRange{Start: index}
		if remove == insert {
			span.End = index + remove
		}
		return patchWrite{Path: path, Range: span}, false
	}
	return patchWrite{Path: path}, verb == "a" && op[2] == "" || verb == "t" && op[2] == json.Number("0")
}

func (r patchIndexRange) contains(index int) bool {
	return index >= r.Start && (r.End == 0 || index < r.End)
}

func overlappingWrite(left, right patchWrite) ([]string, bool) {
	n := min(len(left.Path), len(right.Path))
	if !slices.Equal(left.Path[:n], right.Path[:n]) {
		return nil, false
	}
	if len(left.Path) > n {
		left, right = right, left
	}
	if left.Range == nil {
		return left.Path, true
	}
	if len(right.Path) > n {
		index, err := strconv.Atoi(right.Path[n])
		return right.Path[:n+1], err == nil && left.Range.contains(index)
	}
	if right.Range == nil {
		return right.Path, true
	}
	index := max(left.Range.Start, right.Range.Start)
	if left.Range.contains(index) && right.Range.contains(index) {
		return append(slices.Clone(left.Path), strconv.Itoa(index)), true
	}
	return nil, false
}

func documentPointer(path []string) string {
	var pointer strings.Builder
	for _, segment := range path {
		pointer.WriteByte('/')
		pointer.WriteString(strings.ReplaceAll(strings.ReplaceAll(segment, "~", "~0"), "/", "~1"))
	}
	return pointer.String()
}
