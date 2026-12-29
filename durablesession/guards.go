package durablesession

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"

	"github.com/tsukisic/dura/durable"
)

// canonicalToolArguments renders tool arguments with stable JSON key ordering
// and no insignificant whitespace so repeated equivalent calls share a signature.
func canonicalToolArguments(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "{}"
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return string(trimmed)
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return string(trimmed)
	}
	return string(canonical)
}

// toolRoundFailureSignature returns a deterministic signature for a round in
// which every tool call actually executed and settled with an error. It returns
// allFailed=false when the round made no calls, any call succeeded, or any call
// was denied, skipped, canceled, interrupted, or synthesized without a real
// tool result.
func toolRoundFailureSignature(tx *durable.Tx, turn turnState) (signature string, allFailed bool, err error) {
	if len(turn.Calls) == 0 {
		return "", false, nil
	}
	calls := make([]string, 0, len(turn.Calls))
	for index, call := range turn.Calls {
		receipt, meta, err := roundToolReceiptWithMeta(tx, turn, index)
		if err != nil {
			return "", false, err
		}
		if receipt.Status == durable.Canceled || meta.PreToolDenied || meta.Skipped || meta.Interrupted ||
			meta.SyntheticError || receipt.Result == nil || !receipt.Result.IsError {
			return "", false, nil
		}
		args := meta.EffectiveArgs
		if len(args) == 0 {
			args = toolArguments(call)
		}
		calls = append(calls, call.Block.Name+"\x00"+canonicalToolArguments(args))
	}
	slices.Sort(calls)
	sum := sha256.Sum256([]byte(strings.Join(calls, "\x01")))
	return hex.EncodeToString(sum[:]), true, nil
}
