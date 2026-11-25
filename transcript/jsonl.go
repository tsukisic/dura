package transcript

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// ReadEntries decodes complete JSONL records and skips the optional native
// header. The caller owns file locking and can use ValidateEntries to check
// the decoded transcript before projecting it.
func ReadEntries(ctx context.Context, input io.Reader) ([]Entry, error) {
	reader := bufio.NewReader(input)
	var entries []Entry
	for lineNumber := 1; ; lineNumber++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		line, err := reader.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			// A line without its terminating newline was interrupted in flight.
			return entries, nil
		}
		if err != nil {
			return nil, err
		}
		if lineNumber == 1 {
			if _, native := DecodeTranscriptHeader(line); native {
				continue
			}
		}
		var entry Entry
		if err := json.Unmarshal(line, &entry); err != nil {
			return nil, fmt.Errorf("session JSONL line %d: %w", lineNumber, err)
		}
		entries = append(entries, entry)
	}
}
