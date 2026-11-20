package session

import (
	"encoding/json"
	"time"
)

// TranscriptMetadata identifies a saved conversation and its original workspace.
type TranscriptMetadata struct {
	ID        string    `json:"id"`
	CWD       string    `json:"cwd"`
	Timestamp time.Time `json:"timestamp"`
}

const transcriptHeaderType = "gopi-session"

type transcriptHeader struct {
	Type string `json:"type"`
	TranscriptMetadata
}

// EncodeTranscriptHeader writes the native JSONL metadata record.
func EncodeTranscriptHeader(encoder *json.Encoder, metadata TranscriptMetadata) error {
	return encoder.Encode(transcriptHeader{Type: transcriptHeaderType, TranscriptMetadata: metadata})
}

// DecodeTranscriptHeader reads native and Pi JSONL headers. The boolean
// reports whether the record belongs to the native JSONL journal.
func DecodeTranscriptHeader(line []byte) (TranscriptMetadata, bool) {
	var header transcriptHeader
	if json.Unmarshal(line, &header) != nil {
		return TranscriptMetadata{}, false
	}
	switch header.Type {
	case transcriptHeaderType:
		return header.TranscriptMetadata, true
	case "session":
		return header.TranscriptMetadata, false
	default:
		return TranscriptMetadata{}, false
	}
}
