package session

import (
	"context"
	"encoding/json"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/transcript"
)

// These aliases preserve the session API for callers of the ordinary engine.
type (
	Config               = sdk.Config
	Controls             = sdk.Controls
	AutoCompactionConfig = sdk.AutoCompactionConfig
	Queue                = sdk.Queue
	QueueMode            = sdk.QueueMode

	Entry              = transcript.Entry
	EntryType          = transcript.EntryType
	BranchContext      = transcript.BranchContext
	ContextMessage     = transcript.ContextMessage
	Compaction         = transcript.Compaction
	BranchSummary      = transcript.BranchSummary
	TranscriptMetadata = transcript.TranscriptMetadata
	BashRecord         = transcript.BashRecord
	BashResult         = transcript.BashResult
	TreeOptions        = transcript.TreeOptions
)

const (
	QueueAll        = sdk.QueueAll
	QueueOne        = sdk.QueueOne
	MaxModelRetries = sdk.MaxModelRetries

	EntryMessage       = transcript.EntryMessage
	EntryCompaction    = transcript.EntryCompaction
	EntryBranch        = transcript.EntryBranch
	EntryBranchSummary = transcript.EntryBranchSummary
	BashRole           = transcript.BashRole
)

var (
	ErrBusy             = sdk.ErrBusy
	ErrIdle             = sdk.ErrIdle
	ErrStoreConflict    = transcript.ErrStoreConflict
	ErrNothingToCompact = transcript.ErrNothingToCompact
	ErrContextOverflow  = transcript.ErrContextOverflow
)

func NewControls(autoRetry bool) *Controls { return sdk.NewControls(autoRetry) }

func QueueText(steering, followUp []agent.Message) Queue {
	return sdk.QueueText(steering, followUp)
}

func TakeQueued(queue *[]agent.Message, mode string) []agent.Message {
	return sdk.TakeQueued(queue, mode)
}

func ValidateEntries(ctx context.Context, entries []Entry) error {
	return transcript.ValidateEntries(ctx, entries)
}

func Branch(entries []Entry, head string) ([]Entry, error) { return transcript.Branch(entries, head) }

func BranchModel(entries []Entry, head string) string { return transcript.BranchModel(entries, head) }

func MessageEntry(message agent.Message) Entry { return transcript.MessageEntry(message) }

func ProjectMessage(message agent.Message) (agent.Message, bool) {
	return transcript.ProjectMessage(message)
}

func EncodeTranscriptHeader(encoder *json.Encoder, metadata TranscriptMetadata) error {
	return transcript.EncodeTranscriptHeader(encoder, metadata)
}

func DecodeTranscriptHeader(line []byte) (TranscriptMetadata, bool) {
	return transcript.DecodeTranscriptHeader(line)
}

func DecodeBash(message agent.Message) (BashRecord, bool) { return transcript.DecodeBash(message) }

func WithCompactionReason(ctx context.Context, reason string) context.Context {
	return transcript.WithCompactionReason(ctx, reason)
}

func WithCompactionInstructions(ctx context.Context, instructions string) context.Context {
	return transcript.WithCompactionInstructions(ctx, instructions)
}

func CompactionOptions(ctx context.Context) (reason, instructions string) {
	return transcript.CompactionOptions(ctx)
}

func EstimateInputTokens(request agent.Request) int { return transcript.EstimateInputTokens(request) }

func IsContextOverflow(err error) bool { return transcript.IsContextOverflow(err) }

func ContextOverflowReason(reason string) bool { return transcript.ContextOverflowReason(reason) }

func OverflowRecoveryFailed(err error) agent.Event { return transcript.OverflowRecoveryFailed(err) }
