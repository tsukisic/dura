package durablesession

import (
	"context"
	"errors"

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

// SeedTranscript initializes an empty SQLite transcript from entries in append
// order. The caller supplies the same config that it will use when opening it.
func SeedTranscript(ctx context.Context, path string, config sdk.Config, entries []transcript.Entry) error {
	if _, err := executionControls(config); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := transcript.ValidateEntries(ctx, entries); err != nil {
		return err
	}
	rt, err := durable.Open(path)
	if err != nil {
		return err
	}
	err = seedTranscript(ctx, rt, entries, transcript.TranscriptMetadata{})
	return errors.Join(err, rt.Close())
}

// SeedTranscriptInto initializes an empty runtime's transcript without a provider.
func SeedTranscriptInto(ctx context.Context, rt *durable.Runtime, entries []transcript.Entry) error {
	return SeedTranscriptWithMetadata(ctx, rt, entries, transcript.TranscriptMetadata{})
}

// SeedTranscriptWithMetadata initializes transcript entries and identity together.
func SeedTranscriptWithMetadata(ctx context.Context, rt *durable.Runtime, entries []transcript.Entry, metadata transcript.TranscriptMetadata) error {
	if err := transcript.ValidateEntries(ctx, entries); err != nil {
		return err
	}
	return seedTranscript(ctx, rt, entries, metadata)
}

func seedTranscript(ctx context.Context, rt *durable.Runtime, entries []transcript.Entry, metadata transcript.TranscriptMetadata) error {
	return rt.Transaction(ctx, func(tx *durable.Tx) error {
		if _, err := tx.Document(stateDocument); err == nil {
			return transcript.ErrStoreConflict
		} else if !errors.Is(err, durable.ErrNotFound) {
			return err
		}
		if metadata != (transcript.TranscriptMetadata{}) {
			if err := tx.PutDocument(transcriptMetadataDocument, metadata); err != nil {
				return err
			}
		}
		state := persistedState{}
		for _, entry := range entries {
			if err := appendEntry(tx, &state, &entry); err != nil {
				return err
			}
		}
		if len(entries) == 0 {
			return tx.PutDocument(stateDocument, state)
		}
		return nil
	})
}
