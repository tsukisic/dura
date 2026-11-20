package durablesession

import (
	"context"
	"errors"

	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/session"
)

// SeedTranscript initializes an empty SQLite transcript from entries in append
// order. The caller supplies the same config that it will use when opening it.
func SeedTranscript(ctx context.Context, path string, config session.Config, entries []session.Entry) error {
	config.Tools = nil
	history, err := session.OpenStore(ctx, historyStore{entries: entries}, config)
	if err != nil {
		return err
	}
	rt, err := durable.Open(path)
	if err != nil {
		return err
	}
	err = seedTranscript(ctx, rt, history.Entries(), session.TranscriptMetadata{})
	return errors.Join(err, rt.Close())
}

// SeedTranscriptInto initializes an empty runtime's transcript without a provider.
func SeedTranscriptInto(ctx context.Context, rt *durable.Runtime, entries []session.Entry) error {
	return SeedTranscriptWithMetadata(ctx, rt, entries, session.TranscriptMetadata{})
}

// SeedTranscriptWithMetadata initializes transcript entries and identity together.
func SeedTranscriptWithMetadata(ctx context.Context, rt *durable.Runtime, entries []session.Entry, metadata session.TranscriptMetadata) error {
	if err := session.ValidateEntries(ctx, entries); err != nil {
		return err
	}
	return seedTranscript(ctx, rt, entries, metadata)
}

func seedTranscript(ctx context.Context, rt *durable.Runtime, entries []session.Entry, metadata session.TranscriptMetadata) error {
	return rt.Transaction(ctx, func(tx *durable.Tx) error {
		if _, err := tx.Document(stateDocument); err == nil {
			return session.ErrStoreConflict
		} else if !errors.Is(err, durable.ErrNotFound) {
			return err
		}
		if metadata != (session.TranscriptMetadata{}) {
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
