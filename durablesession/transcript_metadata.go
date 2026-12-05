package durablesession

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/transcript"
)

var transcriptMetadataDocument = durable.DocumentDefinition{Key: "gopi.conversation.metadata", Version: 1}

// ReadTranscriptMetadata reads saved SQLite identity without opening the scheduler.
func ReadTranscriptMetadata(ctx context.Context, path string) (metadata transcript.TranscriptMetadata, err error) {
	err = durable.ReadSnapshot(ctx, path, func(document func(durable.DocumentDefinition) (durable.Document, error)) error {
		doc, err := document(transcriptMetadataDocument)
		if errors.Is(err, durable.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return json.Unmarshal(doc.Value, &metadata)
	})
	return metadata, err
}

// SetTranscriptMetadata writes gopi.conversation.metadata if not yet populated.
func (s *Session) SetTranscriptMetadata(ctx context.Context, meta transcript.TranscriptMetadata) error {
	return s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		if doc, err := tx.Document(transcriptMetadataDocument); err == nil {
			var existing transcript.TranscriptMetadata
			if json.Unmarshal(doc.Value, &existing) == nil && existing.CWD != "" {
				return nil
			}
		} else if !errors.Is(err, durable.ErrNotFound) {
			return err
		}
		return tx.PutDocument(transcriptMetadataDocument, meta)
	})
}
