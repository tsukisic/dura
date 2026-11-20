package pidurable

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/tsukisic/gopi/durable"
)

var documentArchiveDefinition = durable.DocumentDefinition{Key: "pidurable:documents", Version: 1}

// ImportedDocument describes a source incarnation. The historical task or
// conversation owner is identified by Scope.OwnerID.
type ImportedDocument struct {
	SourceID int64               `json:"sourceId"`
	Kind     string              `json:"kind"`
	Key      *string             `json:"key,omitempty"`
	Scope    SourceDocumentScope `json:"scope"`
	History  string              `json:"history,omitempty"`
	Fork     string              `json:"fork,omitempty"`
	// CreatedAt and RetiredAt are source commit sequences.
	CreatedAt int64 `json:"createdAt"`
	RetiredAt int64 `json:"retiredAt,omitempty"`
	// DurableKey addresses the native Go revisions. An empty key indicates
	// that Pi retained the record of retirement after removing its content.
	DurableKey string `json:"durableKey,omitempty"`
}

// SourceDocumentScope records the source address. OwnerID is a Pi conversation
// or task ID, or zero for session scope.
type SourceDocumentScope struct {
	Kind    string `json:"kind"`
	OwnerID int64  `json:"ownerId,omitempty"`
}

// ImportedDocumentRevision pairs a native revision with its source batch.
type ImportedDocumentRevision struct {
	SourceID     int64
	SourceCommit int64
	Kind         string
	// Content is the exact SQLite text: the checkpoint object for base or
	// the ordered array of decoded Chord operations for delta.
	Content  string
	Document durable.Document
}

// ImportedDocumentCommit describes an original commit with archived document
// events. Commit zero indicates that Pi retained only lifecycle metadata for
// this commit. SourceIDs include creations, revisions, and retirements.
type ImportedDocumentCommit struct {
	SourceCommit int64
	Commit       durable.CommitSeq
	SourceIDs    []int64
}

type documentArchiveEntry struct {
	ImportedDocument
	Revisions []archivedDocumentRevision `json:"revisions,omitempty"`
}

type archivedDocumentRevision struct {
	SourceCommit int64  `json:"sourceCommit"`
	Kind         string `json:"kind"`
	Version      int    `json:"version"`
	Content      string `json:"content"`
}

type documentArchive struct {
	Documents []documentArchiveEntry   `json:"documents"`
	Commits   []ImportedDocumentCommit `json:"commits"`
}

// ImportedDocuments lists source records in source-ID order.
func ImportedDocuments(ctx context.Context, runtime *durable.Runtime) ([]ImportedDocument, error) {
	archive, err := readDocumentArchive(ctx, runtime)
	if err != nil {
		return nil, err
	}
	documents := make([]ImportedDocument, 0, len(archive.Documents))
	for _, document := range archive.Documents {
		documents = append(documents, document.ImportedDocument)
	}
	return documents, nil
}

// ImportedDocumentRevisions returns every retained source revision in commit
// order, with its original content and materialized native revision.
func ImportedDocumentRevisions(ctx context.Context, runtime *durable.Runtime, sourceID int64) ([]ImportedDocumentRevision, error) {
	archive, err := readDocumentArchive(ctx, runtime)
	if err != nil {
		return nil, err
	}
	index := sort.Search(len(archive.Documents), func(i int) bool { return archive.Documents[i].SourceID >= sourceID })
	if index == len(archive.Documents) || archive.Documents[index].SourceID != sourceID {
		return nil, fmt.Errorf("pidurable: source document %d: %w", sourceID, durable.ErrNotFound)
	}
	entry := archive.Documents[index]
	revisions := make([]ImportedDocumentRevision, 0, len(entry.Revisions))
	for i, revision := range entry.Revisions {
		def := durable.DocumentDefinition{Key: entry.DurableKey, Version: revision.Version}
		stored, err := runtime.SnapshotAt(ctx, def, int64(i+1))
		if err != nil {
			return nil, fmt.Errorf("pidurable: source document %d commit %d: %w", sourceID, revision.SourceCommit, err)
		}
		revisions = append(revisions, ImportedDocumentRevision{
			SourceID: sourceID, SourceCommit: revision.SourceCommit,
			Kind: revision.Kind, Content: revision.Content, Document: stored,
		})
	}
	return revisions, nil
}

// ImportedDocumentCommits lists retained document events grouped by source
// commit, in the original order.
func ImportedDocumentCommits(ctx context.Context, runtime *durable.Runtime) ([]ImportedDocumentCommit, error) {
	archive, err := readDocumentArchive(ctx, runtime)
	return archive.Commits, err
}

func readDocumentArchive(ctx context.Context, runtime *durable.Runtime) (documentArchive, error) {
	stored, err := runtime.Snapshot(ctx, documentArchiveDefinition)
	if err != nil {
		return documentArchive{}, err
	}
	var archive documentArchive
	err = json.Unmarshal(stored.Value, &archive)
	return archive, err
}
