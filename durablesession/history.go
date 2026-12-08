package durablesession

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

// Entries returns all transcript entries in append order, including other branches.
func (s *Session) Entries() []transcript.Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return transcript.CloneEntries(s.entries)
}

// Head returns the active branch tip. The empty string denotes the root.
func (s *Session) Head() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.head()
}

func (s *Session) head() string {
	if len(s.entries) == 0 {
		return ""
	}
	return s.entries[len(s.entries)-1].ID
}

func (s *Session) branchModel() string {
	if model := transcript.BranchModel(s.entries, s.head()); model != "" {
		return model
	}
	return s.baseModel
}

// TranscriptStateSnapshot holds a point-in-time consistent view of a session's
// transcript entries, active branch head, active branch ID, and projected
// messages captured under a single lock.
type TranscriptStateSnapshot struct {
	Entries        []transcript.Entry
	Head           string
	ActiveBranchID string
	Messages       []agent.Message
}

// TranscriptStateSnapshot atomically captures Entries, Head, ActiveBranchID,
// and Messages under s.mu so readers never mix two points in time.
func (s *Session) TranscriptStateSnapshot() TranscriptStateSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries := transcript.CloneEntries(s.entries)
	head := s.head()
	msgs := make([]agent.Message, len(s.messages))
	for i, m := range s.messages {
		msgs[i] = transcript.CloneMessage(m)
	}
	return TranscriptStateSnapshot{
		Entries:        entries,
		Head:           head,
		ActiveBranchID: transcript.ActiveBranchID(entries, head),
		Messages:       msgs,
	}
}

// Fork creates a new active branch at entryID. An empty ID selects the root.
func (s *Session) Fork(ctx context.Context, entryID string) error {
	return s.fork(ctx, false, "", entryID)
}

// ForkFrom creates a new active branch at entryID only if the current active
// branch head matches expectedHead, returning transcript.ErrStoreConflict
// otherwise.
func (s *Session) ForkFrom(ctx context.Context, expectedHead, entryID string) error {
	return s.fork(ctx, true, expectedHead, entryID)
}

func (s *Session) fork(ctx context.Context, checkExpected bool, expectedHead, entryID string) (err error) {
	op, _, err := s.begin(ctx, true)
	if err != nil {
		return err
	}
	end := agent.Event{Type: agent.EventBranchChanged}
	defer func() { err = s.endOperation(op, end, err) }()

	tree, err := s.historyTree(op.ctx)
	if err != nil {
		return err
	}
	if checkExpected && tree.Head() != expectedHead {
		return transcript.ErrStoreConflict
	}
	entry := transcript.ForkEntry(entryID)
	end.EntryID, err = s.appendHistoryEntry(op.ctx, tree, entry)
	return err
}

// AppendRecalledContext atomically appends a clean user/assistant transcript pair
// ("/recall <query>" + synthesized <dura-memory> summary) on the active branch
// while the session is idle, preserving strict role alternation across providers
// and allowing subsequent turns and /rewind to see the injected memory context.
func (s *Session) AppendRecalledContext(ctx context.Context, query, summary string) (err error) {
	query = strings.TrimSpace(query)
	summary = strings.TrimSpace(summary)
	if query == "" {
		return errors.New("recall query is empty")
	}
	if summary == "" {
		return errors.New("recall summary is empty")
	}
	op, _, err := s.begin(ctx, true)
	if err != nil {
		return err
	}
	defer func() { err = s.endOperation(op, agent.Event{}, err) }()

	tree, err := s.historyTree(op.ctx)
	if err != nil {
		return err
	}
	previousID := tree.Head()
	activeMsgs := tree.Messages()
	batch := incompleteToolResults(activeMsgs)
	if len(batch) == 0 && len(activeMsgs) > 0 && activeMsgs[len(activeMsgs)-1].Role == "user" {
		// Active leaf is already an unanswered user message (for example right
		// after rewinding onto a user entry): append only the assistant recall
		// entry so we never create two consecutive user messages.
		batch = append(batch, transcript.MessageEntry(textMessage("assistant", summary)))
	} else {
		batch = append(batch,
			transcript.MessageEntry(textMessage("user", "/recall "+query)),
			transcript.MessageEntry(textMessage("assistant", summary)),
		)
	}

	now := time.Now().UTC()
	parentID := previousID
	for i := range batch {
		batch[i].ID = rand.Text()
		batch[i].Time = now
		batch[i].ParentID = parentID
		parentID = batch[i].ID
	}

	checkTree, err := transcript.NewTree(op.ctx, tree.Entries())
	if err != nil {
		return err
	}
	for _, entry := range batch {
		if err := checkTree.ValidateAppend(entry); err != nil {
			return err
		}
		checkTree.AppendValidated(entry)
	}

	s.transcriptMu.Lock()
	defer s.transcriptMu.Unlock()
	if err := s.rt.Transaction(op.ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if state.Active != 0 {
			return sdk.ErrBusy
		}
		if state.head() != previousID {
			return transcript.ErrStoreConflict
		}
		state.NextModel = ""
		for i := range batch {
			if err := appendEntry(tx, &state, &batch[i]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("append recalled context: %w", err)
	}

	for _, entry := range batch {
		tree.AppendValidated(entry)
	}
	messages := tree.Messages()
	s.mu.Lock()
	s.entries = append(s.entries, batch...)
	s.messages = messages
	s.model = s.branchModel()
	s.mu.Unlock()
	return nil
}

// Compact summarizes older context with the current model and retains at least
// keepLast recent messages, preserving complete tool-call groups.
func (s *Session) Compact(ctx context.Context, keepLast int) error {
	return s.startManualCompaction(ctx, keepLast)
}

func (s *Session) historyTree(ctx context.Context) (*transcript.Tree, error) {
	s.mu.Lock()
	entries := slices.Clone(s.entries)
	s.mu.Unlock()
	return transcript.NewTree(ctx, entries)
}

func (s *Session) appendHistoryEntry(ctx context.Context, tree *transcript.Tree, entry transcript.Entry) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	previousID := tree.Head()
	entry.ID = rand.Text()
	entry.Time = time.Now().UTC()
	if entry.Type == transcript.EntryMessage {
		entry.ParentID = previousID
	}
	if err := tree.ValidateAppend(entry); err != nil {
		return "", err
	}
	s.transcriptMu.Lock()
	defer s.transcriptMu.Unlock()
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if state.Active != 0 {
			return sdk.ErrBusy
		}
		if state.head() != previousID {
			return transcript.ErrStoreConflict
		}
		state.NextModel = ""
		return appendEntry(tx, &state, &entry)
	})
	if err != nil {
		return "", fmt.Errorf("append session entry: %w", err)
	}
	tree.AppendValidated(entry)
	messages := tree.Messages()
	s.mu.Lock()
	s.entries = append(s.entries, entry)
	s.messages = messages
	s.model = s.branchModel()
	s.mu.Unlock()
	return entry.ID, nil
}

// A fork can end inside a tool batch. Close the inherited exchange with
// unknown outcomes before appending the new prompt.
func incompleteToolResults(messages []agent.Message) []transcript.Entry {
	var entries []transcript.Entry
	for _, block := range transcript.PendingToolCalls(messages) {
		message := toolError(block.ID, "no tool result was recorded on this branch. Verify its outcome before repeating it")
		entries = append(entries, transcript.MessageEntry(message))
	}
	return entries
}
