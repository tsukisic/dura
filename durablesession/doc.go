// Package durablesession implements sdk.Conversation with SQLite-backed
// generation tasks. It accepts the same sdk.Config, agent.Provider,
// and agent.Tool implementations as the in-memory engine.
//
//	s, err := durablesession.Open(ctx, path, config)
//	if err != nil {
//	    return err
//	}
//	defer s.Close()
//	unsubscribe := s.Subscribe(handleEvent)
//	defer unsubscribe()
//	if err := s.Resume(ctx); err != nil {
//	    return err
//	}
//	return s.Prompt(ctx, text)
//
// Open loads the committed transcript. Resume drives unfinished generation and
// returns nil when there is none. PromptMessage resumes pending work before
// admitting fresh input. Steer and FollowUp persist input for the active task.
// Close or cancellation of the caller's context suspends execution. Abort asks
// the active operation to settle as canceled and clear its queued input.
//
// Entries and Head expose the same tree as the JSONL session. Fork selects an
// ancestor and Compact summarizes older context on the active branch. Resume
// unfinished generation before editing the tree. Open reads existing linear
// SQLite transcripts with their original numeric message IDs.
// Config.AutoCompaction configures proactive compaction. A context-overflow
// compaction commits the shortened history and the model retry limit together.
//
// Model returns the selected model. SetModel, SetSystemPrompt, and SetTools apply
// to subsequent model requests. Each request
// checkpoints its model and tool declarations before streaming. A request
// interrupted before commit is streamed again when execution resumes. A completed
// model reply advances to the tool phase in the transaction that appends the
// assistant message. SetTools returns a channel that closes when the pinned
// request finishes or the session closes. Tools default to durable.ReplayUnsafe.
// An interrupted unsafe tool with no receipt produces a result with unknown outcome.
// A tool may implement ToolReplayPolicy to opt in to replay and use
// ToolIntentFromContext to pass the stable intent ID to an external service.
// A tool whose implementation can change independently of its declaration may
// implement ToolVersion to identify the implementation across process restarts.
//
// Events use agent.Event and are delivered synchronously during an operation.
// Progress exposes the current assistant partial and tool output from an
// in-memory buffer flushed periodically to SQLite. Each stored progress
// snapshot replaces the preceding one. A reopened session marks recovered
// partials as interrupted and resumes from its committed transcript.
// Message-end events follow the SQLite commit.
// A listener may inspect state, queue input, update configuration, or call
// Abort. Start or close operations outside callbacks.
package durablesession
