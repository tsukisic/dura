// Package session runs an embeddable [github.com/tsukisic/gopi/sdk.Conversation].
// The application supplies an agent.Provider, a model, and optional agent.Tool
// implementations. A session owns its transcript and makes one model request at a time.
//
// The following methods cover the conversation lifecycle.
//
//	s, err := session.New(session.Config{Provider: provider, Model: model, Tools: tools})
//	s, err := session.Open(ctx, path, session.Config{Provider: provider, Model: model, Tools: tools})
//	unsubscribe := s.Subscribe(func(event agent.Event) { /* render or forward event */ })
//	err = s.Prompt(ctx, text)                 // blocks through tool calls and queued input
//	err = s.PromptMessage(ctx, userMessage)   // accepts text and image blocks
//	err = s.Steer(text)                       // queue input for the next model turn
//	err = s.FollowUp(text)                    // queue input for after the current exchange
//	s.Abort()                                // request cancellation without waiting
//	err = s.Resume(ctx)                       // continue after a user message or tool results
//	err = s.SetModel(model)                   // select a model on the configured provider
//	model = s.Model()                         // read the selected model
//	s.SetSystemPrompt(system)                // replace instructions for subsequent requests
//	retired, err := s.SetTools(tools)         // replace the catalog used on future requests
//	err = s.Compact(ctx, keepLast)            // summarize older history and retain recent messages
//	err = s.Fork(ctx, entryID)                 // branch at an entry, or at the root for an empty ID
//	entries, head := s.Entries(), s.Head()    // inspect the branch tree
//	messages := s.Messages()                 // current branch's model context
//	busy := s.Busy()
//	unsubscribe()
//
// New uses an in-memory transcript. Open opens or creates a branch-aware JSONL
// transcript at path and restores its active branch. OpenStore accepts a custom
// Store. Each transcript has one runtime owner. A stale writer receives a store
// conflict on append. If execution stopped after a tool call was recorded, Resume
// records any missing results as unknown and continues with the model.
//
// SetTools replaces the catalog for subsequent model requests. Its channel closes
// when any in-flight request and its tool calls have finished. Retire removed tool
// implementations after this signal. Share provider and tool callbacks with the
// session only for the duration of Stream and Execute respectively.
//
// Steer and FollowUp accept input during Prompt or Resume and return ErrIdle
// otherwise. The queues belong to that operation and are cleared on cancellation
// or failure. Subscribers run synchronously during execution. A callback may read
// session state, enqueue input, or call Abort. Forward events to an application
// queue to start an operation, render, or transmit them asynchronously.
// EventMessageDelta carries transient output. EventMessageEnd identifies a committed
// message. EventTurnEnd carries the error if the turn stopped before committing it.
// Config.AutoCompaction configures proactive context compaction. Model context
// overflow triggers compaction and at most one retry of the model request.
package session
