// Package workspace gives SDK clients a stable conversation across session
// switches. Open selects the "session" (JSONL) or "durable" (SQLite) engine.
// An empty path selects an in-memory session with the "session" engine.
//
//	w, err := workspace.Open(ctx, path, engine, config)
//	if err != nil {
//	    return err
//	}
//	defer w.Close()
//	detach := w.Subscribe(handleEvent)
//	defer detach()
//	if err := w.Switch(ctx, nextPath); err != nil {
//	    return err
//	}
//	if w.HasPending() {
//	    return w.Resume(ctx)
//	}
//
// Workspace implements sdk.Conversation and forwards Model, SetModel,
// SetSystemPrompt, SetTools, Entries, Head, Compact, Fork, Resume, and
// HasPending to the selected session. Path returns its absolute file path or
// an empty string for an in-memory session.
//
// Switch opens or creates a session with the workspace's current model, system
// prompt, and tools. Existing subscribers stay attached and receive a branch
// change event after the replacement is ready. Switch returns
// session.ErrBusy while a conversation operation is running. Close cancels and
// waits for a running operation before releasing the selected session.
//
// Clone(ctx, newPath) copies the committed transcript tree to a new file.
// Import(ctx, jsonlPath, destPath) imports a GoPi or Pi JSONL transcript into a new
// file using the workspace's engine. Both preserve entry IDs, branches, and
// compactions and return an error if the destination already exists. The
// resulting session can be selected with Switch. Durable
// tasks and tool receipts belong to their original session.
// Set session.Config.AutoCompaction when opening either engine to configure
// proactive compaction. The configuration follows subsequent workspace switches.
package workspace
