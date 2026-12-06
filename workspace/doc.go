// Package workspace gives SDK clients a stable conversation across durable
// SQLite session switches. Open uses the "durable" (SQLite) engine, or an
// isolated in-memory durable session when path is empty.
//
//	w, err := workspace.Open(ctx, path, "durable", config)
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
// Workspace implements sdk.Conversation, sdk.SessionStatusProvider,
// sdk.SelectionResumer, and sdk.TaskController, guarding cross-session
// operations with a monotonically increasing selectionID across switches.
// Path returns the selected session's absolute file path or an empty string
// for an in-memory session.
//
// Switch opens or creates a durable session with the workspace's current model,
// system prompt, and tools. Existing subscribers stay attached and receive a
// branch change event after the replacement is ready. Switch returns
// sdk.ErrBusy while a conversation operation is running. Close cancels and
// waits for a running operation before releasing the selected session.
//
// Clone(ctx, newPath) copies the committed transcript tree to a new SQLite
// session, preserving entry IDs, branches, and compactions and returning an
// error if the destination already exists. Durable tasks and tool receipts
// belong to their original session. Set sdk.Config.AutoCompaction when opening
// to configure proactive compaction across subsequent workspace switches.
package workspace
