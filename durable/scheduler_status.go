package durable

// HasRunnableForeground reports whether foreground work can advance in this
// transaction. Reading readiness leaves signals and task state untouched.
func (tx *Tx) HasRunnableForeground() (bool, error) {
	return tx.hasRunnableWork("", 0)
}

// HasRunnableConversation reports readiness for a conversation's current generation.
// Independent background tasks do not make that generation runnable.
func (tx *Tx) HasRunnableConversation(convID string, generationID TaskID) (bool, error) {
	return tx.hasRunnableWork(convID, generationID)
}

func (tx *Tx) hasRunnableWork(convID string, generationID TaskID) (bool, error) {
	candidates, err := tx.liveTasks()
	if err != nil {
		return false, err
	}
	background := backgroundTasks(candidates)
	now := tx.runtime.Now()
	for _, row := range candidates {
		if convID == "" && background[row.ID] || convID != "" && (row.ConversationID != convID || row.Background && row.ID != generationID) {
			continue
		}
		if row.Status == Running {
			return true, nil
		}
		if row.Status == Completing || row.CancelRequested {
			live, err := tx.hasLiveChildren(row.ID)
			if err != nil || !live {
				return !live && err == nil, err
			}
			continue
		}
		targets, err := tx.failFastTargets(row)
		if err != nil || len(targets) > 0 {
			return len(targets) > 0, err
		}
		_, blocked := tx.runtime.resolveDefinition(row.Kind, row.Version)
		if tx.runtime.restartLimit > 0 && row.Restarts >= tx.runtime.restartLimit {
			return true, nil
		}
		if blocked == "" {
			ready, _, err := tx.ready(row, now)
			if err != nil || ready {
				return ready, err
			}
		}
	}
	return false, nil
}
