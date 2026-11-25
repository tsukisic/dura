package durable

// HasRunnableForeground reports whether foreground work can advance in this
// transaction. Reading readiness leaves signals and task state untouched.
func (tx *Tx) HasRunnableForeground() (bool, error) {
	candidates, err := tx.liveTasks()
	if err != nil {
		return false, err
	}
	background := backgroundTasks(candidates)
	now := tx.runtime.Now()
	for _, row := range candidates {
		if background[row.ID] {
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
