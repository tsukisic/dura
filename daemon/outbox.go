package daemon

import (
	"context"
	"encoding/json"
	"time"

	"github.com/tsukisic/dura/memory"
)

func (d *Daemon) runOutboxLoop(ctx context.Context) {
	if err := d.FlushOutbox(ctx); err != nil && ctx.Err() == nil {
		d.recordPersistError(ctx, "outbox", "FlushOutbox", "", err, nil)
	}

	tick := d.cfg.TickInterval
	if tick <= 0 {
		tick = time.Second
	}
	timer := time.NewTicker(tick)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if err := d.FlushOutbox(ctx); err != nil && ctx.Err() == nil {
				d.recordPersistError(ctx, "outbox", "FlushOutbox", "", err, nil)
			}
		}
	}
}

// FlushOutbox delivers all undelivered outbox_notifications via
// memory.Engine.PushInboxIdempotent and backfills delivered_at in daemon.db.
func (d *Daemon) FlushOutbox(ctx context.Context) error {
	if d == nil || d.store == nil || d.memoryEngine == nil {
		return nil
	}
	d.outboxMu.Lock()
	defer d.outboxMu.Unlock()

	pending, err := d.store.ListUndeliveredOutbox(ctx)
	if err != nil {
		return err
	}
	for _, item := range pending {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		_, _, pushErr := d.memoryEngine.PushInboxIdempotent(ctx, item.StableInboxID, memory.InboxInput{
			Source:  "durad",
			Scope:   item.Scope,
			Title:   item.Title,
			Body:    item.Body,
			Payload: json.RawMessage(item.PayloadJSON),
		})
		if pushErr != nil {
			d.store.RecordEvent(ctx, "outbox", "deliver_error", item.SessionID, "PushInboxIdempotent failed", pushErr.Error(), map[string]any{
				"stableInboxId": item.StableInboxID,
			})
			continue
		}
		if d.cfg.TestHooks.AfterInboxPushBeforeBackfill != nil {
			if hookErr := d.cfg.TestHooks.AfterInboxPushBeforeBackfill(item); hookErr != nil {
				d.store.RecordEvent(ctx, "outbox", "test_hook_abort", item.SessionID, "aborted after inbox push before delivered_at backfill", hookErr.Error(), nil)
				return hookErr
			}
		}
		if markErr := d.store.MarkOutboxDelivered(ctx, item.StableInboxID); markErr != nil {
			d.store.RecordEvent(ctx, "outbox", "mark_error", item.SessionID, "MarkOutboxDelivered failed", markErr.Error(), map[string]any{
				"stableInboxId": item.StableInboxID,
			})
			continue
		}
		d.store.RecordEvent(ctx, "outbox", "delivered", item.SessionID, "delivered inbox notification", "", map[string]any{
			"stableInboxId": item.StableInboxID,
			"reason":        item.Reason,
			"incidentSeq":   item.IncidentSeq,
		})
	}
	return nil
}
