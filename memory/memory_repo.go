package memory

import (
	"context"
	"sort"
	"time"
)

type timeKeyCursor struct {
	TS       time.Time
	AfterKey string
	Raw      watermark
	Found    bool
}

func loadTimeKeyCursor(ctx context.Context, store *Store, jobID, key, fallbackTS string) (timeKeyCursor, error) {
	wm, found, err := loadWatermark(ctx, store, jobID, key)
	if err != nil {
		return timeKeyCursor{}, err
	}
	if !found && fallbackTS != "" {
		wm = watermark{CursorTS: fallbackTS}
	}
	return timeKeyCursor{
		TS:       parseSessionTime(wm.CursorTS),
		AfterKey: wm.PrefixFingerprint,
		Raw:      wm,
		Found:    found,
	}, nil
}

func saveTimeKeyCursor(ctx context.Context, store *Store, jobID, key, cursorTS, afterKey, stamp string) error {
	return saveWatermark(ctx, store, watermark{
		JobID:             jobID,
		Key:               key,
		CursorTS:          cursorTS,
		PrefixFingerprint: afterKey,
		Status:            sessionStatusOK,
		UpdatedAt:         stamp,
	})
}

func afterTimeKeyCursor(ts time.Time, key string, cutoff time.Time, afterKey string) bool {
	if cutoff.IsZero() || ts.IsZero() {
		return true
	}
	if ts.Before(cutoff) {
		return false
	}
	if ts.Equal(cutoff) && (afterKey == "" || key <= afterKey) {
		return false
	}
	return true
}

func filterSinceCursor[T any](items []T, tsOf func(T) time.Time, keyOf func(T) string, cutoff time.Time, afterKey string, limit int, latestOnly bool) []T {
	sort.SliceStable(items, func(i, j int) bool {
		ti, tj := tsOf(items[i]), tsOf(items[j])
		if !ti.Equal(tj) {
			return ti.Before(tj)
		}
		return keyOf(items[i]) < keyOf(items[j])
	})
	var kept []T
	for _, item := range items {
		if !afterTimeKeyCursor(tsOf(item), keyOf(item), cutoff, afterKey) {
			continue
		}
		kept = append(kept, item)
	}
	if limit > 0 && len(kept) > limit {
		if latestOnly {
			kept = kept[len(kept)-limit:]
		} else {
			kept = kept[:limit]
		}
	}
	return kept
}
