package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultEventBusBuffer = 256
	defaultSSEBackfillMax = 1000
)

// sseKeepaliveInterval controls SSE heartbeat cadence. Package var so tests
// can shorten it deterministically.
var sseKeepaliveInterval = 15 * time.Second

// EventSubscription receives live daemon events and overflow notifications.
type EventSubscription struct {
	Events  <-chan DaemonEvent
	Resync  <-chan struct{}
	dropped *atomic.Int64
}

// TakeDropped atomically returns and resets the number of dropped events since
// the previous TakeDropped call.
func (s *EventSubscription) TakeDropped() int64 {
	if s == nil || s.dropped == nil {
		return 0
	}
	return s.dropped.Swap(0)
}

type busSubscriber struct {
	component string
	events    chan DaemonEvent
	resync    chan struct{}
	dropped   atomic.Int64
}

// EventBus is a lightweight in-process pub/sub fan-out for persisted
// daemon_events rows. Publish never blocks slow subscribers; overflowed
// subscribers receive a non-blocking resync signal with their dropped count.
type EventBus struct {
	mu      sync.RWMutex
	closed  bool
	nextID  uint64
	bufSize int
	subs    map[uint64]*busSubscriber
}

// NewEventBus creates an EventBus with the specified per-subscriber channel
// buffer size (defaults to 256 when bufSize <= 0).
func NewEventBus(bufSize int) *EventBus {
	if bufSize <= 0 {
		bufSize = defaultEventBusBuffer
	}
	return &EventBus{
		bufSize: bufSize,
		subs:    make(map[uint64]*busSubscriber),
	}
}

// Subscribe registers a live subscriber optionally filtered by component.
// Call the returned unsubscribe function when done.
func (b *EventBus) Subscribe(component string) (*EventSubscription, func()) {
	component = strings.TrimSpace(component)
	if b == nil {
		closedCh := make(chan DaemonEvent)
		close(closedCh)
		return &EventSubscription{
			Events:  closedCh,
			Resync:  make(chan struct{}),
			dropped: &atomic.Int64{},
		}, func() {}
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		closedCh := make(chan DaemonEvent)
		close(closedCh)
		return &EventSubscription{
			Events:  closedCh,
			Resync:  make(chan struct{}),
			dropped: &atomic.Int64{},
		}, func() {}
	}

	b.nextID++
	id := b.nextID
	sub := &busSubscriber{
		component: component,
		events:    make(chan DaemonEvent, b.bufSize),
		resync:    make(chan struct{}, 1),
	}
	b.subs[id] = sub
	b.mu.Unlock()

	var once sync.Once
	unsub := func() {
		once.Do(func() {
			b.mu.Lock()
			if existing, ok := b.subs[id]; ok {
				delete(b.subs, id)
				close(existing.events)
			}
			b.mu.Unlock()
		})
	}

	return &EventSubscription{
		Events:  sub.events,
		Resync:  sub.resync,
		dropped: &sub.dropped,
	}, unsub
}

// Publish fans out ev to all matching subscribers without blocking.
func (b *EventBus) Publish(ev DaemonEvent) {
	if b == nil {
		return
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return
	}
	for _, sub := range b.subs {
		if sub.component != "" && sub.component != ev.Component {
			continue
		}
		select {
		case sub.events <- ev:
		default:
			sub.dropped.Add(1)
			select {
			case sub.resync <- struct{}{}:
			default:
			}
		}
	}
}

// Close closes all active subscriber event channels and prevents further publishes.
func (b *EventBus) Close() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	for id, sub := range b.subs {
		delete(b.subs, id)
		close(sub.events)
	}
}

func (d *Daemon) handleEventsSSE(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	component := strings.TrimSpace(r.URL.Query().Get("component"))
	rawAfter := strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	hasAfter := rawAfter != ""
	if !hasAfter {
		rawAfter = strings.TrimSpace(r.URL.Query().Get("after"))
		hasAfter = rawAfter != ""
	}
	var afterID int64
	if hasAfter {
		parsed, err := strconv.ParseInt(rawAfter, 10, 64)
		if err != nil || parsed < 0 {
			http.Error(w, "invalid Last-Event-ID or after parameter", http.StatusBadRequest)
			return
		}
		afterID = parsed
	}

	// Subscribe BEFORE backfilling from SQLite so zero events can slip between
	// the backfill query and live delivery.
	sub, unsub := d.eventBus.Subscribe(component)
	defer unsub()

	var initialBackfill []DaemonEvent
	if hasAfter {
		var err error
		initialBackfill, err = d.store.ListDaemonEventsAfter(r.Context(), afterID, defaultSSEBackfillMax, component)
		if err != nil {
			http.Error(w, "failed to backfill daemon events: "+err.Error(), http.StatusInternalServerError)
			return
		}
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	// Unblock any stalled socket write/flush immediately when the daemon begins
	// shutting down so http.Server.Shutdown never hangs waiting on a slow SSE client.
	rc := http.NewResponseController(w)
	var deadlineMu sync.Mutex
	var handlerDone bool
	stopShutdownDeadline := context.AfterFunc(d.loopCtx, func() {
		deadlineMu.Lock()
		if !handlerDone {
			if err := rc.SetWriteDeadline(time.Now()); err != nil && !errors.Is(err, http.ErrNotSupported) {
				slog.Debug("daemon: set SSE shutdown write deadline", "error", err)
			}
		}
		deadlineMu.Unlock()
	})
	defer func() {
		stopShutdownDeadline()
		deadlineMu.Lock()
		handlerDone = true
		deadlineMu.Unlock()
	}()

	lastSentID := afterID
	if hasAfter {
		batch := initialBackfill
		for len(batch) > 0 {
			if r.Context().Err() != nil || d.loopCtx.Err() != nil {
				return
			}
			for _, ev := range batch {
				if ev.ID <= lastSentID {
					continue
				}
				if err := writeSSEEvent(w, ev); err != nil {
					return
				}
				lastSentID = ev.ID
			}
			flusher.Flush()
			if len(batch) < defaultSSEBackfillMax {
				break
			}
			var err error
			batch, err = d.store.ListDaemonEventsAfter(r.Context(), lastSentID, defaultSSEBackfillMax, component)
			if err != nil {
				return
			}
		}
	}
	// Flush headers immediately even when no backfill or live events exist yet.
	flusher.Flush()

	interval := sseKeepaliveInterval
	if interval <= 0 {
		interval = 15 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		// Prioritize cancellation over buffered sub.Events so daemon shutdown
		// never attempts additional writes onto a full slow-consumer socket.
		if r.Context().Err() != nil || d.loopCtx.Err() != nil {
			return
		}
		// Prioritize overflow resync notifications so slow consumers observe
		// dropped-event warnings immediately rather than behind a full backlog.
		select {
		case <-sub.Resync:
			if dropped := sub.TakeDropped(); dropped > 0 {
				if _, err := fmt.Fprintf(w, "event: resync\ndata: {\"dropped\":%d}\n\n", dropped); err != nil {
					return
				}
				flusher.Flush()
				continue
			}
		default:
		}
		select {
		case <-r.Context().Done():
			return
		case <-d.loopCtx.Done():
			return
		case <-sub.Resync:
			if dropped := sub.TakeDropped(); dropped > 0 {
				if _, err := fmt.Fprintf(w, "event: resync\ndata: {\"dropped\":%d}\n\n", dropped); err != nil {
					return
				}
				flusher.Flush()
			}
		case ev, ok := <-sub.Events:
			if !ok {
				return
			}
			if ev.ID <= lastSentID {
				continue
			}
			if err := writeSSEEvent(w, ev); err != nil {
				return
			}
			lastSentID = ev.ID
			flusher.Flush()
		case <-ticker.C:
			if _, err := io.WriteString(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func writeSSEEvent(w io.Writer, ev DaemonEvent) error {
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	eventName := sanitizeSSEField(ev.Component + "." + ev.Kind)
	_, err = fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.ID, eventName, payload)
	return err
}

func sanitizeSSEField(s string) string {
	s = strings.ReplaceAll(s, "\r", "")
	s = strings.ReplaceAll(s, "\n", "")
	return s
}
