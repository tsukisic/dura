package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestResolveGatewayTokenHonorsContextCancellation(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := resolveGatewayToken(canceledCtx, dir, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("resolveGatewayToken(canceled) err = %v, want context.Canceled", err)
	}
	if _, err := os.Stat(DefaultGatewayTokenPath(dir)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("gateway.token should not exist after canceled resolveGatewayToken: stat err = %v", err)
	}

	target := filepath.Join(dir, "nested", "token.file")
	if err := writeFileAtomic0600(canceledCtx, target, []byte("secret\n")); !errors.Is(err, context.Canceled) {
		t.Fatalf("writeFileAtomic0600(canceled) err = %v, want context.Canceled", err)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("target file should not exist after canceled writeFileAtomic0600: stat err = %v", err)
	}
}

type blockingSSEWriter struct {
	mu           sync.Mutex
	hdr          http.Header
	status       int
	buf          bytes.Buffer
	flushCount   int
	headersReady chan struct{}
	headersOnce  sync.Once
	stallEntered chan struct{}
	stallOnce    sync.Once
	releaseStall chan struct{}
	resyncSeen   chan struct{}
	resyncOnce   sync.Once
}

func newBlockingSSEWriter() *blockingSSEWriter {
	return &blockingSSEWriter{
		hdr:          make(http.Header),
		headersReady: make(chan struct{}),
		stallEntered: make(chan struct{}),
		releaseStall: make(chan struct{}),
		resyncSeen:   make(chan struct{}),
	}
}

func (w *blockingSSEWriter) Header() http.Header { return w.hdr }

func (w *blockingSSEWriter) WriteHeader(code int) {
	w.mu.Lock()
	w.status = code
	w.mu.Unlock()
}

func (w *blockingSSEWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	n, err := w.buf.Write(p)
	if bytes.Contains(w.buf.Bytes(), []byte("event: resync\n")) {
		w.resyncOnce.Do(func() { close(w.resyncSeen) })
	}
	w.mu.Unlock()
	return n, err
}

func (w *blockingSSEWriter) Flush() {
	w.mu.Lock()
	w.flushCount++
	count := w.flushCount
	w.mu.Unlock()
	switch count {
	case 1:
		w.headersOnce.Do(func() { close(w.headersReady) })
	case 2:
		w.stallOnce.Do(func() { close(w.stallEntered) })
		<-w.releaseStall
	}
}

func (w *blockingSSEWriter) bodyString() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func TestSSESlowConsumerEmitsResyncWithoutBlockingRecordEvent(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	store, err := OpenStore(t.Context(), filepath.Join(dir, DaemonDBFilename))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Errorf("Close store: %v", err)
		}
	}()

	bus := NewEventBus(defaultEventBusBuffer)
	defer bus.Close()
	store.SetEventObserver(bus.Publish)
	defer store.SetEventObserver(nil)

	loopCtx, loopCancel := context.WithCancel(t.Context())
	defer loopCancel()
	d := &Daemon{
		store:    store,
		eventBus: bus,
		loopCtx:  loopCtx,
	}

	bw := newBlockingSSEWriter()
	reqCtx, reqCancel := context.WithCancel(t.Context())
	defer reqCancel()
	req := httptest.NewRequest(http.MethodGet, "http://durad/daemon/events?component=burst", nil).WithContext(reqCtx)

	done := make(chan struct{})
	go func() {
		defer close(done)
		d.handleEventsSSE(bw, req)
	}()

	select {
	case <-bw.headersReady:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for SSE initial header flush")
	}

	// First event enters Flush() #2 and stalls the handler, simulating a slow consumer
	// deterministically independent of OS socket buffer sizes.
	store.RecordEvent(t.Context(), "burst", "stall_trigger", "", "first", "", nil)
	select {
	case <-bw.stallEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for slow SSE writer stall")
	}

	// Publish > defaultEventBusBuffer (256) events while the consumer is stalled.
	// RecordEvent must never block, and excess events must be counted for resync.
	const burstCount = defaultEventBusBuffer + 64
	burstStart := time.Now()
	for i := range burstCount {
		store.RecordEvent(t.Context(), "burst", "item", "", fmt.Sprintf("n=%d", i), "", nil)
	}
	if elapsed := time.Since(burstStart); elapsed > 5*time.Second {
		close(bw.releaseStall)
		t.Fatalf("RecordEvent burst took %v, possible slow-consumer blocking", elapsed)
	}

	// Unblock the stalled writer; handleEventsSSE must immediately emit event: resync.
	close(bw.releaseStall)
	select {
	case <-bw.resyncSeen:
	case <-time.After(5 * time.Second):
		reqCancel()
		<-done
		t.Fatalf("did not observe event: resync; body=%q", bw.bodyString())
	}

	reqCancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handleEventsSSE did not exit after request cancellation")
	}

	body := bw.bodyString()
	idx := strings.Index(body, "event: resync\ndata: ")
	if idx < 0 {
		t.Fatalf("resync frame missing from SSE body: %q", body)
	}
	dataLine := body[idx+len("event: resync\ndata: "):]
	dataLine, _, _ = strings.Cut(dataLine, "\n")
	var payload struct {
		Dropped int64 `json:"dropped"`
	}
	if err := json.Unmarshal([]byte(dataLine), &payload); err != nil {
		t.Fatalf("unmarshal resync payload %q: %v", dataLine, err)
	}
	if payload.Dropped != 64 {
		t.Fatalf("resync dropped = %d, want 64", payload.Dropped)
	}
}
