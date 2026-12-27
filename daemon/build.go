package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime/debug"

	"github.com/tsukisic/dura/internal/procmanager"
)

type BuildIdentity struct {
	BuildHash string `json:"buildHash"`
	Version   string `json:"version"`
}

// CurrentBuild fingerprints the executable so two local dirty builds with
// identical Go build metadata still compare correctly.
func CurrentBuild(ctx context.Context) (BuildIdentity, error) {
	path, err := os.Executable()
	if err != nil {
		return BuildIdentity{}, err
	}
	f, err := os.Open(path)
	if err != nil {
		return BuildIdentity{}, err
	}
	hash := sha256.New()
	buffer := make([]byte, 128<<10)
	for err == nil {
		if err = ctx.Err(); err != nil {
			break
		}
		n, readErr := f.Read(buffer)
		hash.Write(buffer[:n])
		err = readErr
	}
	if errors.Is(err, io.EOF) {
		err = nil
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return BuildIdentity{}, fmt.Errorf("fingerprint Dura executable: %w", err)
	}
	version := "devel"
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
		version = info.Main.Version
	}
	return BuildIdentity{BuildHash: hex.EncodeToString(hash.Sum(nil)), Version: version}, nil
}

func (d *Daemon) admitTurn() (func(), error) {
	d.workMu.Lock()
	defer d.workMu.Unlock()
	if d.stopping {
		return nil, errors.New("durad is shutting down")
	}
	d.activeTurns++
	return func() {
		d.workMu.Lock()
		d.activeTurns--
		d.workMu.Unlock()
	}, nil
}

func (d *Daemon) activeCount() int {
	d.workMu.Lock()
	defer d.workMu.Unlock()
	return d.activeCountLocked()
}

func (d *Daemon) activeCountLocked() int {
	d.workerMu.Lock()
	workers := len(d.activeWorkers)
	for _, sessionID := range d.activeQueueSlots {
		if !d.activeWorkers[sessionID] {
			workers++
		}
	}
	d.workerMu.Unlock()
	count := d.activeTurns + workers
	for _, info := range d.processes.Snapshot("", false) {
		if info.Status == procmanager.Running {
			count++
		}
	}
	return count
}

type idleShutdownRequest struct {
	BuildHash string `json:"buildHash"`
	PID       int    `json:"pid"`
}

func (d *Daemon) handleIdleShutdown(w http.ResponseWriter, r *http.Request) {
	var req idleShutdownRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	d.workMu.Lock()
	if req.PID != os.Getpid() || req.BuildHash != d.build.BuildHash || d.activeCountLocked() != 0 {
		d.workMu.Unlock()
		http.Error(w, "durad changed or has active work", http.StatusConflict)
		return
	}
	d.stopping = true
	d.workMu.Unlock()
	w.WriteHeader(http.StatusAccepted)
	d.loopCancel()
}

func RequestIdleShutdown(ctx context.Context, dataDir string, status StatusResponse) error {
	req := idleShutdownRequest{PID: status.PID, BuildHash: status.BuildHash}
	return doDaemonHTTP(ctx, DefaultDaemonSocketPath(dataDir), http.MethodPost, "/daemon/shutdown_idle", req, nil)
}
