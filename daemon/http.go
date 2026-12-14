package daemon

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/tsukisic/dura/internal/policy"
)

func (d *Daemon) registerDaemonHTTPHandlers(mux *http.ServeMux) {
	statusHandler := func(w http.ResponseWriter, r *http.Request) {
		status, err := d.Status(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeDaemonJSON(w, status)
	}
	mux.HandleFunc("GET /daemon/status", statusHandler)
	mux.HandleFunc("GET /status", statusHandler)
	mux.HandleFunc("POST /daemon/shutdown_idle", d.handleIdleShutdown)

	mux.HandleFunc("GET /daemon/logs", func(w http.ResponseWriter, r *http.Request) {
		tail := 50
		if rawTail := strings.TrimSpace(r.URL.Query().Get("tail")); rawTail != "" {
			if n, err := strconv.Atoi(rawTail); err == nil && n > 0 {
				tail = n
			}
		}
		component := strings.TrimSpace(r.URL.Query().Get("component"))
		events, err := d.store.ListDaemonEvents(r.Context(), tail, component)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if events == nil {
			events = []DaemonEvent{}
		}
		writeDaemonJSON(w, events)
	})

	mux.HandleFunc("POST /daemon/approve", func(w http.ResponseWriter, r *http.Request) {
		var req ApproveRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, "invalid approve request JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		updated, err := d.Approve(r.Context(), req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeDaemonJSON(w, updated)
	})

	mux.HandleFunc("POST /daemon/jobs/add", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			ID          string `json:"id"`
			Name        string `json:"name"`
			Schedule    string `json:"schedule"`
			CWD         string `json:"cwd"`
			Prompt      string `json:"prompt"`
			Mode        string `json:"mode"`
			SandboxMode string `json:"sandboxMode"`
			ExecMode    string `json:"execMode"`
			Model       string `json:"model"`
			PolicyJSON  string `json:"policyJson"`
			NextRunAt   string `json:"nextRunAt"`
		}
		if err := decodeDaemonPolicyRequest(w, r, &in); err != nil {
			http.Error(w, "invalid job JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		if strings.TrimSpace(in.CWD) == "" || strings.TrimSpace(in.Prompt) == "" || strings.TrimSpace(in.Schedule) == "" {
			http.Error(w, "cwd, prompt, and schedule are required", http.StatusBadRequest)
			return
		}
		nextAt := in.NextRunAt
		if strings.TrimSpace(nextAt) == "" {
			parsed, err := ParseSchedule(in.Schedule, time.Now().UTC())
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			nextAt = formatTS(parsed)
		} else {
			if _, err := ParseSchedule(in.Schedule, time.Now().UTC()); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
		}
		id := strings.TrimSpace(in.ID)
		if id == "" {
			id = "job-" + rand.Text()[:8]
		}
		mode, err := parseRequestSandboxMode(in.SandboxMode, in.Mode, in.ExecMode)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var policyJSON string
		if rawPol := strings.TrimSpace(in.PolicyJSON); rawPol != "" {
			if _, err := policy.UnmarshalSnapshot(rawPol); err != nil {
				http.Error(w, "invalid policyJson: "+err.Error(), http.StatusBadRequest)
				return
			}
			policyJSON = rawPol
		}
		job, err := d.store.AddScheduledJob(r.Context(), ScheduledJob{
			ID:         id,
			Name:       in.Name,
			Schedule:   in.Schedule,
			CWD:        in.CWD,
			Prompt:     in.Prompt,
			ExecMode:   mode,
			Model:      in.Model,
			PolicyJSON: policyJSON,
			Enabled:    true,
			NextRunAt:  nextAt,
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeDaemonJSON(w, job)
	})

	mux.HandleFunc("GET /daemon/jobs/list", func(w http.ResponseWriter, r *http.Request) {
		jobs, err := d.store.ListScheduledJobs(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if jobs == nil {
			jobs = []ScheduledJob{}
		}
		writeDaemonJSON(w, jobs)
	})

	mux.HandleFunc("POST /daemon/jobs/delete", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			ID string `json:"id"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil || strings.TrimSpace(in.ID) == "" {
			http.Error(w, "id is required", http.StatusBadRequest)
			return
		}
		deleted, err := d.store.DeleteScheduledJob(r.Context(), in.ID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeDaemonJSON(w, map[string]bool{"deleted": deleted})
	})

	mux.HandleFunc("POST /daemon/queue/enqueue", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			ID          string `json:"id"`
			CWD         string `json:"cwd"`
			Prompt      string `json:"prompt"`
			Mode        string `json:"mode"`
			SandboxMode string `json:"sandboxMode"`
			ExecMode    string `json:"execMode"`
			Model       string `json:"model"`
			PolicyJSON  string `json:"policyJson"`
		}
		if err := decodeDaemonPolicyRequest(w, r, &in); err != nil {
			http.Error(w, "invalid queue event JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		if strings.TrimSpace(in.CWD) == "" || strings.TrimSpace(in.Prompt) == "" {
			http.Error(w, "cwd and prompt are required", http.StatusBadRequest)
			return
		}
		id := strings.TrimSpace(in.ID)
		if id == "" {
			id = "ev-" + rand.Text()[:10]
		}
		mode, err := parseRequestSandboxMode(in.SandboxMode, in.Mode, in.ExecMode)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var policyJSON string
		if rawPol := strings.TrimSpace(in.PolicyJSON); rawPol != "" {
			if _, err := policy.UnmarshalSnapshot(rawPol); err != nil {
				http.Error(w, "invalid policyJson: "+err.Error(), http.StatusBadRequest)
				return
			}
			policyJSON = rawPol
		}
		created, err := d.store.EnqueueEvent(r.Context(), QueueEvent{
			ID:         id,
			CWD:        in.CWD,
			Prompt:     in.Prompt,
			ExecMode:   mode,
			Model:      in.Model,
			PolicyJSON: policyJSON,
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeDaemonJSON(w, map[string]any{"id": id, "created": created})
	})

	mux.HandleFunc("GET /daemon/queue/list", func(w http.ResponseWriter, r *http.Request) {
		status := strings.TrimSpace(r.URL.Query().Get("status"))
		var events []QueueEvent
		var err error
		if status != "" {
			events, err = d.store.ListQueueEvents(r.Context(), status)
		} else {
			events, err = d.store.ListQueueEvents(r.Context())
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if events == nil {
			events = []QueueEvent{}
		}
		writeDaemonJSON(w, events)
	})
}

func decodeDaemonPolicyRequest(w http.ResponseWriter, r *http.Request, out any) error {
	var raw json.RawMessage
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&raw); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	for key := range fields {
		switch strings.ToLower(key) {
		case "sandboxbackend", "sandboximage":
			return fmt.Errorf("request field %q has been retired", key)
		}
	}
	return json.Unmarshal(raw, out)
}

// parseRequestSandboxMode validates every supplied alias and uses the first one.
func parseRequestSandboxMode(values ...string) (string, error) {
	var selected policy.SandboxMode
	for _, raw := range values {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		mode, err := policy.ParseSandboxMode(raw)
		if err != nil {
			return "", err
		}
		if selected == "" {
			selected = mode
		}
	}
	if selected == "" {
		selected = policy.SandboxWorkspaceWrite
	}
	return string(selected), nil
}

func writeDaemonJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func udsHTTPClient(sockPath string) *http.Client {
	return &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", sockPath)
			},
			DisableKeepAlives: true,
		},
	}
}

func doDaemonHTTP(ctx context.Context, sockPath, method, path string, body any, out any) error {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://durad"+path, reader)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := udsHTTPClient(sockPath).Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(data))
		if msg == "" {
			msg = resp.Status
		}
		return errors.New(msg)
	}
	if out != nil && len(bytes.TrimSpace(data)) > 0 {
		return json.Unmarshal(data, out)
	}
	return nil
}

// FetchStatus queries GET /daemon/status over <dataDir>/durad.sock.
func FetchStatus(ctx context.Context, dataDir string) (StatusResponse, error) {
	var out StatusResponse
	err := doDaemonHTTP(ctx, DefaultDaemonSocketPath(dataDir), http.MethodGet, "/daemon/status", nil, &out)
	return out, err
}

// FetchLogs queries GET /daemon/logs over <dataDir>/durad.sock.
func FetchLogs(ctx context.Context, dataDir string, tail int, component string) ([]DaemonEvent, error) {
	q := url.Values{}
	if tail > 0 {
		q.Set("tail", strconv.Itoa(tail))
	}
	if strings.TrimSpace(component) != "" {
		q.Set("component", strings.TrimSpace(component))
	}
	path := "/daemon/logs"
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var out []DaemonEvent
	err := doDaemonHTTP(ctx, DefaultDaemonSocketPath(dataDir), http.MethodGet, path, nil, &out)
	return out, err
}

// SendApprove posts POST /daemon/approve over <dataDir>/durad.sock.
func SendApprove(ctx context.Context, dataDir string, req ApproveRequest) (SupervisedRun, error) {
	var out SupervisedRun
	err := doDaemonHTTP(ctx, DefaultDaemonSocketPath(dataDir), http.MethodPost, "/daemon/approve", req, &out)
	return out, err
}
