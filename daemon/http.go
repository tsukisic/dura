package daemon

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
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

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/internal/policy"
)

var (
	// ErrSessionNotFound indicates the requested session does not exist in the
	// daemon registry or supervised_runs table.
	ErrSessionNotFound = errors.New("daemon: session not found")
	// ErrSessionBusy indicates a parked session SQLite DB is currently owned by
	// another process or active worker.
	ErrSessionBusy = errors.New("daemon: session is currently locked by another owner")
)

// CreateLoopRequest is the JSON payload accepted by POST /daemon/loops/create.
type CreateLoopRequest struct {
	ID                string `json:"id,omitempty"`
	Name              string `json:"name,omitempty"`
	TriggerKind       string `json:"triggerKind"`
	Schedule          string `json:"schedule,omitempty"`
	Scope             string `json:"scope,omitempty"`
	CWD               string `json:"cwd"`
	Prompt            string `json:"prompt"`
	Mode              string `json:"mode,omitempty"`
	SandboxMode       string `json:"sandboxMode,omitempty"`
	ExecMode          string `json:"execMode,omitempty"`
	Model             string `json:"model,omitempty"`
	PolicyJSON        string `json:"policyJson,omitempty"`
	InterruptedPolicy string `json:"interruptedPolicy,omitempty"`
	MaxRuns           int    `json:"maxRuns,omitempty"`
	VerifyCmd         string `json:"verifyCmd,omitempty"`
	WebhookSecret     string `json:"webhookSecret,omitempty"`
}

// CreateLoopResponse is returned by POST /daemon/loops/create. WebhookSecret is
// returned once at creation time when configured or auto-generated.
type CreateLoopResponse struct {
	Loop          DurableLoop `json:"loop"`
	WebhookSecret string      `json:"webhookSecret,omitempty"`
}

// SignalLoopRequest is the JSON payload accepted by POST /daemon/loops/signal.
type SignalLoopRequest struct {
	ID             string `json:"id"`
	IdempotencyKey string `json:"idempotencyKey,omitempty"`
	Payload        string `json:"payload,omitempty"`
}

// SignalSessionRequest is the JSON payload accepted by POST /daemon/sessions/{id}/signal.
type SignalSessionRequest struct {
	TaskID int64           `json:"taskId"`
	Key    string          `json:"key"`
	Value  json.RawMessage `json:"value,omitempty"`
}

// SignalSessionResponse is returned by POST /daemon/sessions/{id}/signal.
type SignalSessionResponse struct {
	SessionID string `json:"sessionId"`
	TaskID    int64  `json:"taskId"`
	Key       string `json:"key"`
	Result    string `json:"result"`
}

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
	mux.HandleFunc("GET /daemon/events", d.handleEventsSSE)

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
			ID                string `json:"id"`
			Name              string `json:"name"`
			Schedule          string `json:"schedule"`
			CWD               string `json:"cwd"`
			Prompt            string `json:"prompt"`
			Mode              string `json:"mode"`
			SandboxMode       string `json:"sandboxMode"`
			ExecMode          string `json:"execMode"`
			Model             string `json:"model"`
			PolicyJSON        string `json:"policyJson"`
			InterruptedPolicy string `json:"interruptedPolicy"`
			NextRunAt         string `json:"nextRunAt"`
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
		interruptedPolicy, _, err := parseOptionalInterruptedPolicy(InterruptedRecoveryPolicy(in.InterruptedPolicy))
		if err != nil {
			http.Error(w, "invalid interruptedPolicy: "+err.Error(), http.StatusBadRequest)
			return
		}
		job, err := d.store.AddScheduledJob(r.Context(), ScheduledJob{
			ID:                id,
			Name:              in.Name,
			Schedule:          in.Schedule,
			CWD:               in.CWD,
			Prompt:            in.Prompt,
			ExecMode:          mode,
			Model:             in.Model,
			PolicyJSON:        policyJSON,
			InterruptedPolicy: interruptedPolicy,
			Enabled:           true,
			NextRunAt:         nextAt,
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
			ID                string `json:"id"`
			CWD               string `json:"cwd"`
			Prompt            string `json:"prompt"`
			Mode              string `json:"mode"`
			SandboxMode       string `json:"sandboxMode"`
			ExecMode          string `json:"execMode"`
			Model             string `json:"model"`
			PolicyJSON        string `json:"policyJson"`
			InterruptedPolicy string `json:"interruptedPolicy"`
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
		interruptedPolicy, _, err := parseOptionalInterruptedPolicy(InterruptedRecoveryPolicy(in.InterruptedPolicy))
		if err != nil {
			http.Error(w, "invalid interruptedPolicy: "+err.Error(), http.StatusBadRequest)
			return
		}
		created, err := d.store.EnqueueEvent(r.Context(), QueueEvent{
			ID:                id,
			CWD:               in.CWD,
			Prompt:            in.Prompt,
			ExecMode:          mode,
			Model:             in.Model,
			PolicyJSON:        policyJSON,
			InterruptedPolicy: interruptedPolicy,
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

	mux.HandleFunc("POST /daemon/loops/create", d.handleLoopCreate)
	mux.HandleFunc("GET /daemon/loops/list", d.handleLoopList)
	mux.HandleFunc("POST /daemon/loops/pause", d.handleLoopPause)
	mux.HandleFunc("POST /daemon/loops/resume", d.handleLoopResume)
	mux.HandleFunc("POST /daemon/loops/delete", d.handleLoopDelete)
	mux.HandleFunc("POST /daemon/loops/signal", d.handleLoopSignal)
	mux.HandleFunc("POST /daemon/webhooks/{id}", d.handleWebhook)
	mux.HandleFunc("POST /daemon/sessions/{id}/signal", d.handleSessionSignal)
}

func (d *Daemon) handleLoopCreate(w http.ResponseWriter, r *http.Request) {
	var in CreateLoopRequest
	if err := decodeDaemonPolicyRequest(w, r, &in); err != nil {
		http.Error(w, "invalid loop JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(in.CWD) == "" || strings.TrimSpace(in.Prompt) == "" || strings.TrimSpace(in.TriggerKind) == "" {
		http.Error(w, "cwd, prompt, and triggerKind are required", http.StatusBadRequest)
		return
	}
	if in.MaxRuns < 0 {
		http.Error(w, "maxRuns must be >= 0", http.StatusBadRequest)
		return
	}
	triggerKind := strings.TrimSpace(in.TriggerKind)
	switch triggerKind {
	case LoopTriggerImmediate:
		if strings.TrimSpace(in.Schedule) != "" {
			http.Error(w, "immediate loop must not specify schedule", http.StatusBadRequest)
			return
		}
	case LoopTriggerSchedule:
		if strings.TrimSpace(in.Schedule) == "" {
			http.Error(w, "schedule is required for schedule loops", http.StatusBadRequest)
			return
		}
		if _, err := ParseScheduleExpr(in.Schedule, time.Now().UTC()); err != nil {
			http.Error(w, "invalid schedule: "+err.Error(), http.StatusBadRequest)
			return
		}
	case LoopTriggerSignal:
		if strings.TrimSpace(in.Schedule) != "" {
			http.Error(w, "signal loop must not specify schedule", http.StatusBadRequest)
			return
		}
	default:
		http.Error(w, fmt.Sprintf("invalid triggerKind %q", in.TriggerKind), http.StatusBadRequest)
		return
	}
	scope := strings.TrimSpace(in.Scope)
	if scope != "" && scope != LoopScopeSameSession && scope != LoopScopeFreshSession {
		http.Error(w, fmt.Sprintf("invalid scope %q", in.Scope), http.StatusBadRequest)
		return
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
	interruptedPolicy, _, err := parseOptionalInterruptedPolicy(InterruptedRecoveryPolicy(in.InterruptedPolicy))
	if err != nil {
		http.Error(w, "invalid interruptedPolicy: "+err.Error(), http.StatusBadRequest)
		return
	}

	secret := strings.TrimSpace(in.WebhookSecret)
	if triggerKind == LoopTriggerSignal && secret == "" {
		generated, genErr := generateRandomHex(32)
		if genErr != nil {
			http.Error(w, "failed to generate webhook secret: "+genErr.Error(), http.StatusInternalServerError)
			return
		}
		secret = generated
	}

	created, err := d.CreateLoop(r.Context(), DurableLoop{
		ID:                in.ID,
		Name:              in.Name,
		TriggerKind:       triggerKind,
		Schedule:          in.Schedule,
		Scope:             scope,
		CWD:               in.CWD,
		Prompt:            in.Prompt,
		ExecMode:          mode,
		Model:             in.Model,
		PolicyJSON:        policyJSON,
		InterruptedPolicy: interruptedPolicy,
		MaxRuns:           in.MaxRuns,
		VerifyCmd:         in.VerifyCmd,
		WebhookSecret:     secret,
	})
	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE constraint failed") {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeDaemonJSON(w, CreateLoopResponse{
		Loop:          created,
		WebhookSecret: secret,
	})
}

func (d *Daemon) handleLoopList(w http.ResponseWriter, r *http.Request) {
	state := strings.TrimSpace(r.URL.Query().Get("state"))
	var (
		loops []DurableLoop
		err   error
	)
	if state != "" {
		loops, err = d.store.ListLoops(r.Context(), state)
	} else {
		loops, err = d.store.ListLoops(r.Context())
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if loops == nil {
		loops = []DurableLoop{}
	}
	writeDaemonJSON(w, loops)
}

func (d *Daemon) handleLoopPause(w http.ResponseWriter, r *http.Request) {
	var in struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil || strings.TrimSpace(in.ID) == "" {
		http.Error(w, "id is required", http.StatusBadRequest)
		return
	}
	loop, err := d.store.PauseLoop(r.Context(), strings.TrimSpace(in.ID))
	if err != nil {
		writeLoopMutationError(w, err)
		return
	}
	d.store.RecordEvent(r.Context(), "loops", "loop_paused", loop.SessionID, "paused durable loop", "", map[string]any{
		"loopId": loop.ID,
	})
	writeDaemonJSON(w, loop)
}

func (d *Daemon) handleLoopResume(w http.ResponseWriter, r *http.Request) {
	var in struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil || strings.TrimSpace(in.ID) == "" {
		http.Error(w, "id is required", http.StatusBadRequest)
		return
	}
	loop, err := d.store.ResumeLoop(r.Context(), strings.TrimSpace(in.ID))
	if err != nil {
		writeLoopMutationError(w, err)
		return
	}
	d.store.RecordEvent(r.Context(), "loops", "loop_resumed", loop.SessionID, "resumed durable loop", "", map[string]any{
		"loopId":    loop.ID,
		"nextState": loop.State,
		"nextRunAt": loop.NextRunAt,
	})
	writeDaemonJSON(w, loop)
}

func (d *Daemon) handleLoopDelete(w http.ResponseWriter, r *http.Request) {
	var in struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil || strings.TrimSpace(in.ID) == "" {
		http.Error(w, "id is required", http.StatusBadRequest)
		return
	}
	id := strings.TrimSpace(in.ID)
	deleted, err := d.DeleteLoop(r.Context(), id)
	if err != nil {
		writeLoopMutationError(w, err)
		return
	}
	writeDaemonJSON(w, map[string]bool{"deleted": deleted})
}

func (d *Daemon) handleLoopSignal(w http.ResponseWriter, r *http.Request) {
	var in SignalLoopRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil || strings.TrimSpace(in.ID) == "" {
		http.Error(w, "id is required", http.StatusBadRequest)
		return
	}
	res, err := d.SignalLoop(r.Context(), strings.TrimSpace(in.ID), in.IdempotencyKey, in.Payload)
	if err != nil {
		writeLoopMutationError(w, err)
		return
	}
	writeDaemonJSON(w, res)
}

func (d *Daemon) handleWebhook(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		http.Error(w, "webhook loop id is required", http.StatusBadRequest)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, MaxLoopPayloadBytes+1))
	if err != nil {
		http.Error(w, "failed to read webhook body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if len(body) > MaxLoopPayloadBytes {
		http.Error(w, ErrLoopPayloadTooLarge.Error(), http.StatusRequestEntityTooLarge)
		return
	}

	viaGateway := isGatewayRequest(r.Context())
	gatewayBearerOK := hasValidGatewayBearer(r.Context())

	loop, found, err := d.store.GetLoop(r.Context(), id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !found {
		if viaGateway && !gatewayBearerOK {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		http.Error(w, ErrLoopNotFound.Error(), http.StatusNotFound)
		return
	}

	secret := strings.TrimSpace(loop.WebhookSecret)
	if secret != "" {
		if !verifyWebhookAuth(r, body, secret) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	} else if viaGateway && !gatewayBearerOK {
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" {
		idemKey = strings.TrimSpace(r.Header.Get("X-Idempotency-Key"))
	}
	res, err := d.SignalLoop(r.Context(), id, idemKey, string(body))
	if err != nil {
		writeLoopMutationError(w, err)
		return
	}
	writeDaemonJSON(w, res)
}

func verifyWebhookAuth(r *http.Request, body []byte, secret string) bool {
	if sigHeader := strings.TrimSpace(r.Header.Get("X-Dura-Signature")); sigHeader != "" {
		rawHex := sigHeader
		if len(rawHex) >= len("sha256=") && strings.EqualFold(rawHex[:len("sha256=")], "sha256=") {
			rawHex = strings.TrimSpace(rawHex[len("sha256="):])
		}
		gotSig, err := hex.DecodeString(rawHex)
		if err == nil && len(gotSig) > 0 {
			mac := hmac.New(sha256.New, []byte(secret))
			if _, wErr := mac.Write(body); wErr != nil {
				return false
			}
			expected := mac.Sum(nil)
			if hmac.Equal(gotSig, expected) {
				return true
			}
		}
	}
	if tok, ok := extractBearerToken(r); ok && constantTimeTokenEqual(tok, secret) {
		return true
	}
	return false
}

func writeLoopMutationError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrLoopNotFound):
		http.Error(w, err.Error(), http.StatusNotFound)
	case errors.Is(err, ErrLoopPayloadTooLarge):
		http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
	case errors.Is(err, ErrLoopPaused), errors.Is(err, ErrLoopTerminal), errors.Is(err, ErrLoopInvalidState):
		http.Error(w, err.Error(), http.StatusConflict)
	default:
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (d *Daemon) handleSessionSignal(w http.ResponseWriter, r *http.Request) {
	sessionID := strings.TrimSpace(r.PathValue("id"))
	if sessionID == "" {
		http.Error(w, "session id is required", http.StatusBadRequest)
		return
	}
	var in SignalSessionRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil {
		http.Error(w, "invalid signal JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	in.Key = strings.TrimSpace(in.Key)
	if in.TaskID <= 0 || in.Key == "" {
		http.Error(w, "taskId (> 0) and key are required", http.StatusBadRequest)
		return
	}
	if trimmed := bytes.TrimSpace(in.Value); len(trimmed) > 0 && !json.Valid(trimmed) {
		http.Error(w, "value must be valid JSON", http.StatusBadRequest)
		return
	}

	result, err := d.SignalSessionTask(r.Context(), sessionID, in.TaskID, in.Key, in.Value)
	if err != nil {
		switch {
		case errors.Is(err, ErrSessionNotFound):
			http.Error(w, err.Error(), http.StatusNotFound)
		case errors.Is(err, ErrSessionBusy):
			http.Error(w, err.Error(), http.StatusConflict)
		default:
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}
	writeDaemonJSON(w, SignalSessionResponse{
		SessionID: sessionID,
		TaskID:    in.TaskID,
		Key:       in.Key,
		Result:    result,
	})
}

// SignalSessionTask delivers a durable signal to a task in either an open
// registry session or a 0-memory parked supervised run, waking the supervisor
// immediately when a parked run is signaled.
func (d *Daemon) SignalSessionTask(ctx context.Context, sessionID string, taskID int64, key string, value json.RawMessage) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	sessionID = strings.TrimSpace(sessionID)
	key = strings.TrimSpace(key)
	if sessionID == "" || taskID <= 0 || key == "" {
		return "", errors.New("daemon: sessionID, taskID (> 0), and key are required")
	}

	var sigVal any
	if trimmed := bytes.TrimSpace(value); len(trimmed) > 0 {
		if !json.Valid(trimmed) {
			return "", errors.New("daemon: signal value must be valid JSON")
		}
		sigVal = json.RawMessage(trimmed)
	}

	idMu := d.registry.sessionLock(sessionID)
	idMu.Lock()
	defer idMu.Unlock()

	// Fast path: session is currently open in the ACP SessionRegistry.
	var openSess ManagedSession
	d.registry.mu.Lock()
	if entry, ok := d.registry.sessions[sessionID]; ok && entry != nil {
		entry.mu.Lock()
		if !entry.closed && !entry.deleting && entry.session != nil {
			openSess = entry.session
		}
		entry.mu.Unlock()
	}
	d.registry.mu.Unlock()

	if openSess != nil {
		res, err := openSess.SignalTask(ctx, taskID, key, value)
		if err != nil {
			return "", err
		}
		d.store.RecordEvent(ctx, "daemon", "session_signaled", sessionID, "signaled task on open session", "", map[string]any{
			"taskId": taskID,
			"key":    key,
			"result": string(res),
			"open":   true,
		})
		return string(res), nil
	}

	// 0-memory parked/offline path: resolve session DB via supervised_runs and
	// open the durable runtime directly.
	run, ok, err := d.store.GetSupervisedRun(ctx, sessionID)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", fmt.Errorf("%w: %s", ErrSessionNotFound, sessionID)
	}

	rt, err := durable.Open(run.SessionDB)
	if err != nil {
		if errors.Is(err, durable.ErrOwnerLocked) {
			return "", fmt.Errorf("%w: %s", ErrSessionBusy, sessionID)
		}
		return "", err
	}
	res, sigErr := rt.Signal(ctx, durable.TaskID(taskID), key, sigVal)
	closeErr := rt.Close()
	if sigErr != nil || closeErr != nil {
		return "", errors.Join(sigErr, closeErr)
	}

	d.gateReevaluated.Delete(sessionID)
	if run.State == RunStateParked {
		if parkErr := d.store.TransitionParked(ctx, sessionID, run.Reason, time.Now().UTC()); parkErr != nil {
			d.recordPersistError(ctx, "daemon", "TransitionParked", sessionID, parkErr, map[string]any{
				"taskId": taskID,
				"key":    key,
			})
			return "", parkErr
		}
	}

	d.store.RecordEvent(ctx, "daemon", "session_signaled", sessionID, "signaled task on parked session", "", map[string]any{
		"taskId": taskID,
		"key":    key,
		"result": string(res),
		"open":   false,
	})
	return string(res), nil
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

// CreateLoopHTTP posts POST /daemon/loops/create over <dataDir>/durad.sock.
func CreateLoopHTTP(ctx context.Context, dataDir string, req CreateLoopRequest) (CreateLoopResponse, error) {
	var out CreateLoopResponse
	err := doDaemonHTTP(ctx, DefaultDaemonSocketPath(dataDir), http.MethodPost, "/daemon/loops/create", req, &out)
	return out, err
}

// ListLoopsHTTP queries GET /daemon/loops/list over <dataDir>/durad.sock.
func ListLoopsHTTP(ctx context.Context, dataDir, state string) ([]DurableLoop, error) {
	path := "/daemon/loops/list"
	if s := strings.TrimSpace(state); s != "" {
		path += "?state=" + url.QueryEscape(s)
	}
	var out []DurableLoop
	err := doDaemonHTTP(ctx, DefaultDaemonSocketPath(dataDir), http.MethodGet, path, nil, &out)
	return out, err
}

// PauseLoopHTTP posts POST /daemon/loops/pause over <dataDir>/durad.sock.
func PauseLoopHTTP(ctx context.Context, dataDir, id string) (DurableLoop, error) {
	var out DurableLoop
	err := doDaemonHTTP(ctx, DefaultDaemonSocketPath(dataDir), http.MethodPost, "/daemon/loops/pause", map[string]string{"id": id}, &out)
	return out, err
}

// ResumeLoopHTTP posts POST /daemon/loops/resume over <dataDir>/durad.sock.
func ResumeLoopHTTP(ctx context.Context, dataDir, id string) (DurableLoop, error) {
	var out DurableLoop
	err := doDaemonHTTP(ctx, DefaultDaemonSocketPath(dataDir), http.MethodPost, "/daemon/loops/resume", map[string]string{"id": id}, &out)
	return out, err
}

// DeleteLoopHTTP posts POST /daemon/loops/delete over <dataDir>/durad.sock.
func DeleteLoopHTTP(ctx context.Context, dataDir, id string) (bool, error) {
	var out struct {
		Deleted bool `json:"deleted"`
	}
	err := doDaemonHTTP(ctx, DefaultDaemonSocketPath(dataDir), http.MethodPost, "/daemon/loops/delete", map[string]string{"id": id}, &out)
	return out.Deleted, err
}

// SignalLoopHTTP posts POST /daemon/loops/signal over <dataDir>/durad.sock.
func SignalLoopHTTP(ctx context.Context, dataDir string, req SignalLoopRequest) (SignalLoopResult, error) {
	var out SignalLoopResult
	err := doDaemonHTTP(ctx, DefaultDaemonSocketPath(dataDir), http.MethodPost, "/daemon/loops/signal", req, &out)
	return out, err
}

// SignalSessionHTTP posts POST /daemon/sessions/{id}/signal over <dataDir>/durad.sock.
func SignalSessionHTTP(ctx context.Context, dataDir, sessionID string, req SignalSessionRequest) (SignalSessionResponse, error) {
	var out SignalSessionResponse
	path := "/daemon/sessions/" + url.PathEscape(strings.TrimSpace(sessionID)) + "/signal"
	err := doDaemonHTTP(ctx, DefaultDaemonSocketPath(dataDir), http.MethodPost, path, req, &out)
	return out, err
}
