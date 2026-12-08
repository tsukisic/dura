package orchestrate

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
)

const (
	subagentsDocKey       = "dura.subagents"
	subagentsDocVersion   = 1
	defaultMaxSummarySize = 16 * 1024
	rootNamespace         = "$root"
)

// SubagentsDocument is the root SQLite durable document storing the subagent tree state.
// HistorySnapshot prunes superseded revisions so subagent updates and leases do not
// accumulate unbounded historical rows in SQLite.
var SubagentsDocument = durable.DocumentDefinition{
	Key:     subagentsDocKey,
	Version: subagentsDocVersion,
	History: durable.HistorySnapshot,
}

var validSubagentID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

// SubagentTreeState is persisted atomically in the root session's dura.subagents document.
type SubagentTreeState struct {
	NextSeq        int                       `json:"nextSeq,omitempty"`
	Agents         map[string]SubagentRecord `json:"agents,omitempty"`
	OpDedup        map[string]TurnAssignment `json:"opDedup,omitempty"`
	WriteLeases    map[string]WriteLease     `json:"writeLeases,omitempty"`
	PendingWaiters map[string]PendingWaiter  `json:"pendingWaiters,omitempty"`
}

func (s *SubagentTreeState) initMaps() {
	if s.Agents == nil {
		s.Agents = make(map[string]SubagentRecord)
	}
	if s.OpDedup == nil {
		s.OpDedup = make(map[string]TurnAssignment)
	}
	if s.WriteLeases == nil {
		s.WriteLeases = make(map[string]WriteLease)
	}
	if s.PendingWaiters == nil {
		s.PendingWaiters = make(map[string]PendingWaiter)
	}
}

// SubagentRecord tracks one durable node in the subagent tree, strictly separating
// whether a turn is currently running from the last completed/failed/canceled outcome.
type SubagentRecord struct {
	ID           string         `json:"id"`
	ParentID     string         `json:"parentId,omitempty"`
	Depth        int            `json:"depth"`
	Mode         string         `json:"mode"` // "readonly" | "host"
	WorkDir      string         `json:"workDir"`
	DBPath       string         `json:"dbPath"`
	JournalDir   string         `json:"journalDir,omitempty"`
	Running      bool           `json:"running"`
	Cancelled    bool           `json:"cancelled"`
	ActiveTurn   int            `json:"activeTurn"`
	ActiveTaskID durable.TaskID `json:"activeTaskId,omitempty"`
	ActiveKey    string         `json:"activeKey,omitempty"`
	LastTurn     int            `json:"lastTurn"`
	LastStatus   string         `json:"lastStatus,omitempty"` // "completed" | "failed" | "canceled"
	LastSummary  string         `json:"lastSummary,omitempty"`
	LastError    string         `json:"lastError,omitempty"`
	CreatedAt    time.Time      `json:"createdAt"`
	UpdatedAt    time.Time      `json:"updatedAt"`
}

// TurnAssignment records a deduplicated spawn/send admission keyed by caller tool TaskID.
type TurnAssignment struct {
	AgentID      string         `json:"agentId"`
	Turn         int            `json:"turn"`
	TurnKey      string         `json:"turnKey"`
	DriverTaskID durable.TaskID `json:"driverTaskId"`
}

// WriteLease records an active directory or file write lease held by "root" or a host subagent.
type WriteLease struct {
	OwnerID    string    `json:"ownerId"`
	Path       string    `json:"path"`
	Ephemeral  bool      `json:"ephemeral,omitempty"` // transient root tool lease cleared on process restart
	AcquiredAt time.Time `json:"acquiredAt"`
}

// WaitTarget pins a specific subagent turn and its root driver task ID for wait_subagents.
type WaitTarget struct {
	AgentID        string         `json:"agentId"`
	Turn           int            `json:"turn"`
	DriverTaskID   durable.TaskID `json:"driverTaskId,omitempty"`
	AlreadySettled bool           `json:"alreadySettled,omitempty"`
	Status         string         `json:"status,omitempty"`
	Summary        string         `json:"summary,omitempty"`
	Error          string         `json:"error,omitempty"`
}

// PendingWaiter records a nested subagent parked on a durable signal in its own SQLite DB.
type PendingWaiter struct {
	Key              string         `json:"key"`
	ParentAgentID    string         `json:"parentAgentId"`
	ParentDBPath     string         `json:"parentDbPath"`
	ParentToolTaskID durable.TaskID `json:"parentToolTaskId"`
	SignalKey        string         `json:"signalKey"`
	Policy           string         `json:"policy"` // "all_settled" | "any"
	Targets          []WaitTarget   `json:"targets"`
	Delivered        bool           `json:"delivered,omitempty"`
}

func readTreeState(document func(durable.DocumentDefinition) (durable.Document, error)) (SubagentTreeState, error) {
	var state SubagentTreeState
	doc, err := document(SubagentsDocument)
	if errors.Is(err, durable.ErrNotFound) {
		state.initMaps()
		return state, nil
	}
	if err != nil {
		return state, err
	}
	if err := json.Unmarshal(doc.Value, &state); err != nil {
		return state, fmt.Errorf("orchestrate: decode %s: %w", subagentsDocKey, err)
	}
	state.initMaps()
	return state, nil
}

func readTreeStateTx(tx durablesession.SubagentTx) (SubagentTreeState, error) {
	return readTreeState(tx.Document)
}

func writeTreeStateTx(tx durablesession.SubagentTx, state SubagentTreeState) error {
	return tx.PutDocument(SubagentsDocument, state)
}

func validateSubagentID(id string) error {
	if strings.HasPrefix(id, "$") || strings.EqualFold(id, "root") {
		return fmt.Errorf("orchestrate: subagent id %q is reserved", id)
	}
	if !validSubagentID.MatchString(id) {
		return fmt.Errorf("orchestrate: invalid subagent id %q (must match %s)", id, validSubagentID.String())
	}
	return nil
}

func subagentTurnKey(agentID string, turn int) string {
	return fmt.Sprintf("subagent:%s:turn:%d", agentID, turn)
}

func subagentOpKey(parentAgentID string, toolTaskID durable.TaskID) string {
	if parentAgentID == "" {
		return fmt.Sprintf("%s:%d", rootNamespace, toolTaskID)
	}
	return fmt.Sprintf("%s:%d", parentAgentID, toolTaskID)
}

func subagentStoragePaths(rootDBPath, fallbackStateDir, agentID string) (dbPath, journalDir string, err error) {
	var baseDir string
	if strings.TrimSpace(rootDBPath) != "" {
		abs, err := filepath.Abs(rootDBPath)
		if err != nil {
			return "", "", err
		}
		dir := filepath.Dir(abs)
		base := filepath.Base(abs)
		stem := strings.TrimSuffix(base, filepath.Ext(base))
		baseDir = filepath.Join(dir, stem+".subagents")
	} else if strings.TrimSpace(fallbackStateDir) != "" {
		abs, err := filepath.Abs(fallbackStateDir)
		if err != nil {
			return "", "", err
		}
		baseDir = filepath.Join(abs, "session.subagents")
	} else {
		return "", "", errors.New("orchestrate: durable subagents require a root session path or state directory")
	}
	return filepath.Join(baseDir, agentID+".sqlite"), filepath.Join(baseDir, agentID+".journal"), nil
}

func truncateSummary(text string, limit int) string {
	if limit <= 0 {
		limit = defaultMaxSummarySize
	}
	if len(text) <= limit {
		return text
	}
	const suffix = "\n[truncated]"
	cut := limit - len(suffix)
	if cut <= 0 {
		return text[:limit]
	}
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut] + suffix
}

func isStrictDescendant(agents map[string]SubagentRecord, ancestorID, targetID string) bool {
	if ancestorID == "" {
		return true
	}
	if targetID == "" || targetID == ancestorID {
		return false
	}
	visited := make(map[string]bool)
	cur := targetID
	for cur != "" {
		if visited[cur] {
			return false
		}
		visited[cur] = true
		rec, ok := agents[cur]
		if !ok {
			return false
		}
		if rec.ParentID == ancestorID {
			return true
		}
		cur = rec.ParentID
	}
	return false
}

func collectSubtreeIDs(agents map[string]SubagentRecord, rootID string) []string {
	var result []string
	visited := make(map[string]bool)
	queue := []string{rootID}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if visited[cur] {
			continue
		}
		if _, exists := agents[cur]; !exists {
			continue
		}
		visited[cur] = true
		result = append(result, cur)
		for id, rec := range agents {
			if rec.ParentID == cur && !visited[id] {
				queue = append(queue, id)
			}
		}
	}
	return result
}
