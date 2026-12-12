package orchestrate

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tsukisic/dura/durable"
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
	MaxOutputBytes int                       `json:"maxOutputBytes,omitempty"`
	NextSeq        int                       `json:"nextSeq,omitempty"`
	Agents         map[string]SubagentRecord `json:"agents,omitempty"`
	OpDedup        map[string]TurnAssignment `json:"opDedup,omitempty"`
}

func (s *SubagentTreeState) initMaps() {
	if s.Agents == nil {
		s.Agents = make(map[string]SubagentRecord)
	}
	if s.OpDedup == nil {
		s.OpDedup = make(map[string]TurnAssignment)
	}
}

// SubagentRecord stores the durable configuration and cancellation decision of a tree node.
type SubagentRecord struct {
	ID        string    `json:"id"`
	ParentID  string    `json:"parentId,omitempty"`
	Depth     int       `json:"depth"`
	Mode      string    `json:"mode"` // "readonly" | "host" | "sandbox" | "explorer" | "worker"
	WorkDir   string    `json:"workDir"`
	Cancelled bool      `json:"cancelled"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// TurnAssignment records a deduplicated spawn/send admission keyed by caller tool TaskID.
type TurnAssignment struct {
	AgentID      string         `json:"agentId"`
	Turn         int            `json:"turn"`
	TurnKey      string         `json:"turnKey"`
	GenerationID durable.TaskID `json:"generationId"`
}

// WaitTarget pins a specific subagent turn and its submission key for wait_subagents.
type WaitTarget struct {
	AgentID      string         `json:"agentId"`
	Turn         int            `json:"turn"`
	TurnKey      string         `json:"turnKey"`
	GenerationID durable.TaskID `json:"generationId"`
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

func readTreeStateTx(tx *durable.Tx) (SubagentTreeState, error) {
	return readTreeState(tx.Document)
}

// DecodeSubagentRecords reads only the tree records needed to rebuild child tool catalogs.
func DecodeSubagentRecords(docs map[string]durable.Document) (map[string]SubagentRecord, error) {
	doc, ok := docs[subagentsDocKey]
	if !ok || doc.Version != subagentsDocVersion {
		return nil, nil
	}
	var tree struct {
		Agents map[string]SubagentRecord `json:"agents"`
	}
	if err := json.Unmarshal(doc.Value, &tree); err != nil {
		return nil, fmt.Errorf("orchestrate: decode %s: %w", subagentsDocKey, err)
	}
	return tree.Agents, nil
}

func writeTreeStateTx(tx *durable.Tx, state SubagentTreeState) error {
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

func parseSubagentTurnNumber(turnKey string) int {
	idx := strings.LastIndex(turnKey, ":turn:")
	if idx < 0 {
		return 0
	}
	n, err := strconv.Atoi(turnKey[idx+len(":turn:"):])
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func turnTarget(sub durable.TurnSubmission) (WaitTarget, error) {
	id := sub.ConversationID
	turn := parseSubagentTurnNumber(sub.TurnKey)
	if !sub.IsPrimary || turn <= 0 || sub.TurnKey != subagentTurnKey(id, turn) || sub.GenerationID == 0 {
		return WaitTarget{}, fmt.Errorf("orchestrate: invalid turn %q for subagent %q", sub.TurnKey, id)
	}
	return WaitTarget{AgentID: id, Turn: turn, TurnKey: sub.TurnKey, GenerationID: sub.GenerationID}, nil
}

type subagentTurnView struct {
	WaitTarget
	Submission durable.TurnSubmission
}

func (v subagentTurnView) running() bool { return !v.Submission.Status.Terminal() }

func readTurnViewTx(tx *durable.Tx, rec SubagentRecord) (subagentTurnView, error) {
	sub, err := tx.LatestSubmission(rec.ID)
	if err != nil {
		return subagentTurnView{}, fmt.Errorf("orchestrate: latest turn for subagent %q: %w", rec.ID, err)
	}
	target, err := turnTarget(sub)
	return subagentTurnView{WaitTarget: target, Submission: sub}, err
}

func subagentOpKey(parentAgentID string, toolTaskID durable.TaskID) string {
	if parentAgentID == "" {
		return fmt.Sprintf("%s:%d", rootNamespace, toolTaskID)
	}
	return fmt.Sprintf("%s:%d", parentAgentID, toolTaskID)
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
