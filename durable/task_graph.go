package durable

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"time"
)

// TaskGraph is a detached view of the live tasks in a database. Task IDs
// retain their owner edges until settlement. Commit identifies the stored
// snapshot even when a registry update independently changes Blocked.
type TaskGraph struct {
	Commit CommitSeq
	Tasks  map[TaskID]TaskGraphNode
}

// TaskGraphNode describes what a task is doing or waiting for. The owner is
// zero for roots. When waiting, On contains the dependencies. An empty
// Policy indicates a legacy direct-child wait. When completing, Outcome is
// the held result status.
type TaskGraphNode struct {
	ID              TaskID
	Owner           TaskID
	Kind            string
	Version         int
	Status          TaskStatus
	Phase           string
	CancelRequested bool
	Background      bool
	Restarts        int
	On              []TaskID
	Policy          WaitPolicy
	Until           time.Time
	Signals         []string
	Outcome         TaskStatus
	Blocked         TaskGraphBlocked
}

// TaskGraphBlocked describes an unavailable task definition.
type TaskGraphBlocked string

const (
	TaskGraphMissingTask TaskGraphBlocked = "missing_task"
	TaskGraphTaskTooOld  TaskGraphBlocked = "task_too_old"
)

// TaskGraph reads the committed task graph in one SQLite read transaction.
func (r *Runtime) TaskGraph(ctx context.Context) (TaskGraph, error) {
	if _, err := r.updates(); err != nil {
		return TaskGraph{}, err
	}
	if err := r.lockRead(ctx); err != nil {
		return TaskGraph{}, err
	}
	defer r.unlockPublished()
	raw, err := r.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return TaskGraph{}, err
	}
	defer raw.Rollback()
	graph := TaskGraph{Tasks: make(map[TaskID]TaskGraphNode)}
	if err := raw.QueryRowContext(ctx, "SELECT coalesce(max(seq), 0) FROM commits").Scan(&graph.Commit); err != nil {
		return TaskGraph{}, err
	}
	rows, err := raw.QueryContext(ctx, `SELECT id, coalesce(owner, 0), kind, version,
		status, phase, cancel_requested, background, restarts, park, held_status FROM tasks
		WHERE `+liveTask)
	if err != nil {
		return TaskGraph{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var node TaskGraphNode
		var parked []byte
		var held TaskStatus
		err := rows.Scan(&node.ID, &node.Owner, &node.Kind, &node.Version, &node.Status,
			&node.Phase, &node.CancelRequested, &node.Background, &node.Restarts, &parked, &held)
		if err != nil {
			return TaskGraph{}, err
		}
		var state park
		if parked != nil {
			if err := json.Unmarshal(parked, &state); err != nil {
				return TaskGraph{}, err
			}
		}
		switch node.Status {
		case Waiting:
			node.On, node.Policy = state.waitTargets(), state.Policy
		case Sleeping:
			node.Until, node.Signals = state.Until, state.Signals
		case Completing:
			node.Outcome = held
		}
		graph.Tasks[node.ID] = node
	}
	if err := rows.Err(); err != nil {
		return TaskGraph{}, err
	}
	r.addTaskGraphBlockedReasons(graph)
	if err := raw.Commit(); err != nil {
		return TaskGraph{}, err
	}
	return graph, nil
}

func (r *Runtime) addTaskGraphBlockedReasons(graph TaskGraph) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, node := range graph.Tasks {
		if node.Status == Completing || node.CancelRequested {
			continue
		}
		_, node.Blocked = r.resolveDefinitionLocked(node.Kind, node.Version)
		graph.Tasks[id] = node
	}
}

// TaskGraphSubscription delivers the initial graph and newer states. Updates
// may coalesce when the consumer falls behind. It has one consumer.
type TaskGraphSubscription struct {
	runtime *Runtime
	last    *TaskGraph
	initial TaskGraph
}

// WatchTaskGraph captures the initial graph and follows changes to its nodes.
func (r *Runtime) WatchTaskGraph(ctx context.Context) (*TaskGraphSubscription, error) {
	initial, err := r.TaskGraph(ctx)
	if err != nil {
		return nil, err
	}
	return &TaskGraphSubscription{runtime: r, initial: initial}, nil
}

// ObserveTaskGraph calls observer for the initial graph and subsequent
// snapshots. The caller owns cancellation and may run it in a goroutine.
func (r *Runtime) ObserveTaskGraph(ctx context.Context, observer func(TaskGraph) error) error {
	if observer == nil {
		return errors.New("durable: a task graph observer is required")
	}
	watch, err := r.WatchTaskGraph(ctx)
	if err != nil {
		return err
	}
	for {
		graph, err := watch.Next(ctx)
		if err != nil {
			return err
		}
		if err := observer(graph); err != nil {
			return err
		}
	}
}

// Next returns the initial graph or waits for a change to its live nodes.
func (s *TaskGraphSubscription) Next(ctx context.Context) (TaskGraph, error) {
	if err := ctx.Err(); err != nil {
		return TaskGraph{}, err
	}
	for {
		changed, err := s.runtime.updates()
		if err != nil {
			return TaskGraph{}, err
		}
		if s.last == nil {
			initial := s.initial
			s.initial = TaskGraph{}
			return s.advance(initial), nil
		}
		graph, err := s.runtime.TaskGraph(ctx)
		if err != nil {
			return TaskGraph{}, err
		}
		if !reflect.DeepEqual(s.last.Tasks, graph.Tasks) {
			return s.advance(graph), nil
		}
		if err := awaitWork(ctx, changed, time.Time{}); err != nil {
			return TaskGraph{}, err
		}
	}
}

func (s *TaskGraphSubscription) advance(graph TaskGraph) TaskGraph {
	detached := TaskGraph{Commit: graph.Commit, Tasks: maps.Clone(graph.Tasks)}
	for id, node := range detached.Tasks {
		node.On = append([]TaskID(nil), node.On...)
		node.Signals = append([]string(nil), node.Signals...)
		detached.Tasks[id] = node
	}
	s.last = &graph
	return detached
}
