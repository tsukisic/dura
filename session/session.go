package session

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/internal/userinput"
	"github.com/tsukisic/gopi/sdk"
)

var (
	ErrBusy           = errors.New("session operation in progress")
	ErrIdle           = errors.New("session is not accepting queued input")
	ErrNoContinuation = errors.New("session has no pending conversation to resume")
)

type Config struct {
	CWD            string // workspace for newly created transcripts
	Provider       agent.Provider
	Model          string
	System         string
	Tools          []agent.Tool
	ToolExecution  agent.ToolExecutionMode
	AutoCompaction AutoCompactionConfig
	Controls       *Controls
}

type Session struct {
	store          Store
	autoCompaction AutoCompactionConfig
	controls       *Controls

	mu          sync.Mutex
	provider    agent.Provider
	model       string
	baseModel   string
	system      string
	catalog     *toolCatalog
	requestDone chan struct{}
	inputCalls  userinput.Calls
	active      *operation
	history     history
	subscribers []*subscriber
	emitMu      sync.Mutex
}

type operation struct {
	ctx       context.Context
	cancel    context.CancelFunc
	accepting bool
	steer     []agent.Message
	followUp  []agent.Message
}

type subscriber struct {
	listen func(agent.Event)
}

var _ sdk.Conversation = (*Session)(nil)

// New creates a session with an in-memory transcript.
func New(config Config) (*Session, error) {
	return newSession(config, nil)
}

func newSession(config Config, store Store) (*Session, error) {
	if config.Provider == nil {
		return nil, errors.New("session requires a provider")
	}
	if strings.TrimSpace(config.Model) == "" {
		return nil, errors.New("session requires a model")
	}
	if err := config.AutoCompaction.Validate(); err != nil {
		return nil, err
	}
	controls, err := config.ExecutionControls()
	if err != nil {
		return nil, err
	}
	catalog, err := newToolCatalog(config.Tools)
	if err != nil {
		return nil, err
	}
	return &Session{
		provider:       config.Provider,
		system:         config.System,
		store:          store,
		autoCompaction: config.AutoCompaction,
		controls:       controls,
		model:          config.Model,
		baseModel:      config.Model,
		catalog:        catalog,
		history:        history{byID: make(map[string]int)},
	}, nil
}

// OpenStore restores a transcript from a caller-supplied store.
func OpenStore(ctx context.Context, store Store, config Config) (*Session, error) {
	if store == nil {
		return nil, errors.New("session requires a store")
	}
	s, err := newSession(config, store)
	if err != nil {
		return nil, err
	}
	entries, err := store.Load(ctx)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if err := s.history.add(cloneEntry(entry)); err != nil {
			return nil, fmt.Errorf("load session entry %q: %w", entry.ID, err)
		}
	}
	return s, nil
}

func (s *Session) branchModel() string {
	if model := BranchModel(s.history.entries, s.history.head()); model != "" {
		return model
	}
	return s.baseModel
}

// Model returns the model selected for subsequent requests.
func (s *Session) Model() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.model
}

// SetModel selects the model for subsequent requests.
func (s *Session) SetModel(model string) error {
	if strings.TrimSpace(model) == "" {
		return errors.New("session requires a model")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != nil {
		s.model = model
		return nil
	}
	head := s.history.head()
	if BranchModel(s.history.entries, head) == model {
		s.model = model
		return nil
	}
	_, err := s.appendLocked(context.Background(), Entry{Type: EntryBranch, ParentID: head, Model: model})
	return err
}

// SetSystemPrompt replaces the system instructions for subsequent requests.
func (s *Session) SetSystemPrompt(system string) {
	s.mu.Lock()
	s.system = system
	s.mu.Unlock()
}

// Subscribe registers a synchronous listener and returns an idempotent detach function.
// A listener already selected for delivery may receive that event after detach.
func (s *Session) Subscribe(listener func(agent.Event)) func() {
	if listener == nil {
		return func() {}
	}
	sub := &subscriber{listen: listener}
	s.mu.Lock()
	s.subscribers = append(s.subscribers, sub)
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if i := slices.Index(s.subscribers, sub); i >= 0 {
			s.subscribers = slices.Delete(s.subscribers, i, i+1)
		}
	}
}

func (s *Session) emit(event agent.Event) {
	s.emitMu.Lock()
	defer s.emitMu.Unlock()
	s.deliver(event)
}

func (s *Session) deliver(event agent.Event) {
	s.mu.Lock()
	subscribers := slices.Clone(s.subscribers)
	s.mu.Unlock()
	for _, subscriber := range subscribers {
		subscriber.listen(cloneEvent(event))
	}
}

// Busy reports whether an operation owns the session.
func (s *Session) Busy() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active != nil
}

// Abort requests cancellation of the current operation and returns immediately.
func (s *Session) Abort() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != nil {
		s.active.accepting = false
		s.active.cancel()
	}
}

func (s *Session) begin(ctx context.Context, accepting bool) (*operation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != nil {
		return nil, ErrBusy
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	op := &operation{ctx: ctx, cancel: cancel, accepting: accepting}
	s.active = op
	return op, nil
}

func (s *Session) finish(op *operation, event agent.Event, err error) {
	// Deliver the terminal event before any subsequent operation's events. The
	// terminal listener can already observe that the session is idle.
	s.emitMu.Lock()
	defer s.emitMu.Unlock()
	s.mu.Lock()
	op.cancel()
	s.active = nil
	s.mu.Unlock()
	if err != nil {
		event.Error = err.Error()
	}
	if event.Type != "" {
		s.deliver(event)
	}
}

// Steer queues text to join the current exchange at the next model turn.
func (s *Session) Steer(text string) error {
	return s.enqueue(text, true)
}

// FollowUp queues text to start an exchange after the current one settles.
func (s *Session) FollowUp(text string) error {
	return s.enqueue(text, false)
}

func (s *Session) enqueue(text string, steer bool) error {
	if strings.TrimSpace(text) == "" {
		return errors.New("queued input is empty")
	}
	return s.enqueueMessage(textMessage("user", text), steer)
}

func (s *Session) enqueueMessage(message agent.Message, steer bool) error {
	if err := validatePrompt(message); err != nil {
		return err
	}
	s.mu.Lock()
	op := s.active
	if op == nil || !op.accepting || op.ctx.Err() != nil {
		s.mu.Unlock()
		return ErrIdle
	}
	provider := s.provider
	ctx, done := s.inputCalls.Start(op.ctx)
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.inputCalls.Finish(done)
	}()

	message, err := userinput.Transform(ctx, provider, message, validatePrompt)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != op || !op.accepting || ctx.Err() != nil {
		return ErrIdle
	}
	if err != nil {
		return err
	}
	if steer {
		op.steer = append(op.steer, message)
	} else {
		op.followUp = append(op.followUp, message)
	}
	return nil
}

func (s *Session) next(op *operation, moreTools bool) ([]agent.Message, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if op.ctx.Err() == nil {
		steering, followUp := s.controls.QueueModes()
		if len(op.steer) > 0 {
			return TakeQueued(&op.steer, steering), true
		}
		if moreTools {
			return nil, true
		}
		if len(op.followUp) > 0 {
			return TakeQueued(&op.followUp, followUp), true
		}
	}
	op.accepting = false
	return nil, false
}

func textMessage(role, text string) agent.Message {
	return agent.Message{Role: role, Content: []agent.Block{{Type: "text", Text: text}}}
}

func cloneBlock(block agent.Block) agent.Block {
	block.Arguments = slices.Clone(block.Arguments)
	block.ToolPreview = slices.Clone(block.ToolPreview)
	return block
}

func cloneMessage(message agent.Message) agent.Message {
	message.Content = slices.Clone(message.Content)
	for i := range message.Content {
		message.Content[i] = cloneBlock(message.Content[i])
	}
	return message
}

func cloneEvent(event agent.Event) agent.Event {
	event.ToolPreview = slices.Clone(event.ToolPreview)
	if event.Message != nil {
		message := cloneMessage(*event.Message)
		event.Message = &message
	}
	if event.Block != nil {
		block := cloneBlock(*event.Block)
		event.Block = &block
	}
	if event.Usage != nil {
		usage := *event.Usage
		event.Usage = &usage
	}
	return event
}
