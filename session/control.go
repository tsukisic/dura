package session

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/gopi/agent"
)

// Queue contains pending inputs, in the order in which each queue was filled.
type Queue struct {
	Steering []string `json:"steering"`
	FollowUp []string `json:"followUp"`
}

func QueueText(steering, followUp []agent.Message) Queue {
	texts := func(messages []agent.Message) []string {
		values := make([]string, 0, len(messages))
		for _, message := range messages {
			var text strings.Builder
			for _, block := range message.Content {
				if block.Type == "text" {
					text.WriteString(block.Text)
				}
			}
			values = append(values, text.String())
		}
		return values
	}
	return Queue{Steering: texts(steering), FollowUp: texts(followUp)}
}

func (s *Session) Queue(ctx context.Context, clear bool) (Queue, error) {
	if err := ctx.Err(); err != nil {
		return Queue{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active == nil {
		return QueueText(nil, nil), nil
	}
	queue := QueueText(s.active.steer, s.active.followUp)
	if clear {
		s.active.steer, s.active.followUp = nil, nil
	}
	return queue, nil
}

const (
	QueueAll = "all"
	QueueOne = "one-at-a-time"
)

// TakeQueued selects the pending inputs to commit before the next model call.
func TakeQueued(queue *[]agent.Message, mode string) []agent.Message {
	if mode == QueueAll {
		all := *queue
		*queue = nil
		return all
	}
	first := (*queue)[0]
	(*queue)[0] = agent.Message{}
	*queue = (*queue)[1:]
	return []agent.Message{first}
}

// Controls holds live generation options shared by the frontends and engines.
// A workspace can carry the same controls across session switches.
type Controls struct {
	mu                 sync.Mutex
	steering, followUp string
	toolExecution      agent.ToolExecutionMode
	autoCompact        bool
	autoRetry          bool
	retryWait          *retryWait
	retryInterrupters  []*retryInterrupter
}

type retryInterrupter struct{ notify func(error) }

type retryWait struct {
	cancel context.CancelCauseFunc
}

func NewControls(autoRetry bool) *Controls {
	return &Controls{steering: QueueOne, followUp: QueueOne, autoCompact: true, autoRetry: autoRetry}
}

func (c *Controls) QueueModes() (steering, followUp string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.steering, c.followUp
}

func (c *Controls) SetQueueMode(steering bool, mode string) error {
	if mode != QueueAll && mode != QueueOne {
		return fmt.Errorf("invalid queue mode %q", mode)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if steering {
		c.steering = mode
	} else {
		c.followUp = mode
	}
	return nil
}

// ToolExecution returns the policy used by new requests.
func (c *Controls) ToolExecution() agent.ToolExecutionMode {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.toolExecution == "" {
		return agent.ToolExecutionParallel
	}
	return c.toolExecution
}

func (c *Controls) SetToolExecution(mode agent.ToolExecutionMode) error {
	if err := mode.Validate(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.toolExecution = mode
	return nil
}

func (c *Controls) AutoCompaction() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.autoCompact
}

func (c *Controls) SetAutoCompaction(enabled bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.autoCompact = enabled
}

func (c *Controls) AutoRetry() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.autoRetry
}

var errRetryStopped = errors.New("automatic retry is disabled")
var errRetryAborted = errors.New("automatic retry aborted")

func (c *Controls) SetAutoRetry(enabled bool) {
	c.mu.Lock()
	c.autoRetry = enabled
	if !enabled && c.retryWait != nil {
		c.retryWait.cancel(errRetryStopped)
	}
	listeners := slices.Clone(c.retryInterrupters)
	c.mu.Unlock()
	if !enabled {
		for _, listener := range listeners {
			listener.notify(errRetryStopped)
		}
	}
}

func (c *Controls) AbortRetry() {
	c.mu.Lock()
	if c.retryWait != nil {
		c.retryWait.cancel(errRetryAborted)
	}
	listeners := slices.Clone(c.retryInterrupters)
	c.mu.Unlock()
	for _, listener := range listeners {
		listener.notify(errRetryAborted)
	}
}

// OnRetryInterrupted registers a listener for abort and disable requests.
func (c *Controls) OnRetryInterrupted(notify func(error)) func() {
	listener := &retryInterrupter{notify: notify}
	c.mu.Lock()
	c.retryInterrupters = append(c.retryInterrupters, listener)
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.retryInterrupters = slices.DeleteFunc(c.retryInterrupters, func(item *retryInterrupter) bool {
			return item == listener
		})
	}
}

// Stream retries transient failures before any visible output, using the
// provider's retry classification and Retry-After metadata. If a retry starts,
// event closes the current attempt and opens the next attempt and its turn.
func (c *Controls) Stream(ctx context.Context, next agent.Provider, req agent.Request, emit func(agent.Block) error, event func(agent.Event)) (agent.Reply, error) {
	events := retryEvents{emit: event}
	if event != nil {
		events.failed = func(err error) {
			event(agent.Event{Type: agent.EventTurnEnd, Error: err.Error()})
			event(agent.Event{Type: agent.EventAgentAttemptEnd, Error: err.Error(), WillRetry: true})
		}
		events.restart = func() {
			event(agent.Event{Type: agent.EventAgentAttemptStart})
			event(agent.Event{Type: agent.EventTurnStart})
			event(agent.Event{Type: agent.EventMessageStart, Message: &agent.Message{Role: "assistant"}})
		}
	}
	return c.streamWithRetry(ctx, func(ctx context.Context, emit func(agent.Block) error) (agent.Reply, error) {
		return next.Stream(ctx, req, emit)
	}, emit, events)
}

type retryEvents struct {
	emit          func(agent.Event)
	failed        func(error)
	restart       func()
	summaryReason string
	retryPartial  bool
}

func (c *Controls) streamWithRetry(ctx context.Context, produce func(context.Context, func(agent.Block) error) (agent.Reply, error), emit func(agent.Block) error, events retryEvents) (_ agent.Reply, resultErr error) {
	var retries int
	defer func() {
		if retries == 0 || events.emit == nil {
			return
		}
		if events.summaryReason != "" {
			events.emit(agent.Event{Type: agent.EventSummaryRetryFinished})
			return
		}
		end := agent.Event{Type: agent.EventAutoRetryEnd, Attempt: retries}
		if errors.Is(resultErr, errRetryAborted) || errors.Is(resultErr, context.Canceled) || ctx.Err() != nil {
			end.Error = "Retry cancelled"
		} else if resultErr != nil {
			end.Error = resultErr.Error()
		}
		events.emit(end)
	}()
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return agent.Reply{}, err
		}
		emitted := false
		reply, err := produce(ctx, func(block agent.Block) error {
			emitted = true
			if emit != nil {
				return emit(block)
			}
			return nil
		})
		if ctx.Err() != nil {
			return reply, ctx.Err()
		}
		delay, retry := c.ModelRetryDelay(attempt, err)
		if (emitted && !events.retryPartial && events.summaryReason == "") || !retry {
			return reply, err
		}
		retryErr := c.waitForRetry(ctx, delay, func() {
			retries++
			if events.failed != nil {
				events.failed(err)
			}
			if events.emit != nil {
				kind := agent.EventAutoRetryStart
				if events.summaryReason != "" {
					kind = agent.EventSummaryRetryScheduled
				}
				events.emit(agent.Event{Type: kind, Attempt: retries, MaxAttempts: MaxModelRetries, DelayMS: delay.Milliseconds(), Error: err.Error()})
			}
		})
		if retryErr != nil {
			if errors.Is(retryErr, errRetryStopped) {
				return reply, err
			}
			return reply, retryErr
		}
		if events.restart != nil {
			events.restart()
		}
		if events.summaryReason != "" && events.emit != nil {
			events.emit(agent.Event{Type: agent.EventSummaryRetryAttemptStart, Source: "compaction", Reason: events.summaryReason})
		}
	}
}

const MaxModelRetries = 3

// ModelRetryDelay applies the session retry policy. attempt is one-based and
// counts the failed calls before the next retry.
func (c *Controls) ModelRetryDelay(attempt int, err error) (time.Duration, bool) {
	if attempt < 1 || attempt > MaxModelRetries || !c.AutoRetry() || IsContextOverflow(err) {
		return 0, false
	}
	after, ok := agent.ModelRetryAdvice(err)
	if !ok || isBillingError(err) {
		return 0, false
	}
	delay := (2 * time.Second) << (attempt - 1)
	return min(max(delay, after), time.Minute), true
}

// WaitModelRetry applies the live retry controls to an already scheduled wait.
func (c *Controls) WaitModelRetry(ctx context.Context, delay time.Duration, scheduled func()) error {
	return c.waitForRetry(ctx, delay, scheduled)
}

func isBillingError(err error) bool {
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "insufficient_quota") ||
		strings.Contains(message, "quota exceeded") ||
		strings.Contains(message, "billing")
}

func (c *Controls) waitForRetry(ctx context.Context, delay time.Duration, started func()) error {
	c.mu.Lock()
	if !c.autoRetry {
		c.mu.Unlock()
		return errRetryStopped
	}
	waitCtx, cancel := context.WithCancelCause(ctx)
	wait := &retryWait{cancel: cancel}
	c.retryWait = wait
	c.mu.Unlock()
	started()
	defer cancel(nil)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-waitCtx.Done():
	case <-timer.C:
	}
	c.mu.Lock()
	if c.retryWait == wait {
		c.retryWait = nil
	}
	err := context.Cause(waitCtx)
	c.mu.Unlock()
	return err
}

// LiveControls returns the caller's controls or the default for a new engine.
func (c Config) LiveControls() *Controls {
	if c.Controls != nil {
		return c.Controls
	}
	return NewControls(false)
}

// ExecutionControls applies an explicit config mode to the shared controls.
func (c Config) ExecutionControls() (*Controls, error) {
	controls := c.LiveControls()
	if c.ToolExecution != "" {
		if err := controls.SetToolExecution(c.ToolExecution); err != nil {
			return nil, err
		}
	}
	return controls, nil
}

func (s *Session) Controls() *Controls { return s.controls }

type controlledProvider struct {
	next     agent.Provider
	controls *Controls
	event    func(agent.Event)
	reason   string
}

func (p controlledProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return p.controls.streamWithRetry(ctx, func(ctx context.Context, emit func(agent.Block) error) (agent.Reply, error) {
		return p.next.Stream(ctx, req, emit)
	}, emit, retryEvents{emit: p.event, summaryReason: p.reason})
}

// SteerMessage queues text and images for the next turn.
func (s *Session) SteerMessage(message agent.Message) error { return s.enqueueMessage(message, true) }

// FollowUpMessage queues text and images after the current exchange.
func (s *Session) FollowUpMessage(message agent.Message) error {
	return s.enqueueMessage(message, false)
}
