package agent

import (
	"context"
	"errors"

	"github.com/tsukisic/gopi/internal/providercap"
)

// ErrHookCanceled is returned when an extension declines a lifecycle operation.
var ErrHookCanceled = errors.New("canceled by extension")

type SessionTransition struct {
	Reason              string `json:"reason"`
	PreviousSessionFile string `json:"previousSessionFile,omitempty"`
	TargetSessionFile   string `json:"targetSessionFile,omitempty"`
	EntryID             string `json:"entryId,omitempty"`
	Position            string `json:"position,omitempty"`
}

type SessionLifecycle interface {
	BeforeSessionChange(context.Context, SessionTransition) error
	AfterSessionChange(SessionTransition)
}

type AgentStart struct {
	Message      Message  `json:"message"`
	SystemPrompt string   `json:"systemPrompt"`
	Model        string   `json:"model,omitempty"`
	Thinking     *string  `json:"thinking,omitempty"`
	ActiveTools  []string `json:"activeTools"`
}

type AgentStartPatch struct {
	SystemPrompt *string   `json:"systemPrompt,omitempty"`
	Messages     []Message `json:"messages,omitempty"`
	Model        *string   `json:"model,omitempty"`
	Thinking     *string   `json:"thinking,omitempty"`
	ActiveTools  *[]string `json:"activeTools,omitempty"`
}

// MergeSelection folds a hook's changes into the patch and the next hook's event.
func (p *AgentStartPatch) MergeSelection(event *AgentStart, model, thinking *string, tools *[]string) {
	if model != nil {
		p.Model, event.Model = model, *model
	}
	if thinking != nil {
		p.Thinking, event.Thinking = thinking, thinking
	}
	if tools != nil {
		p.ActiveTools, event.ActiveTools = tools, *tools
	}
}

func PrepareAgentStart(ctx context.Context, provider Provider, event AgentStart) (AgentStartPatch, error) {
	if hooks, ok := providercap.Find[interface {
		BeforeAgentStart(context.Context, AgentStart) (AgentStartPatch, error)
	}](provider); ok {
		return hooks.BeforeAgentStart(ctx, event)
	}
	return AgentStartPatch{}, nil
}

type CompactionEvent struct {
	Reason             string    `json:"reason"`
	WillRetry          bool      `json:"willRetry"`
	CustomInstructions string    `json:"customInstructions,omitempty"`
	FirstKeptEntryID   string    `json:"firstKeptEntryId"`
	TokensBefore       int       `json:"tokensBefore"`
	Messages           []Message `json:"messages,omitempty"`
	EntryID            string    `json:"entryId,omitempty"`
	Summary            string    `json:"summary,omitempty"`
	Usage              *Usage    `json:"usage,omitempty"`
	FromExtension      bool      `json:"fromExtension"`
	Error              string    `json:"error,omitempty"`
	Cancelled          bool      `json:"cancelled,omitempty"`
}

type CompactionPatch struct {
	Summary          string  `json:"summary"`
	FirstKeptEntryID *string `json:"firstKeptEntryId,omitempty"`
	Usage            *Usage  `json:"usage,omitempty"`
}

type CompactionLifecycle interface {
	BeforeCompaction(context.Context, CompactionEvent) (*CompactionPatch, error)
	AfterCompaction(CompactionEvent)
}

type ProviderResponse struct {
	Model   string              `json:"model"`
	Status  int                 `json:"status"`
	Headers map[string][]string `json:"headers"`
}

type providerResponseKey struct{}

func WithProviderResponseHook(ctx context.Context, hook func(ProviderResponse)) context.Context {
	return context.WithValue(ctx, providerResponseKey{}, hook)
}

func NotifyProviderResponse(ctx context.Context, response ProviderResponse) {
	if hook, ok := ctx.Value(providerResponseKey{}).(func(ProviderResponse)); ok {
		hook(response)
	}
}
