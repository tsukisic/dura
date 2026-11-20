package tui

import (
	"context"
	"slices"
	"sync"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
)

const streamingAssistantRow = -1

type extensionRenderKey struct {
	row   int
	block int
	kind  string
}

type extensionRenderResult struct {
	scope   *extensionScope
	key     extensionRenderKey
	version uint64
	stream  *agent.Message
	partial bool
	view    *sdk.UIPresentation
}

type extensionRenderJob struct {
	result extensionRenderResult
	call   *sdk.UICall
	action sdk.UIAction
}

type extensionRenderTick struct{}

type extensionRenderDone struct {
	revision uint64
	results  []extensionRenderResult
}

func (m *model) invalidateExtensionRenders() {
	m.extensionUI.historyRevision++
	clear(m.extensionUI.renders)
}

func (m *model) scheduleExtensionRenders() tea.Cmd {
	u := &m.extensionUI
	if u.rendering || u.renderScheduled {
		return nil
	}
	for _, scope := range u.scopes {
		if scope.alive() && scope.config != nil && len(scope.config.Request.Config.Renderers) > 0 {
			u.renderScheduled = true
			return tea.Tick(40*time.Millisecond, func(time.Time) tea.Msg { return extensionRenderTick{} })
		}
	}
	return nil
}

func (m *model) renderExtensions() tea.Cmd {
	u := &m.extensionUI
	u.renderScheduled = false
	if u.rendering {
		return nil
	}
	owners := make(map[sdk.UIRenderer]*extensionScope)
	for _, scope := range u.scopes {
		if !scope.alive() || scope.config == nil {
			continue
		}
		for _, renderer := range scope.config.Request.Config.Renderers {
			if owners[renderer] == nil {
				owners[renderer] = scope
			}
		}
	}
	if len(owners) == 0 {
		return nil
	}

	t := &m.transcript
	renderContext := sdk.UIRenderContext{
		Width: m.width, Expanded: m.tools, CWD: m.workingDirectory(),
		Theme: sdk.UITheme{Name: m.theme, Colors: m.resolvedColors},
	}
	const batchSize = 4
	var jobs []extensionRenderJob
	add := func(key extensionRenderKey, action sdk.UIAction, version uint64, tool *toolRun) {
		if len(jobs) == batchSize {
			return
		}
		owner := owners[sdk.UIRenderer{Kind: key.kind, Name: action.Name}]
		var stream *agent.Message
		if key.row == streamingAssistantRow {
			stream = t.assistant
			version = t.assistantVersion
		}
		cached := u.renders[key]
		if owner == nil || cached.scope == owner && cached.version == version && cached.stream == stream {
			return
		}
		ctx := renderContext
		ctx.IsPartial = stream != nil
		ctx.IsError = action.Message != nil && action.Message.IsError
		if action.Call != nil {
			ctx.Args = action.Call.Arguments
			// The agent only emits a tool_call block once its arguments are ready.
			ctx.ArgsComplete = true
			ctx.IsPartial = true
		}
		if tool != nil {
			ctx.ExecutionStarted = tool.started
			ctx.IsPartial = tool.status == "Running"
			ctx.IsError = tool.status == "Failed"
		}
		if stream != nil && action.Message != nil {
			snapshot := *action.Message
			snapshot.Content = slices.Clone(snapshot.Content)
			action.Message = &snapshot
		}
		action.Kind, action.UIRenderContext = key.kind, &ctx
		jobs = append(jobs, extensionRenderJob{
			result: extensionRenderResult{scope: owner, key: key, version: version, stream: stream, partial: ctx.IsPartial},
			call:   owner.config, action: action,
		})
	}
	addMessage := func(index int, id string, message *agent.Message) {
		add(extensionRenderKey{row: index, kind: "message"}, sdk.UIAction{
			Name: message.Role, EntryID: id, Message: message,
		}, 0, nil)
		for blockIndex, block := range message.Content {
			if block.Type != "tool_call" {
				continue
			}
			tool := t.toolCalls[block.ID].run
			var version uint64
			if tool != nil {
				version = tool.version
			}
			add(extensionRenderKey{row: index, block: blockIndex, kind: "toolCall"}, sdk.UIAction{
				Name: block.Name, EntryID: id, ToolCallID: block.ID, Call: &block,
			}, version, tool)
		}
	}
	if t.assistant != nil {
		addMessage(streamingAssistantRow, "", t.assistant)
	}
	for index, row := range slices.Backward(t.rows) {
		if len(jobs) == batchSize {
			break
		}
		switch {
		case row.extensionEntry != nil:
			add(extensionRenderKey{row: index, kind: "entry"}, sdk.UIAction{
				Name: row.extensionEntry.CustomType, Entry: row.extensionEntry,
			}, 0, nil)
		case row.tool != nil:
			tool := row.tool
			action := sdk.UIAction{
				Name: tool.name, EntryID: tool.entryID, ToolCallID: tool.id, Message: tool.message, Output: tool.output, Error: tool.err,
			}
			if call := t.toolCalls[tool.id]; call.block.Type != "" {
				action.Call = &call.block
			}
			add(extensionRenderKey{row: index, kind: "toolResult"}, action, tool.version, tool)
		case row.title == "Compaction":
			add(extensionRenderKey{row: index, kind: "entry"}, sdk.UIAction{
				Name: "compaction", EntryID: row.id, Message: &row.message,
			}, 0, nil)
		case row.title == "" && row.message.Role != "" && row.message.Role != "tool":
			addMessage(index, row.id, &row.message)
		}
	}
	if len(jobs) == 0 {
		return nil
	}
	u.rendering = true
	revision, ctx := u.historyRevision, m.ctx
	return func() tea.Msg { return runExtensionRenders(ctx, revision, jobs) }
}

func runExtensionRenders(ctx context.Context, revision uint64, jobs []extensionRenderJob) extensionRenderDone {
	done := extensionRenderDone{revision: revision, results: make([]extensionRenderResult, len(jobs))}
	var workers sync.WaitGroup
	for i, job := range jobs {
		workers.Go(func() {
			result, err := job.call.Invoke(ctx, job.action)
			if err == nil {
				job.result.view = result.Presentation
			}
			done.results[i] = job.result
		})
	}
	workers.Wait()
	return done
}

func (m *model) finishExtensionRenders(done extensionRenderDone) tea.Cmd {
	u := &m.extensionUI
	u.rendering = false
	if done.revision == u.historyRevision {
		if u.renders == nil {
			u.renders = make(map[extensionRenderKey]extensionRenderResult)
		}
		for _, result := range done.results {
			if result.scope.alive() && (result.key.row != streamingAssistantRow || result.stream == m.transcript.assistant) {
				u.renders[result.key] = result
			}
		}
		m.refresh()
	}
	return m.scheduleExtensionRenders()
}
