package tui

import (
	"context"
	"errors"
	"strings"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
	journal "github.com/tsukisic/gopi/transcript"
)

type sessionEntry = journal.Entry

type treeConversation interface {
	Entries() []journal.Entry
	Head() string
	Fork(context.Context, string) error
}

type treeItem struct {
	id      string
	label   string
	text    string
	current bool
}

func buildTree(entries []journal.Entry, head string) []treeItem {
	parentOfBranch := make(map[string]string)
	children := make(map[string][]journal.Entry)
	for _, entry := range entries {
		parent := entry.ParentID
		if target, hidden := parentOfBranch[parent]; hidden {
			parent = target
		}
		if entry.Type == journal.EntryBranch {
			parentOfBranch[entry.ID] = parent
			continue
		}
		children[parent] = append(children[parent], entry)
	}
	if parent, hidden := parentOfBranch[head]; hidden {
		head = parent
	}
	item := treeItem{label: "Root", current: head == ""}
	if item.current {
		item.label += " [current]"
	}
	tree := []treeItem{item}
	var addChildren func(string, int)
	addChildren = func(parent string, depth int) {
		for _, entry := range children[parent] {
			var role, text string
			if entry.Message != nil {
				role, text = entry.Message.Role, copyText(*entry.Message)
			} else if entry.Compaction != nil {
				role, text = "compaction", entry.Compaction.Summary
			} else if entry.BranchSummary != nil {
				role, text = "branch summary", entry.BranchSummary.Summary
			}
			label := strings.Repeat("  ", min(5, depth)) + "└ "
			current := entry.ID == head
			if current {
				label += "[current] "
			}
			tree = append(tree, treeItem{id: entry.ID, label: label + entryLabel(role, text), text: text, current: current})
			addChildren(entry.ID, depth+1)
		}
	}
	addChildren("", 0)
	return tree
}

func entryLabel(role, text string) string {
	if text == "" {
		return singleLine(role)
	}
	return singleLine(role) + "  " + singleLine(text)
}

func compactMessage(summary string) agent.Message {
	return agent.Message{Content: []agent.Block{{Type: "text", Text: summary}}}
}

func (m *model) showForkPicker() {
	var host sdk.SessionForker
	for _, commands := range m.commands {
		if forker, ok := commands.(sdk.SessionForker); ok {
			host = forker
			break
		}
	}
	history := m.convo
	entries, ok := history.(interface {
		Entries() []journal.Entry
		Head() string
	})
	if host == nil || !ok {
		m.notice = "Session forking is unavailable"
		return
	}
	p := &panel{title: "Fork session"}
	for _, entry := range activeBranch(entries.Entries(), entries.Head()) {
		if entry.Message == nil || entry.Message.Role != "user" {
			continue
		}
		text := textOf(*entry.Message)
		if strings.TrimSpace(text) == "" {
			continue
		}
		p.items = append(p.items, panelItem{label: singleLine(text), text: text, action: func() tea.Cmd {
			if m.busy() || m.hostCancel != nil {
				m.notice = "Wait for the conversation to finish before forking"
				return nil
			}
			m.panel = nil
			return m.runHostOperation("fork", text, func(ctx context.Context) (string, error) { return host.ForkAt(ctx, entry.ID) })
		}})
	}
	if len(p.items) == 0 {
		m.notice = "No messages to fork from"
		return
	}
	p.index = len(p.items) - 1
	m.openPanel(p)
}

type treeNavigator interface {
	NavigateTree(context.Context, string, journal.TreeOptions) (string, error)
}

func (m *model) showTree() {
	p := newSearchPanel("Session tree", "Search entries", "No matching entries")
	var tree []treeItem
	history, editable := m.convo.(treeConversation)
	if editable {
		tree = buildTree(history.Entries(), history.Head())
	} else {
		for _, message := range m.convo.Messages() {
			text := copyText(message)
			tree = append(tree, treeItem{label: entryLabel(message.Role, text), text: text})
		}
	}
	p.filter = func(query string) []panelItem {
		var items []panelItem
		for _, item := range tree {
			if !matchesPicker(query, item.id+" "+item.label+" "+item.text) {
				continue
			}
			row := panelItem{label: item.label, text: item.text}
			if editable {
				row.action = func() tea.Cmd { return m.chooseTreeEntry(p, history, item) }
			}
			if item.current && strings.TrimSpace(query) == "" {
				p.index = len(items)
			}
			items = append(items, row)
		}
		return items
	}
	p.items = p.filter("")
	m.openPanel(p)
}

func (m *model) chooseTreeEntry(tree *panel, history treeConversation, item treeItem) tea.Cmd {
	if m.busy() || m.hostCancel != nil || m.bash != nil {
		m.notice = "Wait for the current work to finish before selecting a branch"
		return nil
	}
	if item.current || item.id == history.Head() {
		m.panel = nil
		m.notice = "Already at this point"
		return nil
	}
	navigator, ok := history.(treeNavigator)
	if !ok {
		m.panel = nil
		return m.startOperation("Selecting branch", func(ctx context.Context) error {
			return history.Fork(ctx, item.id)
		})
	}
	p := &panel{title: "Summarize branch?", back: func() { m.openPanel(tree) }}
	start := func(options journal.TreeOptions) tea.Cmd {
		return m.navigateTree(tree, navigator, item.id, options)
	}
	p.items = []panelItem{
		{label: "No summary", action: func() tea.Cmd { return start(journal.TreeOptions{}) }},
		{label: "Summarize", action: func() tea.Cmd { return start(journal.TreeOptions{Summarize: true}) }},
		{label: "Summarize with custom instructions", action: func() tea.Cmd {
			input := newPanelInput("What should the summary focus on?")
			m.openPanel(&panel{
				title: "Custom summary instructions", input: &input, back: func() { m.openPanel(p) },
				submitText: func(text string) tea.Cmd {
					return start(journal.TreeOptions{Summarize: true, Instructions: text})
				},
			})
			return nil
		}},
	}
	m.openPanel(p)
	return nil
}

func (m *model) navigateTree(tree *panel, navigator treeNavigator, id string, options journal.TreeOptions) tea.Cmd {
	if m.busy() || m.hostCancel != nil || m.bash != nil {
		m.notice = "Wait for the current work to finish before selecting a branch"
		return nil
	}
	m.panel = nil
	activity := "Selecting branch"
	if options.Summarize {
		activity = "Summarizing branch"
	}
	var draft string
	cmd := m.startOperation(activity, func(ctx context.Context) error {
		var err error
		draft, err = navigator.NavigateTree(ctx, id, options)
		return err
	})
	m.op.whenDone = func(err error) {
		if errors.Is(err, context.Canceled) && m.panel == nil {
			m.openPanel(tree)
		}
		if err == nil && draft != "" && strings.TrimSpace(m.editor.Value()) == "" {
			m.editorRevision++
			m.editor.SetValue(draft)
			m.editor.MoveToEnd()
			m.resetHistoryNavigation()
			m.layout()
		}
	}
	return cmd
}
