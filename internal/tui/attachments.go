package tui

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/internal/autocomplete"
)

type attachmentLoader interface {
	LoadAttachment(string) (agent.Block, error)
}

func (m *model) attachmentLoader() attachmentLoader {
	for _, commands := range m.commands {
		if loader, ok := commands.(attachmentLoader); ok {
			return loader
		}
	}
	return nil
}

func (m *model) workingDirectory() string {
	for _, commands := range m.commands {
		if host, ok := commands.(interface{ WorkingDirectory() string }); ok {
			return host.WorkingDirectory()
		}
	}
	return ""
}

func (m *model) expandPrompt(text string) (string, bool) {
	for _, commands := range m.commands {
		if host, ok := commands.(interface{ ExpandPromptInput(string) (string, bool) }); ok {
			if expanded, found := host.ExpandPromptInput(text); found {
				return expanded, true
			}
		}
	}
	return text, false
}

func (m *model) userMessage(draft string) (agent.Message, error) {
	message := agent.Message{Role: "user"}
	text := draft
	if loader := m.attachmentLoader(); loader != nil {
		var remaining strings.Builder
		var attachments []agent.Block
		offset := 0
		err := autocomplete.FileReferences(draft, func(start, end int, token string) error {
			if token == "" {
				return nil
			}
			path := token
			if strings.HasPrefix(path, "\"") {
				var err error
				path, err = strconv.Unquote(path)
				if err != nil || path == "" {
					return fmt.Errorf("Use @path or @\"path with spaces\"")
				}
			}
			block, err := loader.LoadAttachment(path)
			if err != nil {
				return fmt.Errorf("@%s: %w", path, err)
			}
			remaining.WriteString(draft[offset:start])
			offset = end
			attachments = append(attachments, block)
			return nil
		})
		if err != nil {
			return message, err
		}
		if len(attachments) != 0 {
			remaining.WriteString(draft[offset:])
			text = strings.TrimSpace(remaining.String())
			message.Content = attachments
		}
	}
	text, _ = m.expandPrompt(text)
	if strings.TrimSpace(text) != "" {
		message.Content = append([]agent.Block{{Type: "text", Text: text}}, message.Content...)
	}
	message.Content = append(message.Content, m.images...)
	return message, nil
}

func (m *model) editorOffset() int {
	value := m.editor.Value()
	row, column := m.editor.Line(), m.editor.Column()
	offset := 0
	for range row {
		offset += strings.IndexByte(value[offset:], '\n') + 1
	}
	for range column {
		_, size := utf8.DecodeRuneInString(value[offset:])
		offset += size
	}
	return offset
}
