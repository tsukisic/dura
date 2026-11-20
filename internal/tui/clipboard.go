package tui

import (
	"encoding/json"
	"fmt"
	"os/exec"
	"runtime"
	"strings"
	"unicode"
	"unicode/utf8"

	"charm.land/bubbles/v2/textarea"
	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/internal/autocomplete"
)

// Cocoa exposes copied Finder items and image data on the same pasteboard as
// pbpaste. JXA keeps the Darwin build independent of cgo and Xcode.
const readPasteboard = `
ObjC.import('AppKit');
function run() {
    const board = $.NSPasteboard.generalPasteboard;
    const items = board.pasteboardItems;
    const files = [];
    if (!items.isNil()) {
        for (let i = 0; i < items.count; i++) {
            const item = items.objectAtIndex(i);
            const value = item.stringForType("public.file-url");
            if (!value.isNil()) {
                const url = $.NSURL.URLWithString(value);
                if (url.isFileURL) files.push(ObjC.unwrap(url.path));
            }
        }
    }
    if (files.length > 0) return JSON.stringify({ files: files });
    let png = board.dataForType($.NSPasteboardTypePNG);
    if (png.isNil()) {
        const tiff = board.dataForType($.NSPasteboardTypeTIFF);
        if (!tiff.isNil()) {
            const bitmap = $.NSBitmapImageRep.imageRepWithData(tiff);
            png = bitmap.representationUsingTypeProperties($.NSBitmapImageFileTypePNG, {});
        }
    }
    if (!png.isNil()) {
        return JSON.stringify({ png: ObjC.unwrap(png.base64EncodedStringWithOptions(0)) });
    }
    return JSON.stringify({ text: ObjC.unwrap(board.stringForType($.NSPasteboardTypeString)) || "" });
}`

type pastedClipboard struct {
	revision uint64
	offset   int
	Text     string
	Files    []string
	PNG      string
	err      error
}

func (m *model) pasteClipboard() tea.Cmd {
	if runtime.GOOS != "darwin" {
		return textarea.Paste
	}
	paste := pastedClipboard{revision: m.editorRevision, offset: m.editorOffset()}
	return func() tea.Msg {
		data, err := exec.CommandContext(m.ctx, "/usr/bin/osascript", "-l", "JavaScript", "-e", readPasteboard).Output()
		if err == nil {
			err = json.Unmarshal(data, &paste)
		}
		paste.err = err
		return paste
	}
}

func (m *model) applyClipboard(paste pastedClipboard) tea.Cmd {
	if m.editorRevision != paste.revision || m.editorOffset() != paste.offset ||
		m.panel != nil || m.extensionUI.current() != nil {
		return nil
	}
	if paste.err != nil {
		return textarea.Paste
	}
	shell := strings.HasPrefix(strings.TrimSpace(m.editor.Value()), "!")
	if len(paste.Files) > 0 {
		paths := make([]string, 0, len(paste.Files))
		for _, path := range paste.Files {
			if strings.ContainsFunc(path, unicode.IsControl) {
				m.notice = "Clipboard path contains a control character"
				return nil
			}
			switch {
			case shell:
				paths = append(paths, "'"+strings.ReplaceAll(path, "'", `'\''`)+"'")
			case m.attachmentLoader() != nil:
				paths = append(paths, autocomplete.FileReference(path))
			default:
				paths = append(paths, path)
			}
		}
		value := m.editor.Value()
		text := strings.Join(paths, " ")
		if paste.offset > 0 {
			r, _ := utf8.DecodeLastRuneInString(value[:paste.offset])
			if !unicode.IsSpace(r) {
				text = " " + text
			}
		}
		return m.updateEditor(tea.PasteMsg{Content: text + " "})
	}
	if paste.PNG != "" && !shell {
		m.images = append(m.images, agent.Block{Type: "image", MIMEType: "image/png", Data: paste.PNG})
		m.notice = ""
	} else if paste.PNG != "" {
		m.notice = "Paste a file path to use it in a shell command"
	} else if paste.Text != "" {
		return m.updateEditor(tea.PasteMsg{Content: paste.Text})
	}
	return nil
}

func (m *model) attachmentStatus() string {
	if len(m.images) == 1 {
		return "1 clipboard image attached"
	}
	return fmt.Sprintf("%d clipboard images attached", len(m.images))
}
