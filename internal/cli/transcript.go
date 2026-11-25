package cli

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/session"
	"github.com/tsukisic/gopi/transcript"
	"github.com/tsukisic/gopi/workspace"
)

var transcriptPage = template.Must(template.New("transcript").Parse(`<!doctype html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>GoPi conversation</title><style>body{font:16px/1.5 system-ui;max-width:54rem;margin:auto;padding:2rem}pre{white-space:pre-wrap;overflow-wrap:anywhere}article{border-top:1px solid #aaa}h2{font-size:1rem}</style></head>
<body>{{range .}}<article><h2>{{.Role}}</h2>{{range .Content}}{{if eq .Type "tool_call"}}<pre>{{.Name}} {{printf "%s" .Arguments}}</pre>{{else if eq .Type "image"}}<p>Image ({{.MIMEType}})</p>{{else}}<pre>{{.Text}}</pre>{{end}}{{end}}</article>{{end}}</body></html>`))

type transcriptArchive struct {
	transcript.TranscriptMetadata
	Entries []transcript.Entry
}

type historyReader interface{ Entries() []transcript.Entry }

func exportTranscript(w io.Writer, path string, conversation sdk.Conversation) error {
	tree, ok := conversation.(historyReader)
	if !ok {
		switch strings.ToLower(filepath.Ext(path)) {
		case ".html", ".htm":
			return transcriptPage.Execute(w, conversation.Messages())
		case ".jsonl":
			return errors.New("this engine does not support tree export")
		default:
			return errors.New("choose an .html or .jsonl export path")
		}
	}
	var source string
	if p, ok := conversation.(interface{ Path() string }); ok {
		source = p.Path()
	}
	history, hasHead := conversation.(interface{ Head() string })
	var head string
	if hasHead {
		head = history.Head()
	}
	entries := tree.Entries()
	if !hasHead {
		head = lastEntryID(entries)
	}
	archive, err := archiveEntries(context.Background(), source, entries)
	if err != nil {
		return err
	}
	return exportArchive(w, path, archive, head)
}

func archiveEntries(ctx context.Context, path string, entries []transcript.Entry) (transcriptArchive, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return transcriptArchive{}, err
	}
	stamp := time.Now().UTC()
	if len(entries) > 0 && !entries[0].Time.IsZero() {
		stamp = entries[0].Time
	}
	var id string
	if path != "" {
		name := filepath.Base(path)
		id = strings.TrimSuffix(name, filepath.Ext(name))
	}
	if id == "" {
		id = rand.Text()
	}
	if path != "" {
		metadata, _, err := workspace.ReadTranscriptMetadata(ctx, path)
		if err != nil {
			return transcriptArchive{}, err
		}
		id = metadata.ID
		if metadata.CWD != "" {
			cwd = metadata.CWD
		}
		if !metadata.Timestamp.IsZero() {
			stamp = metadata.Timestamp
		}
	}
	archive := transcriptArchive{TranscriptMetadata: transcript.TranscriptMetadata{ID: id, CWD: cwd, Timestamp: stamp}, Entries: entries}
	return archive, nil
}

func lastEntryID(entries []transcript.Entry) string {
	if len(entries) == 0 {
		return ""
	}
	return entries[len(entries)-1].ID
}

func exportArchive(w io.Writer, path string, archive transcriptArchive, head string) error {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".html", ".htm":
		// Render the selected branch's original messages, including those
		// represented by a summary in the model's current context.
		branch, err := transcript.Branch(archive.Entries, head)
		if err != nil {
			return err
		}
		var messages []agent.Message
		for _, entry := range branch {
			if entry.Message != nil {
				messages = append(messages, *entry.Message)
			} else if entry.BranchSummary != nil {
				message := entry.BranchSummary.Message()
				message.Role = "Branch summary"
				messages = append(messages, message)
			}
		}
		return transcriptPage.Execute(w, messages)
	case ".jsonl":
		encoder := json.NewEncoder(w)
		if err := transcript.EncodeTranscriptHeader(encoder, archive.TranscriptMetadata); err != nil {
			return err
		}
		for _, entry := range archive.Entries {
			if err := encoder.Encode(entry); err != nil {
				return err
			}
		}
		return nil
	default:
		return errors.New("choose an .html or .jsonl export path")
	}
}

func writeTranscript(path string, conversation sdk.Conversation) error {
	return writeExport(path, func(w io.Writer) error { return exportTranscript(w, path, conversation) })
}

func writeExport(path string, render func(io.Writer) error) error {
	// Publish only a complete export and preserve an existing destination.
	tmp, err := os.CreateTemp(filepath.Dir(path), ".gopi-export-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	err = render(tmp)
	if err = errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	return os.Link(tmp.Name(), path)
}

func exportSaved(ctx context.Context, o options, out io.Writer) error {
	if len(o.args) > 1 {
		return errors.New("--export accepts an input and one optional output path")
	}
	path := o.exportPath
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s is not a session file", path)
	}
	dst := strings.TrimSuffix(path, filepath.Ext(path)) + ".html"
	if len(o.args) == 1 {
		dst = o.args[0]
	}
	archive, err := readSavedArchive(ctx, path)
	if err != nil {
		return err
	}
	if err := writeExport(dst, func(w io.Writer) error { return exportArchive(w, dst, archive, lastEntryID(archive.Entries)) }); err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, dst)
	return err
}

func readSavedArchive(ctx context.Context, path string) (transcriptArchive, error) {
	if err := ctx.Err(); err != nil {
		return transcriptArchive{}, err
	}
	engine, err := detectEngine(path)
	if err != nil {
		return transcriptArchive{}, err
	}
	if engine == "durable" {
		entries, err := durablesession.ReadTranscript(ctx, path)
		if err != nil {
			return transcriptArchive{}, err
		}
		return archiveEntries(ctx, path, entries)
	}

	entries, err := session.ReadEntries(ctx, path)
	if err != nil {
		return transcriptArchive{}, err
	}
	return archiveEntries(ctx, path, entries)
}
