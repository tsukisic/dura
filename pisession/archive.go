// Package pisession decodes Pi v3 JSONL transcripts and encodes GoPi histories
// in the same format. Archive.Entries can seed a session.Store, and Records
// retain source fields that do not have a GoPi transcript representation.
package pisession

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/session"
)

const version = 3

// Archive is one session and all its branches in append order. Metadata holds
// extra header fields. Records holds the original v3 records by entry ID so
// provider data, extension records, and other metadata survive round trips.
type Archive struct {
	ID        string
	CWD       string
	Timestamp time.Time
	Entries   []session.Entry
	Metadata  map[string]json.RawMessage
	Records   map[string]json.RawMessage
}

type fields = map[string]json.RawMessage

type header struct {
	Type      string
	Version   int
	ID        string
	CWD       string
	Timestamp time.Time
}

type record struct {
	Type      string
	ID        string
	ParentID  string
	Timestamp time.Time
}

func parseFields(data []byte) (fields, error) {
	var obj fields
	if err := json.Unmarshal(data, &obj); err != nil {
		return nil, err
	}
	if obj == nil {
		return nil, errors.New("expected a JSON object")
	}
	return obj, nil
}

func put(obj fields, key string, value any) error {
	data, err := json.Marshal(value)
	if err == nil {
		obj[key] = data
	}
	return err
}

// Decode reads a Pi archive. Legacy v1 and v2 records are upgraded to v3.
func Decode(reader io.Reader) (Archive, error) {
	archive := Archive{Records: make(map[string]json.RawMessage)}
	input := bufio.NewReader(reader)
	indices := make(map[string]int)
	selections := map[string]modelSelection{"": {level: provider.ThinkingOff}}
	var format int
	for lineNumber := 1; ; lineNumber++ {
		line, readErr := input.ReadBytes('\n')
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return Archive{}, readErr
		}
		line = bytes.TrimSpace(bytes.TrimPrefix(line, []byte("\xef\xbb\xbf")))
		if len(line) != 0 {
			var err error
			if format == 0 {
				format, err = decodeHeader(line, &archive)
			} else {
				err = decodeEntry(line, format, &archive, indices, selections)
			}
			if err != nil {
				return Archive{}, fmt.Errorf("Pi session line %d: %w", lineNumber, err)
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
	}
	if format == 0 {
		return Archive{}, errors.New("Pi session header is missing")
	}
	return archive, nil
}

func decodeHeader(line []byte, out *Archive) (int, error) {
	var h header
	if err := json.Unmarshal(line, &h); err != nil {
		return 0, err
	}
	if h.Type != "session" || h.ID == "" || h.Timestamp.IsZero() {
		return 0, errors.New("expected a session header with an ID and timestamp")
	}
	if h.Version == 0 {
		h.Version = 1
	}
	if h.Version < 1 || h.Version > version {
		return 0, fmt.Errorf("unsupported session version %d", h.Version)
	}
	obj, err := parseFields(line)
	if err != nil {
		return 0, err
	}
	for _, key := range []string{"type", "version", "id", "cwd", "timestamp"} {
		delete(obj, key)
	}
	out.ID, out.CWD, out.Timestamp, out.Metadata = h.ID, h.CWD, h.Timestamp, obj
	return h.Version, nil
}

func decodeEntry(line []byte, format int, out *Archive, indices map[string]int, selections map[string]modelSelection) error {
	var base record
	if err := json.Unmarshal(line, &base); err != nil {
		return err
	}
	if base.Type == "" || base.Type == "session" || base.Timestamp.IsZero() {
		return errors.New("expected a transcript entry with a type and timestamp")
	}
	obj, err := parseFields(line)
	if err != nil {
		return err
	}
	if format == 1 {
		if err := migrateV1(&base, obj, out.Entries); err != nil {
			return err
		}
	}
	if format < 3 && base.Type == "message" {
		msg, err := parseFields(obj["message"])
		if err != nil {
			return err
		}
		if string(msg["role"]) == `"hookMessage"` {
			msg["role"] = json.RawMessage(`"custom"`)
			if err := put(obj, "message", msg); err != nil {
				return err
			}
		}
	}
	if err := validateLink(base.ID, base.ParentID, indices); err != nil {
		return err
	}
	entry, err := project(base, obj)
	if err != nil {
		return err
	}
	selection, err := projectModel(base, obj, entry.Model, selections[base.ParentID])
	if err != nil {
		return err
	}
	selections[base.ID] = selection
	if entry.Model == "" && selection != selections[base.ParentID] {
		entry.Model = selection.selector()
	}
	if entry.Compaction != nil {
		entry.Compaction.FirstKeptID, err = usableAnchor(entry, out.Entries, indices)
		if err != nil {
			return err
		}
	}
	indices[entry.ID] = len(out.Entries)
	out.Entries = append(out.Entries, entry)
	if format == version {
		out.Records[entry.ID] = bytes.Clone(line)
	} else {
		out.Records[entry.ID], err = json.Marshal(obj)
	}
	return err
}

func validateLink(id, parent string, indices map[string]int) error {
	if id == "" {
		return errors.New("entry has no ID")
	}
	if _, found := indices[id]; found {
		return fmt.Errorf("duplicate entry %q", id)
	}
	if _, found := indices[parent]; parent != "" && !found {
		return fmt.Errorf("entry %q has unknown parent %q", id, parent)
	}
	return nil
}

func migrateV1(base *record, obj fields, prior []session.Entry) error {
	base.ID = "pi-v1-" + strconv.Itoa(len(prior)+1)
	if len(prior) > 0 {
		base.ParentID = prior[len(prior)-1].ID
	}
	if err := put(obj, "id", base.ID); err != nil {
		return err
	}
	obj["parentId"] = json.RawMessage("null")
	if base.ParentID != "" {
		if err := put(obj, "parentId", base.ParentID); err != nil {
			return err
		}
	}
	if base.Type != "compaction" {
		return nil
	}
	index := len(prior) + 1
	if raw, ok := obj["firstKeptEntryIndex"]; ok {
		if err := json.Unmarshal(raw, &index); err != nil {
			return err
		}
		delete(obj, "firstKeptEntryIndex")
	}
	anchor := base.ID
	if index > 0 && index <= len(prior) {
		anchor = prior[index-1].ID
	}
	return put(obj, "firstKeptEntryId", anchor)
}

// Encode writes a v3 header and each transcript entry as a JSON line.
func Encode(writer io.Writer, archive Archive) error {
	if archive.ID == "" || archive.Timestamp.IsZero() {
		return errors.New("Pi session requires an ID and timestamp")
	}
	return encodeArchive(writer, archive)
}
