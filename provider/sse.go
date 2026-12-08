package provider

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/tsukisic/dura/agent"
)

type emitter struct {
	ctx      context.Context
	callback func(agent.Block) error
}

func (e emitter) block(block agent.Block) error {
	if err := e.ctx.Err(); err != nil {
		return err
	}
	if e.callback == nil {
		return nil
	}
	block.Arguments = bytes.Clone(block.Arguments)
	return e.callback(block)
}

func (e emitter) text(kind, text string) error {
	if text == "" {
		return nil
	}
	return e.block(agent.Block{Type: kind, Text: text})
}

type sseEvent struct {
	name string
	data string
}

func (e sseEvent) decode(out any) error {
	if err := json.Unmarshal([]byte(e.data), out); err != nil {
		return fmt.Errorf("provider: decode SSE event %q: %w", e.name, err)
	}
	return nil
}

type sseReader struct {
	reader *bufio.Reader
	first  bool
}

func newSSE(reader io.Reader) *sseReader {
	return &sseReader{reader: bufio.NewReader(reader), first: true}
}

func (s *sseReader) next() (sseEvent, error) {
	var event sseEvent
	var data []string
	for {
		line, err := s.reader.ReadString('\n')
		if err != nil && err != io.EOF {
			return sseEvent{}, err
		}
		line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
		if s.first {
			line = strings.TrimPrefix(line, "\ufeff")
			s.first = false
		}
		if line == "" {
			if len(data) != 0 {
				event.data = strings.Join(data, "\n")
				return event, nil
			}
			event = sseEvent{}
		} else {
			field, value, _ := strings.Cut(line, ":")
			value = strings.TrimPrefix(value, " ")
			switch field {
			case "event":
				event.name = value
			case "data":
				data = append(data, value)
			}
		}
		if err == io.EOF {
			// A few compatible services close after the last data line.
			if len(data) != 0 {
				event.data = strings.Join(data, "\n")
				return event, nil
			}
			return sseEvent{}, io.EOF
		}
	}
}

func streamReadError(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("provider: stream ended before completion: %w", io.ErrUnexpectedEOF)
	}
	return fmt.Errorf("provider: read stream: %w", err)
}
