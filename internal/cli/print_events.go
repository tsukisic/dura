package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/tsukisic/gopi/agent"
)

func writePrintEvents(s interface {
	Subscribe(func(agent.Event)) func()
}, w io.Writer, onError func(error)) func() error {
	var mu sync.Mutex
	var stopped bool
	var writeErr error
	unsubscribe := s.Subscribe(func(event agent.Event) {
		mu.Lock()
		if stopped || writeErr != nil {
			mu.Unlock()
			return
		}
		err := writeRecord(w, printableEvent(event))
		writeErr = err
		mu.Unlock()
		if err != nil && onError != nil {
			onError(err)
		}
	})
	return func() error {
		mu.Lock()
		wasStopped := stopped
		stopped = true
		err := writeErr
		mu.Unlock()
		if !wasStopped {
			unsubscribe()
		}
		return err
	}
}

func printableEvent(event agent.Event) agent.Event {
	if event.Block != nil {
		block := printableBlock(*event.Block)
		event.Block = &block
	}
	if event.Message != nil {
		message := *event.Message
		message.Content = slices.Clone(message.Content)
		for i, block := range message.Content {
			message.Content[i] = printableBlock(block)
		}
		event.Message = &message
	}
	return event
}

func printableBlock(block agent.Block) agent.Block {
	for _, value := range []*json.RawMessage{&block.Arguments, &block.ToolState, &block.ToolPreview} {
		if len(*value) > 0 && !json.Valid(*value) {
			encoded, _ := json.Marshal(string(*value))
			*value = encoded
		}
	}
	return block
}

func writeRecord(w io.Writer, value any) error {
	line, err := json.Marshal(value)
	if err == nil {
		line = append(line, '\n')
		var n int
		n, err = w.Write(line)
		if err == nil && n != len(line) {
			err = io.ErrShortWrite
		}
	}
	if err != nil {
		return fmt.Errorf("write JSON event: %w", err)
	}
	return nil
}
