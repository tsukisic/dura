package codemode

import (
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tsukisic/gopi/agent"
)

const (
	defaultOutputTokens = 10_000
	charsPerToken       = 4
	maxOutputChars      = 16 * 1024 * 1024
	maxOutputBytes      = maxOutputChars * 3 // UTF-8 bytes per UTF-16 code unit.
	maxOutputItems      = 100_000
)

type scriptOutput struct {
	items   []agent.Block
	console []string
	bytes   int
	err     error
}

func (out *scriptOutput) add(kind, value, mimeType string) {
	out.bytes += len(value)
	if len(out.items)+len(out.console) >= maxOutputItems || out.bytes > maxOutputBytes {
		out.err = errors.New("script output limit exceeded")
		return
	}
	switch kind {
	case "text":
		out.items = append(out.items, agent.Block{Type: "text", Text: value})
	case "image":
		out.items = append(out.items, agent.Block{Type: "image", Data: value, MIMEType: mimeType})
	case "console":
		out.console = append(out.console, value)
	}
}

func (out *scriptOutput) result(elapsed time.Duration, maxTokens int, runErr error, unsafeCalls int) ([]agent.Block, error) {
	status := "Script completed"
	items := out.formatItems()
	if runErr != nil {
		status = "Script failed"
		message := "Script error:\n" + runErr.Error()
		if unsafeCalls > 0 {
			message += "\n\nEffectful tools were invoked. Verify their outcomes before repeating the script."
		}
		items = append(items, agent.Block{Type: "text", Text: message})
	}
	header := fmt.Sprintf("%s\nWall time %.1f seconds\nOutput:", status, elapsed.Seconds())
	items = labelImages(truncateOutput(joinText(items), maxTokens))
	blocks := joinText(append([]agent.Block{{Type: "text", Text: header}}, items...))
	if runErr == nil {
		return blocks, nil
	}
	// The existing agent and durable error paths render the error string.
	// Retain image labels in that string and return the blocks to direct callers.
	var lines []string
	for _, block := range blocks {
		if block.Type == "text" {
			lines = append(lines, block.Text)
		}
	}
	return blocks, scriptError{message: strings.Join(lines, "\n"), cause: runErr}
}

type scriptError struct {
	message string
	cause   error
}

func (e scriptError) Error() string { return e.message }
func (e scriptError) Unwrap() error { return e.cause }

func (out *scriptOutput) formatItems() []agent.Block {
	total := 0
	for _, item := range out.items {
		if item.Type == "text" {
			total++
		}
	}
	next := 0
	items := make([]agent.Block, 0, len(out.items)+1)
	for _, item := range out.items {
		if item.Type == "text" && total > 1 {
			next++
			item.Text = fmt.Sprintf("==> text %d/%d <==\n%s", next, total, item.Text)
		}
		items = append(items, item)
	}
	if len(out.console) > 0 {
		items = append(items, agent.Block{Type: "text", Text: "<console_output>\n" + strings.Join(out.console, "\n") + "\n</console_output>"})
	}
	return joinText(items)
}

func joinText(items []agent.Block) []agent.Block {
	var joined []agent.Block
	var text strings.Builder
	flush := func() {
		if text.Len() > 0 {
			joined = append(joined, agent.Block{Type: "text", Text: text.String()})
			text.Reset()
		}
	}
	hasNewline := true
	for _, item := range items {
		if item.Type != "text" {
			flush()
			hasNewline = true
			joined = append(joined, item)
			continue
		}
		if item.Text == "" {
			continue
		}
		if !hasNewline {
			text.WriteByte('\n')
		}
		text.WriteString(item.Text)
		hasNewline = strings.HasSuffix(item.Text, "\n")
	}
	flush()
	return joined
}

func truncateOutput(items []agent.Block, maxTokens int) []agent.Block {
	var texts []string
	var images []agent.Block
	for _, block := range items {
		switch block.Type {
		case "text":
			texts = append(texts, block.Text)
		case "image":
			images = append(images, block)
		}
	}
	combined := strings.Join(texts, "\n")
	chars := 0
	for _, r := range combined {
		chars += utf16Chars(r)
	}
	tokens := (chars + charsPerToken - 1) / charsPerToken
	if tokens <= maxTokens {
		return items
	}
	budget := maxTokens * charsPerToken
	headEnd, tailStart := 0, len(combined)
	for left := budget / 2; left > 0; {
		r, size := utf8.DecodeRuneInString(combined[headEnd:])
		left -= utf16Chars(r)
		if left < 0 {
			break
		}
		headEnd += size
	}
	for left := budget - budget/2; left > 0; {
		r, size := utf8.DecodeLastRuneInString(combined[:tailStart])
		left -= utf16Chars(r)
		if left < 0 {
			break
		}
		tailStart -= size
	}
	text := fmt.Sprintf("Warning: truncated output (original token count: %d)\nTotal output lines: %d\n\n%s…%d tokens truncated…%s",
		tokens, strings.Count(combined, "\n")+1, combined[:headEnd],
		(chars-budget+charsPerToken-1)/charsPerToken, combined[tailStart:])
	if path, err := writeOutputFile(".txt", []byte(combined)); err != nil {
		text += fmt.Sprintf("\n\n[Could not save the full output: %v]", err)
	} else {
		text += fmt.Sprintf("\n\n[Full output: %s (read with offset/limit)]", path)
	}
	return append([]agent.Block{{Type: "text", Text: text}}, images...)
}

func utf16Chars(r rune) int {
	if r > 0xffff {
		return 2
	}
	return 1
}

func labelImages(items []agent.Block) []agent.Block {
	labels := make(map[string]string)
	output := make([]agent.Block, 0, len(items))
	for _, item := range items {
		if item.Type == "image" {
			label, saved := labels[item.Data]
			if !saved {
				label = saveImage(item)
				labels[item.Data] = label
			}
			output = append(output, agent.Block{Type: "text", Text: label})
		}
		output = append(output, item)
	}
	return output
}

func saveImage(block agent.Block) string {
	ext := map[string]string{"image/png": ".png", "image/jpeg": ".jpg", "image/gif": ".gif", "image/webp": ".webp"}
	data, err := base64.StdEncoding.DecodeString(block.Data)
	if err == nil {
		var path string
		path, err = writeOutputFile(ext[block.MIMEType], data)
		if err == nil {
			return fmt.Sprintf("[Image saved to %s (%s, %d bytes)]", path, block.MIMEType, len(data))
		}
	}
	return fmt.Sprintf("[Image (%s) could not be saved: %v]", block.MIMEType, err)
}

func writeOutputFile(ext string, data []byte) (string, error) {
	file, err := os.CreateTemp("", "gopi-codemode-*"+ext)
	if err != nil {
		return "", err
	}
	_, writeErr := file.Write(data)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		_ = os.Remove(file.Name())
		return "", err
	}
	return file.Name(), nil
}
