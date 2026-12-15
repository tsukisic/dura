package codingtools

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
	"golang.org/x/text/unicode/norm"
)

var screenshotTime = regexp.MustCompile(`(?i) (AM|PM)\.`)

func readTool(ctx context.Context, cwd string, raw json.RawMessage, _ func(string)) ([]agent.Block, error) {
	return readFrom(ctx, raw, func(ctx context.Context, path string) (*os.File, string, error) {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		target := resolveHostPath(cwd, strings.TrimPrefix(path, "@"))
		file, err := os.Open(target)
		return file, target, err
	})
}

func readFrom(ctx context.Context, raw json.RawMessage, open func(context.Context, string) (*os.File, string, error)) (_ []agent.Block, retErr error) {
	path, offset, limit, err := decodeReadArgs(raw)
	if err != nil {
		return nil, err
	}
	file, target, err := open(ctx, path)
	if errors.Is(err, os.ErrNotExist) && !errors.Is(err, ErrSandboxPolicyDenied) {
		// Try common macOS screenshot spellings, including combined variants.
		// Each candidate goes through the same authorization and open boundary.
		nfd := norm.NFD.String(path)
		for _, spelling := range []string{path, nfd, strings.ReplaceAll(path, "'", "’"), strings.ReplaceAll(nfd, "'", "’")} {
			for _, candidate := range []string{spelling, screenshotTime.ReplaceAllString(spelling, "\u202f${1}.")} {
				if candidate == path {
					continue
				}
				alt, resolved, openErr := open(ctx, candidate)
				if openErr == nil {
					file, target, err = alt, resolved, nil
					break
				}
				if !errors.Is(openErr, os.ErrNotExist) || errors.Is(openErr, ErrSandboxPolicyDenied) {
					return nil, openErr
				}
			}
			if err == nil {
				break
			}
		}
	}
	if err != nil {
		return nil, err
	}
	defer func() { retErr = errors.Join(retErr, file.Close()) }()

	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		return nil, fmt.Errorf("cannot read directory: %s", path)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("cannot read %s: expected a regular file", path)
	}
	// Keep the read bounded to the file size at open time.
	source := io.NewSectionReader(file, 0, info.Size())
	reader := bufio.NewReaderSize(source, 32*1024)
	header, err := reader.Peek(4100)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if mimeType := imageType(header); mimeType != "" {
		return readImage(ctx, reader, mimeType)
	}

	start := 0
	if offset != nil {
		start = max(0, boundedCount(*offset-1))
	}
	end := int(^uint(0) >> 1)
	if limit != nil {
		end = max(start, start+boundedCount(*limit))
		if *limit < 0 {
			// Pi's negative slice endpoint is relative to EOF.
			total, _, _, countErr := readText(ctx, reader, 0, 0)
			if countErr != nil {
				return nil, countErr
			}
			end = max(start, total+start+boundedCount(*limit))
			reader.Reset(io.NewSectionReader(file, 0, info.Size()))
		}
	}

	total, output, firstLineBytes, err := readText(ctx, reader, start, end)
	if err != nil {
		return nil, err
	}
	if start >= total {
		return nil, fmt.Errorf("offset %d is beyond end of file (%d lines total)", start+1, total)
	}
	if firstLineBytes > maxBytes {
		quotedPath := "'" + strings.ReplaceAll(target, "'", "'\"'\"'") + "'"
		notice := fmt.Sprintf("[Line %d is %s, exceeds %s limit. Use bash: sed -n '%dp' %s | head -c %d]",
			start+1, formatSize(firstLineBytes), formatSize(maxBytes), start+1, quotedPath, maxBytes)
		return textResult(notice), nil
	}
	content := output.text.String()
	var notice string
	if output.limitedBy != "" {
		shownThrough := start + output.lineCount
		capNote := ""
		if output.limitedBy == byteLimit {
			capNote = " (" + formatSize(maxBytes) + " limit)"
		}
		notice = fmt.Sprintf("\n\n[Showing lines %d-%d of %d%s. Use offset=%d to continue.]",
			start+1, shownThrough, total, capNote, shownThrough+1)
	} else if end < total {
		notice = fmt.Sprintf("\n\n[%d more lines in file. Use offset=%d to continue.]", total-end, end+1)
	}
	return previewResult(content+notice, ToolPreview{Name: "read", Path: path, StartLine: start + 1, Notice: notice}), nil
}

// readText counts every line while holding only the selected prefix that can
// fit in the result. It also counts the final empty logical line after an LF.
func readText(ctx context.Context, reader *bufio.Reader, start, end int) (int, *headOutput, int, error) {
	output := &headOutput{maxLines: maxLines}
	var line strings.Builder
	index, lineBytes, firstLineBytes := 0, 0, 0
	for scanned := 0; ; scanned++ {
		if scanned%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return 0, nil, 0, err
			}
		}
		r, _, err := reader.ReadRune()
		if err != nil && !errors.Is(err, io.EOF) {
			return 0, nil, 0, err
		}
		if index >= start && index < end && output.limitedBy == "" {
			switch {
			case errors.Is(err, io.EOF) && lineBytes == 0, r == '\n' && index+1 == end && lineBytes == 0:
				output.trailingNewline()
			case errors.Is(err, io.EOF) || r == '\n':
				output.add(line.String(), lineBytes)
				if index == start {
					firstLineBytes = lineBytes
				}
				line.Reset()
				lineBytes = 0
			default:
				lineBytes += utf8.RuneLen(r)
				if lineBytes <= maxBytes {
					line.WriteRune(r)
				}
			}
		}
		if errors.Is(err, io.EOF) {
			return index + 1, output, firstLineBytes, ctx.Err()
		}
		if r == '\n' {
			index++
		}
	}
}
