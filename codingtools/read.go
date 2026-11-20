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

	"github.com/tsukisic/gopi/agent"
	"golang.org/x/text/unicode/norm"
)

var screenshotTime = regexp.MustCompile(`(?i) (AM|PM)\.`)

func readTool(ctx context.Context, cwd string, raw json.RawMessage, _ func(string)) ([]agent.Block, error) {
	var args struct {
		Path   *string
		Offset *float64
		Limit  *float64
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	path, err := requireString(args.Path, "path")
	if err != nil {
		return nil, err
	}
	target := resolvePath(cwd, path)
	file, err := os.Open(target)
	if errors.Is(err, os.ErrNotExist) {
		nfd := norm.NFD.String(target)
		variants := []string{
			screenshotTime.ReplaceAllString(target, "\u202f${1}."), nfd,
			strings.ReplaceAll(target, "'", "’"), strings.ReplaceAll(nfd, "'", "’"),
		}
		for _, candidate := range variants {
			if candidate != target {
				if alternative, openErr := os.Open(candidate); openErr == nil {
					file, err = alternative, nil
					break
				}
			}
		}
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		return nil, fmt.Errorf("cannot read directory: %s", path)
	}
	var source io.Reader = file
	if info.Mode().IsRegular() && info.Size() > 0 {
		// Keep a regular-file read bounded to the size at open time.
		source = io.NewSectionReader(file, 0, info.Size())
	}
	reader := bufio.NewReaderSize(source, 32*1024)
	header, err := reader.Peek(4100)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if mimeType := imageType(header); mimeType != "" {
		return readImage(ctx, reader, mimeType)
	}

	start := 0
	if args.Offset != nil {
		start = max(0, boundedCount(*args.Offset-1))
	}
	end := int(^uint(0) >> 1)
	if args.Limit != nil {
		end = max(start, start+boundedCount(*args.Limit))
		if *args.Limit < 0 && info.Mode().IsRegular() && info.Size() > 0 {
			// Pi's negative slice endpoint is relative to EOF.
			total, _, _, countErr := readText(ctx, reader, 0, 0)
			if countErr != nil {
				return nil, countErr
			}
			end = max(start, total+start+boundedCount(*args.Limit))
			reader.Reset(io.NewSectionReader(file, 0, info.Size()))
		}
	}

	total, output, firstLineBytes, err := readText(ctx, reader, start, end)
	if err != nil {
		return nil, err
	}
	if start >= total {
		return nil, fmt.Errorf("Offset %d is beyond end of file (%d lines total)", start+1, total)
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
			case err == io.EOF && lineBytes == 0, r == '\n' && index+1 == end && lineBytes == 0:
				output.trailingNewline()
			case err == io.EOF || r == '\n':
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
		if err == io.EOF {
			return index + 1, output, firstLineBytes, ctx.Err()
		}
		if r == '\n' {
			index++
		}
	}
}
