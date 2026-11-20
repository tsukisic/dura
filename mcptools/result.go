package mcptools

import (
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"os"
	"path"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/gopi/agent"
)

const maxResultTextBytes = 20 * 1024

func resultText(blocks []agent.Block) string {
	var texts []string
	for _, block := range blocks {
		if block.Type == "text" {
			texts = append(texts, block.Text)
		}
	}
	return strings.Join(texts, "\n")
}

func limitResultText(blocks []agent.Block) []agent.Block {
	combined := resultText(blocks)
	if len(combined) <= maxResultTextBytes {
		return blocks
	}
	headEnd := maxResultTextBytes / 2
	for !utf8.RuneStart(combined[headEnd]) {
		headEnd--
	}
	tailStart := len(combined) - maxResultTextBytes/2
	for !utf8.RuneStart(combined[tailStart]) {
		tailStart++
	}
	lines := strings.Count(combined, "\n")
	if !strings.HasSuffix(combined, "\n") {
		lines++
	}
	text := fmt.Sprintf("Warning: truncated output (original token count: %d)\nTotal output lines: %d\n\n%s…%d chars truncated…%s",
		(len(combined)+3)/4, lines, combined[:headEnd], utf8.RuneCountInString(combined[headEnd:tailStart]), combined[tailStart:])
	if file, err := saveResultFile(".txt", []byte(combined)); err != nil {
		text += fmt.Sprintf("\n\n[Could not save the full output: %v]", err)
	} else {
		text += fmt.Sprintf("\n\n[Full output: %s (read it with offset/limit)]", file)
	}
	preview := []agent.Block{{Type: "text", Text: text}}
	for _, block := range blocks {
		if block.Type == "image" {
			preview = append(preview, block)
		}
	}
	return preview
}

func saveResultFile(ext string, data []byte) (string, error) {
	file, err := os.CreateTemp("", "gopi-mcp-*"+ext)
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

func contentBlocks(result *mcp.CallToolResult, server string, readable bool) ([]agent.Block, error) {
	if result == nil {
		return nil, errors.New("MCP returned an empty tool result")
	}
	if len(result.Content) == 0 && result.StructuredContent != nil {
		data, err := json.MarshalIndent(result.StructuredContent, "", "  ")
		return []agent.Block{{Type: "text", Text: string(data)}}, err
	}
	blocks := make([]agent.Block, 0, len(result.Content))
	for _, content := range result.Content {
		block := agent.Block{Type: "text"}
		switch content := content.(type) {
		case *mcp.TextContent:
			block.Text = content.Text
		case *mcp.ImageContent:
			block = imageBlock(content.MIMEType, content.Data)
		case *mcp.EmbeddedResource:
			var err error
			block, err = embeddedResultBlock(content.Resource)
			if err != nil {
				return nil, err
			}
		case *mcp.AudioContent:
			block.Text = fmt.Sprintf("[audio %s omitted]", content.MIMEType)
		case *mcp.ResourceLink:
			name := content.Title
			if name == "" {
				name = content.Name
			}
			details := content.MIMEType
			if content.Size != nil {
				if details != "" {
					details += ", "
				}
				details += fmt.Sprintf("%d bytes", *content.Size)
			}
			block.Text = fmt.Sprintf("[Resource %s %q", content.URI, name)
			if details != "" {
				block.Text += " (" + details + ")"
			}
			if content.Description != "" {
				block.Text += ": " + content.Description
			}
			if readable {
				block.Text += fmt.Sprintf(". Read it with read_mcp_resource (server %q)", server)
			}
			block.Text += "]"
		default:
			var err error
			block, err = jsonBlock(content)
			if err != nil {
				return nil, err
			}
		}
		blocks = append(blocks, block)
	}
	return blocks, nil
}

var resultFileExt = regexp.MustCompile(`^\.[A-Za-z0-9]{1,8}$`)

func embeddedResultBlock(resource *mcp.ResourceContents) (agent.Block, error) {
	if resource == nil || resource.Blob == nil || strings.HasPrefix(resource.MIMEType, "image/") {
		return resourceBlock(resource)
	}
	mediaType, _, _ := mime.ParseMediaType(resource.MIMEType)
	if strings.HasPrefix(mediaType, "text/") || mediaType == "application/json" ||
		strings.HasSuffix(mediaType, "+json") || strings.HasSuffix(mediaType, "+xml") {
		return agent.Block{Type: "text", Text: strings.ToValidUTF8(string(resource.Blob), "�")}, nil
	}
	uriPath, _, _ := strings.Cut(resource.URI, "?")
	uriPath, _, _ = strings.Cut(uriPath, "#")
	ext := path.Ext(uriPath)
	if !resultFileExt.MatchString(ext) {
		ext = ".bin"
	}
	file, err := saveResultFile(ext, resource.Blob)
	description := fmt.Sprintf("Binary resource %s (%s, %d bytes)", resource.URI, resource.MIMEType, len(resource.Blob))
	if err != nil {
		return agent.Block{Type: "text", Text: fmt.Sprintf("[%s could not be saved: %v]", description, err)}, nil
	}
	return agent.Block{Type: "text", Text: fmt.Sprintf("[%s saved to %s]", description, file)}, nil
}
