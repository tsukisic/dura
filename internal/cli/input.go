package cli

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/tsukisic/gopi/agent"
)

// readPrompts attaches stdin and @files to the first prompt. Additional
// positional prompts run as separate exchanges, in the order supplied.
func readPrompts(stdin string, args []string) ([]agent.Message, error) {
	var first []agent.Block
	if stdin != "" {
		first = append(first, agent.Block{Type: "text", Text: stdin})
	}
	var prompts []string
	for _, arg := range args {
		if !strings.HasPrefix(arg, "@") || len(arg) == 1 {
			prompts = append(prompts, arg)
			continue
		}
		block, err := loadAttachment("", arg[1:])
		if err != nil {
			return nil, err
		}
		first = append(first, block)
	}
	if len(prompts) > 0 {
		first = append(first, agent.Block{Type: "text", Text: prompts[0]})
		prompts = prompts[1:]
	}
	if len(first) == 0 {
		return nil, errors.New("provide a prompt as an argument or on stdin")
	}
	messages := []agent.Message{{Role: "user", Content: first}}
	for _, prompt := range prompts {
		messages = append(messages, agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: prompt}}})
	}
	return messages, nil
}

func (c *commandSet) LoadAttachment(path string) (agent.Block, error) {
	return loadAttachment(c.WorkingDirectory(), path)
}

func loadAttachment(cwd, path string) (agent.Block, error) {
	resolved := path
	if strings.HasPrefix(path, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return agent.Block{}, err
		}
		resolved = filepath.Join(home, path[2:])
	} else if !filepath.IsAbs(path) && cwd != "" {
		resolved = filepath.Join(cwd, path)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return agent.Block{}, err
	}
	if !info.Mode().IsRegular() {
		return agent.Block{}, fmt.Errorf("%s: attachment must be a regular file", path)
	}
	data, err := os.ReadFile(resolved)
	if err != nil {
		return agent.Block{}, err
	}
	mime := http.DetectContentType(data)
	switch mime {
	case "image/png", "image/jpeg", "image/gif", "image/webp":
		return agent.Block{Type: "image", MIMEType: mime, Data: base64.StdEncoding.EncodeToString(data)}, nil
	default:
		if !utf8.Valid(data) {
			return agent.Block{}, fmt.Errorf("%s: unsupported binary attachment", path)
		}
		label := path
		if strings.HasPrefix(path, "~/") {
			label = resolved
		}
		return agent.Block{Type: "text", Text: fmt.Sprintf("File %s\n%s", label, data)}, nil
	}
}
