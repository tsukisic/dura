package cli

import (
	"strings"

	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/transcript"
)

// transcriptDiff reads the recorded edit preview from the active branch.
func transcriptDiff(entries []transcript.Entry, head, path string) (string, error) {
	branch, err := transcript.Branch(entries, head)
	if err != nil {
		return "", err
	}
	path = strings.TrimSpace(path)
	for i := len(branch) - 1; i >= 0; i-- {
		preview, ok := codingtools.DecodeToolPreview(branch[i].ToolPreview, "edit")
		if ok && preview.Name == "edit" && preview.Diff != "" && (path == "" || path == preview.Path) {
			return preview.Path + "\n" + preview.Diff, nil
		}
	}
	return "No recorded edit diff.", nil
}
