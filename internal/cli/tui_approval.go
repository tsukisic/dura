package cli

import (
	"context"
	"strings"

	"github.com/tsukisic/dura/internal/toolruntime"
	"github.com/tsukisic/dura/tui"
)

type tuiApprovalPrompter struct {
	ui *tui.UI
}

// newTUIApprovalPrompter adapts a live tui.UI select dialog into an
// ApprovalPrompter.
func newTUIApprovalPrompter(ui *tui.UI) toolruntime.ApprovalPrompter {
	if ui == nil {
		return nil
	}
	return &tuiApprovalPrompter{ui: ui}
}

func (p *tuiApprovalPrompter) RequestApproval(ctx context.Context, req toolruntime.ApprovalRequest) (toolruntime.ApprovalDecision, error) {
	if p == nil || p.ui == nil {
		return toolruntime.ApprovalCancelled, toolruntime.ErrApprovalPrompterUnavailable
	}
	if err := ctx.Err(); err != nil {
		return toolruntime.ApprovalCancelled, err
	}
	const (
		optAllowOnce  = "Allow once"
		optRejectOnce = "Reject once"
	)
	optAllowAlways := "Always allow"
	optRejectAlways := "Always reject"
	if label := strings.TrimSpace(req.RememberLabel); label != "" {
		optAllowAlways = "Always allow (" + label + ")"
		optRejectAlways = "Always reject (" + label + ")"
	}
	var opts []string
	if req.DisallowRemember {
		opts = []string{optAllowOnce, optRejectOnce}
	} else {
		opts = []string{optAllowOnce, optAllowAlways, optRejectOnce, optRejectAlways}
	}
	title := "Approve tool: " + req.ToolName
	if s := strings.TrimSpace(req.Summary); s != "" {
		title += " — " + s
	}
	call, err := p.ui.Submit(ctx, tui.UIRequest{
		Method:  tui.UISelect,
		Title:   title,
		Options: opts,
	})
	if err != nil {
		return toolruntime.ApprovalCancelled, err
	}
	resp := call.Wait()
	if resp.Cancelled || resp.Value == nil {
		if err := ctx.Err(); err != nil {
			return toolruntime.ApprovalCancelled, err
		}
		return toolruntime.ApprovalCancelled, nil
	}
	switch *resp.Value {
	case optAllowOnce:
		return toolruntime.ApprovalAllowOnce, nil
	case optAllowAlways:
		if req.DisallowRemember {
			return toolruntime.ApprovalAllowOnce, nil
		}
		return toolruntime.ApprovalAllowAlways, nil
	case optRejectOnce:
		return toolruntime.ApprovalRejectOnce, nil
	case optRejectAlways:
		if req.DisallowRemember {
			return toolruntime.ApprovalRejectOnce, nil
		}
		return toolruntime.ApprovalRejectAlways, nil
	default:
		return toolruntime.ApprovalCancelled, nil
	}
}
