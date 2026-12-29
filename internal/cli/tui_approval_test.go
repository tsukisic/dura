package cli

import (
	"context"
	"slices"
	"testing"

	"github.com/tsukisic/dura/internal/toolruntime"
	"github.com/tsukisic/dura/tui"
)

func TestTUIApprovalPrompterOptionsAndCancel(t *testing.T) {
	ui := tui.NewUI()
	defer ui.Close()
	reqs := ui.Requests()
	prompter := newTUIApprovalPrompter(ui)

	// 1. DisallowRemember == true renders exactly 2 options.
	var gotOpts []string
	go func() {
		call := <-reqs
		gotOpts = slices.Clone(call.Request.Options)
		ans := "Allow once"
		call.Respond(tui.UIResponse{Value: &ans})
	}()
	dec, err := prompter.RequestApproval(t.Context(), toolruntime.ApprovalRequest{
		ToolName:         "bash",
		Summary:          "rm -rf /tmp/foo",
		DisallowRemember: true,
	})
	if err != nil || dec != toolruntime.ApprovalAllowOnce {
		t.Fatalf("2-button allow: dec=%q err=%v", dec, err)
	}
	if !slices.Equal(gotOpts, []string{"Allow once", "Reject once"}) {
		t.Fatalf("2-button options = %v, want [Allow once Reject once]", gotOpts)
	}

	// 2. DisallowRemember == false renders 4 options with remember label.
	go func() {
		call := <-reqs
		gotOpts = slices.Clone(call.Request.Options)
		ans := call.Request.Options[1]
		call.Respond(tui.UIResponse{Value: &ans})
	}()
	dec, err = prompter.RequestApproval(t.Context(), toolruntime.ApprovalRequest{
		ToolName:         "github__create_issue",
		DisallowRemember: false,
		RememberLabel:    "mcp:github__create_issue",
	})
	if err != nil || dec != toolruntime.ApprovalAllowAlways {
		t.Fatalf("4-button allow_always: dec=%q err=%v", dec, err)
	}
	want4 := []string{
		"Allow once",
		"Always allow (mcp:github__create_issue)",
		"Reject once",
		"Always reject (mcp:github__create_issue)",
	}
	if !slices.Equal(gotOpts, want4) {
		t.Fatalf("4-button options = %v, want %v", gotOpts, want4)
	}

	// 3. Esc / cancel returns ApprovalCancelled (fail-closed).
	go func() {
		call := <-reqs
		call.Respond(tui.UIResponse{Cancelled: true})
	}()
	dec, err = prompter.RequestApproval(t.Context(), toolruntime.ApprovalRequest{ToolName: "bash", DisallowRemember: true})
	if err != nil || dec != toolruntime.ApprovalCancelled {
		t.Fatalf("cancelled dialog: dec=%q err=%v, want cancelled/nil", dec, err)
	}

	// 4. Canceled context fails closed immediately.
	cCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if dec, err := prompter.RequestApproval(cCtx, toolruntime.ApprovalRequest{ToolName: "bash", DisallowRemember: true}); err == nil || dec != toolruntime.ApprovalCancelled {
		t.Fatalf("canceled ctx: dec=%q err=%v, want cancelled/err", dec, err)
	}
}
