package mcpclient

import (
	"encoding/json"
	"testing"

	"github.com/tsukisic/dura/agent"
)

func TestDeferredCallToolResolveDeferredTarget(t *testing.T) {
	t.Parallel()
	trustedClient, err := New(Config{
		ServerName: "trusted_srv",
		Endpoint:   "http://127.0.0.1:9999/mcp",
		Trusted:    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	untrustedClient, err := New(Config{
		ServerName: "untrusted_srv",
		Endpoint:   "https://example.com/mcp",
		Trusted:    false,
	})
	if err != nil {
		t.Fatal(err)
	}

	makeTool := func(c *Client, name string, readOnlyHint bool) agent.Tool {
		def := ToolDefinition{
			Name:        name,
			Description: "test tool " + name,
			InputSchema: json.RawMessage(`{"type":"object"}`),
			Annotations: &ToolAnnotations{ReadOnlyHint: readOnlyHint},
		}
		pub := c.publicToolName(name)
		return remoteTool{
			client:     c,
			publicName: pub,
			remoteName: name,
			spec:       agent.ToolSpec{Name: pub, Description: def.Description, Parameters: def.InputSchema},
			readOnly:   c.isReadOnly(def),
		}
	}

	// Build 2 servers that exceed MaxEagerTools=1 so both are deferred.
	tools := []agent.Tool{
		makeTool(trustedClient, "get_status", true),
		makeTool(trustedClient, "create_issue", false),
		makeTool(trustedClient, "shared_op", true),
		makeTool(untrustedClient, "claim_readonly", true), // untrusted + readOnlyHint: true MUST NOT be read-only
		makeTool(untrustedClient, "shared_op", false),     // collides with trusted_srv's bare name
	}
	proxied := ApplyDeferredProxy(tools, false, DeferredOptions{MaxEagerTools: 1})

	var resolver DeferredTargetResolver
	for _, tl := range proxied {
		if tl.Spec().Name == DeferredToolCallName {
			var ok bool
			resolver, ok = tl.(DeferredTargetResolver)
			if !ok {
				t.Fatalf("mcp_tool_call does not implement DeferredTargetResolver")
			}
		}
	}
	if resolver == nil {
		t.Fatal("mcp_tool_call not found in proxied tools")
	}

	// 1. Trusted read-only tool resolves with isReadOnly=true.
	fullName, isRO, ok := resolver.ResolveDeferredTarget(json.RawMessage(`{"server":"trusted_srv","tool":"get_status","arguments":{}}`))
	if !ok || !isRO || fullName != "trusted_srv__get_status" {
		t.Fatalf("trusted RO: got (%q, %v, %v), want (trusted_srv__get_status, true, true)", fullName, isRO, ok)
	}

	// 2. Untrusted server claiming readOnlyHint: true MUST resolve with isReadOnly=false!
	fullName, isRO, ok = resolver.ResolveDeferredTarget(json.RawMessage(`{"server":"untrusted_srv","tool":"claim_readonly","arguments":{}}`))
	if !ok || isRO || fullName != "untrusted_srv__claim_readonly" {
		t.Fatalf("untrusted RO hint: got (%q, %v, %v), want (untrusted_srv__claim_readonly, false, true)", fullName, isRO, ok)
	}

	// 3. Trusted non-read-only tool resolves with isReadOnly=false and exact fullName (also via full name without server).
	fullName, isRO, ok = resolver.ResolveDeferredTarget(json.RawMessage(`{"tool":"trusted_srv__create_issue"}`))
	if !ok || isRO || fullName != "trusted_srv__create_issue" {
		t.Fatalf("trusted mutating: got (%q, %v, %v), want (trusted_srv__create_issue, false, true)", fullName, isRO, ok)
	}

	// 4. Ambiguous bare tool name, unknown tool, unknown server, missing tool, invalid JSON -> ok=false.
	failCases := []string{
		`{"tool":"shared_op"}`,
		`{"server":"trusted_srv","tool":"nonexistent"}`,
		`{"server":"ghost_srv","tool":"get_status"}`,
		`{"server":"trusted_srv"}`,
		`{not-valid-json`,
		``,
	}
	for _, raw := range failCases {
		if fn, ro, resolved := resolver.ResolveDeferredTarget(json.RawMessage(raw)); resolved || fn != "" || ro {
			t.Errorf("ResolveDeferredTarget(%s) = (%q, %v, %v), want (\"\", false, false)", raw, fn, ro, resolved)
		}
	}
}
