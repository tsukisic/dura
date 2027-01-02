package memory

import (
	"strings"
	"testing"
)

func TestStripHostEnvelopesStripsAllKnownTagsLinearly(t *testing.T) {
	t.Parallel()
	raw := strings.Join([]string{
		`<t3_code_instructions mode="strict">noise-t3</t3_code_instructions>`,
		`<DURA-MEMORY>noise-memory</DURA-MEMORY>`,
		`<dura-memory-routed>noise-routed</dura-memory-routed>`,
		`<runtime_info foo="1">noise-runtime</runtime_info>`,
		`<ADDITIONAL_METADATA>noise-metadata</ADDITIONAL_METADATA>`,
		`<voice_instructions>noise-voice</voice_instructions>`,
		`<environment_context>noise-env</environment_context>`,
		`<user_instructions>noise-user</user_instructions>`,
		`<codex_internal_context>noise-codex</codex_internal_context>`,
		`<system-reminder>noise-reminder</system-reminder>`,
		`<private note="a>b">noise-private</private>`,
		`<subagent_notification>noise-subagent</subagent_notification>`,
		`保留 <b>普通标签</b> 与 < 比较符号`,
		`真实问题：请检查路由阈值`,
	}, "\n")
	got := stripHostEnvelopes(raw)
	if strings.Contains(got, "noise-") {
		t.Fatalf("envelope noise survived: %q", got)
	}
	for _, want := range []string{"保留 <b>普通标签</b> 与 < 比较符号", "真实问题：请检查路由阈值"} {
		if !strings.Contains(got, want) {
			t.Fatalf("lost real text %q in %q", want, got)
		}
	}
}

func TestHarnessSpecSenderPrefixesAndCodexPreamble(t *testing.T) {
	t.Parallel()
	raw := `<sender kind="person" name="Akane"/>` + "\n" + `<sender channel="cli"/>` + "\n" + `修复限流器竞态`
	if got := stripHostEnvelopes(raw); got != "修复限流器竞态" {
		t.Fatalf("sender prefixes not stripped: %q", got)
	}
	// Pi Roam puts the sender tag inline before the first text token.
	if got := normalizeHostPrompt("pi-roam", `<sender kind="person" name="Akane"/>修复网关限流`); got != "修复网关限流" {
		t.Fatalf("inline sender prefix not stripped: %q", got)
	}
	prefixed := "# AGENTS.md instructions for /repo\n\n<INSTRUCTIONS>\ninternal rules\n</INSTRUCTIONS>\n真正的提问"
	if got := normalizeHostPrompt("codex", prefixed); got != "真正的提问" {
		t.Fatalf("codex preamble tail = %q", got)
	}
	if got := normalizeHostPrompt("codex", "# AGENTS.md instructions for /repo\n\nhuge system text"); got != "" {
		t.Fatalf("unterminated codex preamble should vanish, got %q", got)
	}
	if got := normalizeHostPrompt("codex", "# My request for Codex:\n把缓存改成在构造函数里初始化"); got != "把缓存改成在构造函数里初始化" {
		t.Fatalf("codex marker extraction = %q", got)
	}
	if got := normalizeHostPrompt("codex", "<INSTRUCTIONS>rules</INSTRUCTIONS>\n真正的请求"); got != "真正的请求" {
		t.Fatalf("orphan codex INSTRUCTIONS block = %q", got)
	}
}

func TestNormalizeHostPromptExtractsUserRequestBodiesRecursively(t *testing.T) {
	t.Parallel()
	raw := "<USER_REQUEST>\n" +
		"<t3_code_instructions>noise</t3_code_instructions>\n" +
		"<workspace_folders>\n- Your working directory: /repo\n</workspace_folders>\n" +
		"<user_request>第一件事：检查记忆路由</user_request>\n" +
		"</USER_REQUEST>\n" +
		"<ADDITIONAL_METADATA>current time</ADDITIONAL_METADATA>"
	if got := cleanAntigravityUserText(raw); got != "第一件事：检查记忆路由" {
		t.Fatalf("antigravity user request = %q", got)
	}

	multiple := "前言 <dura-memory>ignored</dura-memory>\n" +
		"<user_request>第一段<private>secret</private></user_request>\n" +
		"<user_request>第二段<runtime_info>x</runtime_info></user_request>"
	if got := stripHostEnvelopes(multiple); got != "第一段\n\n第二段" {
		t.Fatalf("multiple user_request join = %q", got)
	}

	// A <user_request> inside a stripped <private> or host-instruction block must
	// never be recovered and leaked.
	nested := "<private><user_request>藏在私有块里的请求</user_request></private>"
	if got := stripHostEnvelopes(nested); got != "" {
		t.Fatalf("private block leaked user_request = %q", got)
	}
	// Non-<sender> tags sharing a prefix must stay untouched.
	if got := stripHostEnvelopes("<senderFoo/>保留文本"); got != "<senderFoo/>保留文本" {
		t.Fatalf("non-sender tag altered = %q", got)
	}
	// Multi-byte Unicode characters whose lowercase byte length differs (U+0130)
	// before ASCII markers must not shift slice offsets or panic.
	unicodeCodex := "İİİ prefix # My request for Codex:\n修复编码偏移"
	if got := normalizeHostPrompt("codex", unicodeCodex); got != "修复编码偏移" {
		t.Fatalf("unicode codex marker = %q", got)
	}
	// Unwrap <user_input> cleanly even with trailing unclosed closing tag.
	if got := normalizeHostPrompt("agy", "<user_input>真实请求</user_input></user_input"); got != "真实请求</user_input" {
		t.Fatalf("agy unwrap edge = %q", got)
	}
}

func TestNormalizeHostPromptLinearOnMalformedInput(t *testing.T) {
	t.Parallel()
	raw := strings.Repeat("<", 50000) + `<private>` + strings.Repeat("x", 50000)
	got := stripHostEnvelopes(raw)
	if !strings.HasPrefix(got, "<") || strings.Contains(got, "xxxx") {
		t.Fatalf("malformed envelope handling unexpected: len=%d prefix=%q", len(got), got[:min(len(got), 4)])
	}
	unclosedQuotes := strings.Repeat(`<a "`, 20000) + "尾声"
	if gotQuotes := stripHostEnvelopes(unclosedQuotes); !strings.HasSuffix(gotQuotes, "尾声") {
		t.Fatalf("unclosed quote scan lost tail: len=%d", len(gotQuotes))
	}
}
