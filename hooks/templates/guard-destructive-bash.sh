#!/usr/bin/env bash
# PreToolUse anti-footgun guard template for Dura/GoPi.
# Reads PreToolUse JSON payload from stdin (tool_name, tool_input.command) and
# emits {"decision":"deny","reason":"..."} for destructive shell commands.
set -euo pipefail

payload="$(cat)"
if [ -z "$payload" ]; then
  exit 0
fi

# Extract tool_name and tool_input.command using jq or python3.
if command -v jq >/dev/null 2>&1; then
  tool_name="$(printf '%s' "$payload" | jq -r '.tool_name // ""')"
  cmd="$(printf '%s' "$payload" | jq -r 'if (.tool_input | type) == "object" then (.tool_input.command // "") else "" end')"
elif command -v python3 >/dev/null 2>&1; then
  tool_name="$(printf '%s' "$payload" | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d.get("tool_name",""))')"
  cmd="$(printf '%s' "$payload" | python3 -c 'import json,sys; d=json.load(sys.stdin); ti=d.get("tool_input"); print(ti.get("command","") if isinstance(ti,dict) else "")')"
else
  echo "guard-destructive-bash: requires jq or python3" >&2
  exit 2
fi

if [ "$tool_name" != "bash" ]; then
  exit 0
fi

deny() {
  local reason="$1"
  if command -v jq >/dev/null 2>&1; then
    jq -nc --arg reason "$reason" '{decision:"deny",reason:$reason}'
  else
    python3 -c 'import json,sys; print(json.dumps({"decision":"deny","reason":sys.argv[1]}))' "$reason"
  fi
  exit 0
}

# Normalize newlines/whitespace for pattern checks.
norm="$(printf '%s' "$cmd" | tr '\n\r\t' '   ')"

# 1. Destructive rm -rf targets: /, /*, ., ./, .., *
if printf '%s\n' "$norm" | grep -Eq '(^|[;&|[:space:]])rm[[:space:]]+(-[[:alpha:]]*[rR][[:alpha:]]*f[[:alpha:]]*|-[[:alpha:]]*f[[:alpha:]]*[rR][[:alpha:]]*|-[[:alpha:]]*[rR][[:alpha:]]*[[:space:]]+-[[:alpha:]]*f[[:alpha:]]*|-[[:alpha:]]*f[[:alpha:]]*[[:space:]]+-[[:alpha:]]*[rR][[:alpha:]]*)[[:space:]]+(--no-preserve-root[[:space:]]+)?(/\*?|/\.\.?|\.\.?/?|\*)([[:space:]]|[;&|]|$)'; then
  deny "blocked destructive rm -rf targeting root, current directory, or wildcard"
fi

# 2. git reset --hard
if printf '%s\n' "$norm" | grep -Eq '(^|[;&|[:space:]])git([[:space:]]+-[Cc][[:space:]]+[^[:space:]]+)*[[:space:]]+reset([[:space:]]+[^;&|]*)?[[:space:]]--hard([[:space:]]|[;&|]|$)'; then
  deny "blocked destructive git reset --hard"
fi

# 3. git clean -fd* / -df* / -f -d
if printf '%s\n' "$norm" | grep -Eq '(^|[;&|[:space:]])git([[:space:]]+-[Cc][[:space:]]+[^[:space:]]+)*[[:space:]]+clean[[:space:]]+([^;&|]*[[:space:]])?(-[[:alpha:]]*f[[:alpha:]]*d[[:alpha:]]*|-[[:alpha:]]*d[[:alpha:]]*f[[:alpha:]]*|-[[:alpha:]]*f[[:alpha:]]*[[:space:]]+-[[:alpha:]]*d[[:alpha:]]*|-[[:alpha:]]*d[[:alpha:]]*[[:space:]]+-[[:alpha:]]*f[[:alpha:]]*)([[:space:]]|[;&|]|$)'; then
  deny "blocked destructive git clean -fd"
fi

# 4. git push --force / -f (excluding --force-with-lease)
if printf '%s\n' "$norm" | grep -Eq '(^|[;&|[:space:]])git([[:space:]]+-[Cc][[:space:]]+[^[:space:]]+)*[[:space:]]+push([[:space:]]+[^;&|]*)?[[:space:]](--force|-f)([[:space:]]|[;&|]|$)'; then
  deny "blocked destructive git push --force/-f"
fi

exit 0
