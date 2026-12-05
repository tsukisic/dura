# Dura 客户端 Hook 模板

本目录提供 Claude Code、Codex CLI 与 Antigravity（agy / T3）三份记忆 Hook 模板，以及 `PreToolUse` 防自毁命令护栏模板 `guard-destructive-bash.sh`。

三份记忆模板都指向同一个后端原语：`dura hook <host> <event>`（若客户端环境未将 `~/.local/bin` 加入 `PATH`，可改为绝对路径 `~/.local/bin/dura hook ...`）。该子命令从 stdin 读取宿主传入的 JSON，调用 `dura memory` 引擎（通过 `durad.sock` 或单写锁仲裁后的本地 `memory.db`），再按宿主协议写回 JSON。

失败一律放行（fail-open）：参数错误、后端不可达、4 秒超时或 stdin 非 JSON 时，一律输出 `{}` 并以 `exit 0` 退出，原因写到 stderr。

## 装到哪里

| 宿主 | 文件 | 说明 |
| --- | --- | --- |
| Claude Code | `~/.claude/settings.json` | 把模板里的 `hooks` 对象合并进该文件，与已有键共存；项目级用 `.claude/settings.json` |
| Codex CLI | `~/.codex/hooks.json` | 整体替换或合并；需在 `~/.codex/config.toml` 开启 `[features] codex_hooks = true` |
| Antigravity (agy / T3 Gemini) | `~/.gemini/config/hooks.json` | 模板顶层键 `dura-memory` 与其它插件并存；T3 中对应 `~/.t3/userdata/providers/antigravity/*/config/hooks.json` |

## 事件与输出

| 宿主 | 事件 | 切面 | 输出 |
| --- | --- | --- | --- |
| Claude Code | `SessionStart` | A | `{"hookSpecificOutput":{"hookEventName":"SessionStart","additionalContext":"…"}}` |
| Claude Code | `UserPromptSubmit` | A+ | 首轮按提问用 Jev 扫全部主题卡补注相关卡，会话内冻结 |
| Claude Code | `PostToolUse` | B | `{"hookSpecificOutput":{"hookEventName":"PostToolUse","additionalContext":"…"}}` |
| Claude Code | `PostToolUseFailure` | B | `{"hookSpecificOutput":{"hookEventName":"PostToolUseFailure","additionalContext":"…"}}` |
| Codex | `SessionStart` | A | `{"hookSpecificOutput":{"hookEventName":"SessionStart","additionalContext":"…"}}` |
| Codex | `UserPromptSubmit` | A+ | 首轮路由主题卡并冻结 |
| Codex | `PostToolUse` | B | `{"hookSpecificOutput":{"hookEventName":"PostToolUse","additionalContext":"…"}}` |
| Antigravity | `SessionStart` | A | `{"injectSteps":[{"systemMessage":{"systemMessage":"…"}}]}` |
| Antigravity | `PreInvocation` | A+ / B | 首轮凭 `lastUserInput` 路由主题卡，后续轮次走切面 B |
| Dura | `session-start` / `user-prompt` / `pre-tool` / `post-tool` / `post-tool-failure` | A / A+ / B | 原生 Dura Hook 协议 |

## 隔离手测

```bash
export DURA_DATA_DIR=$(mktemp -d) DURA_MEMORY_DIR=$(mktemp -d)
printf '{"session_id":"s-1","cwd":"/tmp/demo","tool_name":"Bash","tool_input":{"command":"go build ./..."}}' \
  | dura hook claude post-tool --window 50
# 未满滑窗：{}
```
