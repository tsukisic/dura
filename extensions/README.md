# GoPi extension processes

The Go host starts one generation from trusted paths using `extensions.Open(ctx, cwd, paths)`. Use `host.Tools()` in the session tool catalog, `host.Names()` and `host.Run(ctx, name, args)` for slash commands, and `session.Subscribe(host.OnEvent)` for lifecycle events.

Each path is an executable, a JavaScript or TypeScript entry point launched with Node, or a JSON launch manifest. For example, a project can place this manifest at `.gopi/extensions/review.json`:

```json
{"command":"python3","args":["/path/to/review.py"]}
```

An executable command containing a relative path resolves from the manifest directory. An optional manifest `dir` also resolves from that directory. Without `dir`, the process starts in the session working directory.

## Standard input and output

Use one JSON-RPC 2.0 object per line. Reserve standard output for protocol messages and write logs to standard error. Reply to requests with their numeric `id` and either `result` or `error`.

| Request | Parameters | Result |
| --- | --- | --- |
| `initialize` | `{"protocolVersion":1,"cwd":"/project"}` | `{"protocolVersion":1,"tools":[],"commands":[],"events":[]}` |
| `tool/call` | `{"name":"review","arguments":{"path":"main.go"}}` | `{"content":[{"type":"text","text":"Review complete"}]}` |
| `command/run` | `{"name":"review","args":"main.go"}` | `{"text":"Review complete"}` |
| `hook/input` | `{"message":{...}}` | `{"message":{...}}` |
| `hook/before_request` | `{"model":"example","system":"...","messages":[],"tools":[]}` | `{"system":"...","messages":[]}` |
| `hook/before_provider_request` | `{"api":"openai-responses","model":"native-id","payload":{...}}` | `{"payload":{...}}` to replace the body |
| `hook/tool_call` | `{"toolCallId":"call_1","name":"review","arguments":{}}` | `{}` to allow, `{"arguments":{...}}` to replace arguments, or `{"deny":"reason"}` to block |
| `hook/tool_result` | Tool call fields plus `content` or `structuredOutput` and optional `error` | Replace `content` or `structuredOutput`, or supply `error`. |

Register tools with `name`, `description` and a JSON Schema object in `parameters`. Register commands with `name` and optional `description`. Command names omit the slash. Register event subscriptions with event type strings such as `turn_end`. The host sends subscribed events as `event` notifications with an `agent.Event` in `params`. The host may drop `message_delta` and `tool_execution_delta` notifications when an extension falls behind. Use the corresponding end events for the completed message or tool result.

Send streaming tool output as a `tool/progress` notification with `{"id":2,"text":"Reading main.go"}` in `params`. On cancellation, the host returns the context error and attempts to send a `$/cancelRequest` notification with the request ID. Exit when standard input closes.

## Hooks

Add a `hooks` array to the `initialize` result. An extension that guards a tool can register `{"protocolVersion":1,"hooks":["tool_call"],"hookVersion":"review-policy-v1"}`. When it receives `hook/tool_call` for an unsupported path, its reply can carry `{"deny":"review requires a path under src/"}`. Argument replacements are JSON objects. The next hook and the tool executor receive the replacement. `{"block":true,"reason":"..."}` also blocks execution. A hook may return `{}` to keep the current value. Hooks from multiple extensions run in the order in which the host loads their paths.

`input` transforms newly submitted prompts before the transcript is written. `before_request` can change the system instruction or model-visible messages, and the engine keeps the selected model and tool declarations. `tool_result` can replace content or edit an error message. Failed tools retain their error status. A structured nested call carries the script-facing JSON in `structuredOutput`. To change the value the script receives, return a replacement in that field. Codemode nested calls carry their own tool name and arguments.

Lifecycle hooks use `hook/<name>` on the same JSON-RPC connection. Decision hooks receive a request ID and reply with a result. Notifications arrive without a request ID.

| Hook | Payload and result |
| --- | --- |
| `session_before_switch` | Receives `reason` (`new` or `resume`) and available session paths. Return `{"cancel":true}` to keep the active session. |
| `session_before_fork` | Receives the selected `entryId`, `position` (`before` for a fork or `at` for a clone), and session paths. Return `{"cancel":true}` to keep the active session and skip creating the destination. |
| `session_shutdown`, `session_start` | The generation that approved a successful replacement receives both notifications in order. They carry the reason and session paths. |
| `session_before_compact` | Receives the reason, context messages, `firstKeptEntryId`, `tokensBefore`, custom instructions, and `willRetry`. Return `{"cancel":true}` or supply `{"compaction":{"summary":"…"}}`. A supplied `firstKeptEntryId` must match the prepared boundary so retained tool exchanges stay intact. |
| `session_compact`, `session_compact_failed` | Success follows the saved compaction and includes its entry ID, summary, and whether an extension supplied it. Failure includes an error and cancellation status for declined or interrupted compaction. |
| `before_agent_start` | Runs after `input`, before the new prompt enters history. Receives the transformed `message`, `prompt`, `images`, current `systemPrompt`, `model`, and `activeTools` (tool names). Return `model` with a registered selector, `thinking` with a supported level, or `activeTools` with the names to expose and execute this round. An empty list disables every tool for the round. Return `systemPrompt` to override the run prompt or `message` to append a user or custom text/image message. A custom message can use `{"customType":"my-extension","content":"Extra context"}`. |
| `after_provider_response` | Reports the model, HTTP status, and normalized response headers before the body is read. This applies to GoPi HTTP providers and omits authentication and cookie headers. |
| `cache_warming_decision` | Receives the selected model, phase, costs, continuation probability, and proposed action when a cache refresh is due. Reply with `{"action":"warm"}`, `{"action":"stop"}`, or `{}`. |
| `mcp_servers_change` | Notifies extensions after a live change to extension-declared MCP registrations when MCP is enabled. The payload has a sorted `servers` array of names. |
| `model_response` | Reports the normalized model reply or provider error for each completed attempt. It runs before the conversation engine saves the assistant message. |

Model and tool selections apply to the first model request and its tool batch. Automatic continuation starts with the session model and the catalog pinned for that next round. A thinking override applies to the selected model, or to the current model when the result omits `model`. Use `off` to disable thinking. An explicit CLI endpoint accepts thinking overrides for its current model. Select a registry route to let an extension choose among registered models.

`before_provider_request` receives the final native JSON body after protocol encoding on each HTTP attempt, including retries. It applies to Responses, Chat Completions and Anthropic Messages. The hook may return a full replacement body. The selected route controls the endpoint and credentials, and the session catalog controls which tool calls can execute. An extension-owned stream callback receives its normalized request through `model/stream`.

A fresh Durable run stores the prepared input, injected messages, system override, and the first request's selected model, tool declarations and hook generation. Resume uses that stored work. A reopened request without a committed reply starts another HTTP attempt. A reload keeps the previous extension generation available until its pinned request or session transition finishes.

Register a nonempty `hookVersion` when declaring tool hooks. Update it when hook behavior changes in code or configuration outside the entry file or manifest. Keep hooks free of external side effects. Durable model tool batches save prepared arguments with the calls while the transcript retains the model arguments. Ordinary tool intents and resumable invocations use the prepared arguments. Recorded tool receipts contain the transformed result. A tool eligible for replay can execute again before its receipt is committed.

Embedded Go applications can use the same wrappers to install a policy on a workspace.

```go
hooks := extensions.Hooks{
    Version: "review-policy-v1",
    ToolCall: func(ctx context.Context, call extensions.ToolCall) error {
        if call.Name == "review" && len(call.Arguments) == 0 {
            return errors.New("review requires arguments")
        }
        return nil
    },
}
tools, err := hooks.WrapTools(baseTools)
if err != nil {
    return err
}
drained, err := workspace.SetExecution(hooks.WrapProvider(baseProvider), system, tools)
if err != nil {
    return err
}
// Wait for drained before closing the previous extension host.
```

## Frontend UI

Send a JSON-RPC request with method `ui/request` and a numeric ID for a dialog. Include the host call's ID as `requestId` to dismiss the dialog when that call ends.

```json
{"jsonrpc":"2.0","id":41,"method":"ui/request","params":{"requestId":2,"method":"confirm","title":"Run review?","timeout":10000}}
```

The host replies on stdin with the dialog's ID and a result of `{"confirmed":false}` for `confirm`, `{"value":"chosen text"}` for `select`, `input`, and `editor`, or `{"cancelled":true}` on dismissal. Continue reading stdin while waiting so the process can receive results and cancellation notifications.

Use `options` for `select`, `placeholder` for `input`, and `prefill` for either `input` or `editor`. Set `password: true` on an input that should be masked. Timeouts are in milliseconds. Dialogs are available once the frontend starts.

Send `notify`, `setStatus`, and `setWidget` as `ui/request` notifications. Use `message` with optional `notifyType`, `statusKey` with `statusText`, or `widgetKey` with `widgetLines`. Omit the status text or widget lines to clear the keyed item. Widgets appear above the editor by default and also accept `widgetPlacement: "belowEditor"`.

RPC clients receive `extension_ui_request` records. Respond with `extension_ui_response`, the supplied string ID, and the dialog result fields.

### Advanced frontend UI

The optional `initialize.result.ui` declares shortcuts, a footer, an input editor, autocomplete, and renderer selectors for the extension process.

```json
{
  "protocolVersion": 1,
  "ui": {
    "autocomplete": {"triggerCharacters":["#"]},
    "shortcuts": [{"key":"f6","description":"Open review choices"}],
    "footer": {"lines":["Review mode   F6 choices"]},
    "editor": {"prompt":"Review>","placeholder":"Review notes","keys":["f7","f8"]},
    "renderers": [
      {"kind":"message","name":"assistant"},
      {"kind":"entry","name":"review-choice"},
      {"kind":"toolCall","name":"review_example"},
      {"kind":"toolResult","name":"review_example"}
    ]
  }
}
```

| Pi API | GoPi process protocol |
| --- | --- |
| `registerShortcut` | Declare a function key or a modified key in `ui.shortcuts`. Handle `ui/action` with `kind: "shortcut"` and the normalized `key`. Include `description` to list the shortcut in `/hotkeys`. |
| `ctx.ui.setFooter` | Declare `ui.footer` or send `ui/request` with `method: "setFooter"` and a `presentation`. Omit the presentation to release that footer. Dialogs and built-in panels show their own key hints. |
| `registerMessageRenderer` | Declare `kind: "message"` with the saved message role as `name`, including `custom` for custom messages injected by `before_agent_start`. The action carries `message` and the available `entryId`. |
| `registerEntryRenderer` | Declare `kind: "entry"` with `name: "compaction"` for saved compaction rows, or your own `customType` for `showEntry` rows. Send `ui/request` with `method: "showEntry"` and `entry: {customType, data, presentation}`. These custom entries are frontend-only and scoped to this process. The action receives the entry or, for a compaction, its summary message and ID. |
| Tool `renderCall` and `renderResult` | Declare `toolCall` or `toolResult` with the tool name. Both actions carry `toolCallId` and the available `call` and `entryId`. Results also carry the available `message`, `output`, and `error`. |
| `ctx.ui.setEditorComponent` | Declare `ui.editor` or install it at runtime with `configure`. The frontend owns the draft and routes declared keys to the process. |
| `ctx.ui.custom` | Send an identified `ui/request` with `method: "component"`, optional `presentation`, and `choices: [{id, label}, …]`. The response is `{"value":"choice-id"}` or `{"cancelled":true}`. Wait for the result and issue another component request to advance a multi-step interaction. |

The first active extension in load order owns a contested shortcut, footer, editor, or renderer selector. Open dialogs and panels receive keys first. An active editor can claim its declared keys before the built-in actions. Built-in actions still take precedence over extension shortcuts. Esc or Ctrl+C dismisses a component.

#### Runtime editor

Send `ui/request` with `method: "configure"` and a complete `config` object. Use `config.editor` to install or replace the editor. Use `editor: null` or omit `editor` to release it. A later configuration can install it again. Include any existing shortcuts, footer, renderer selectors, and autocomplete declaration you want in the new configuration. The frontend keeps the current draft when the configuration changes. An identified request receives `{}` on acceptance, a JSON-RPC error for invalid configuration, or `{"cancelled":true}` when the frontend cannot accept it.

```jsonl
{"jsonrpc":"2.0","id":103,"method":"ui/request","params":{"method":"configure","config":{"editor":{"prompt":"Review>","keys":["enter","esc","+","x","f8"]}}}}
```

An editor action carries `kind: "editor"`, the normalized `key`, the current `draft`, and the configuration's `configId`. Printable key events also carry their original `text` when supplied by the frontend. Keys can be named keys, single printable characters, or modified keys such as `ctrl++`. Return `{}` to consume the key, or `{"passThrough":true}` to run the original built-in or ordinary editing action. You can also return a replacement `draft`, a `presentation` above the editor, `submit: true` to submit the draft, or `restore: true` to release the editor until the next configuration. An explicit submit takes precedence over pass-through.

Shortcut and editor callbacks have up to 30 seconds, including time spent waiting for a component. Set `requestId` on a component request to tie it to that callback. While an editor callback waits, the terminal buffers subsequent input in order. Esc or Ctrl+C cancels the pending callback and restores normal editing. The terminal also restores normal editing when that input buffer fills. Replacement configurations retire outstanding editor callbacks. A process exit releases its state and cancels its dialogs and actions.

#### Text rendering

Render actions carry `width` in columns, `theme` with its available `name` and resolved color roles in `colors`, and `expanded` for the tool output view. The terminal sends assistant snapshots while they stream, with `isPartial: true` and an evolving `message`. A committed message carries `isPartial: false` and its available `entryId`.

Tool callbacks also receive the available `args` and `cwd`, plus `argsComplete`, `executionStarted`, `isPartial`, and `isError`. GoPi emits tool-call blocks with complete arguments. A running result carries the accumulated text progress in `output`, and a completed result carries the available persisted `message`. Both use the same `toolCallId`. Read `expanded` to choose the text you want displayed in each mode.

A presentation has an optional `title` and an array of text `lines`. Frontends handle wrapping and terminal-safe styling. Return `{"presentation":{"title":"Review status","lines":["Complete"]}}` to supply text or `{}` to use the built-in rendering. The terminal coalesces rapid updates, runs at most four render callbacks at a time with 300 ms deadlines, and caches completed presentations. Changes in width, theme, or tool expansion refresh the presentations.

#### Autocomplete

Declare `ui.autocomplete.triggerCharacters` to start suggestions at token boundaries. The terminal also queries on Tab with `force: true`. Built-in slash commands and file references supply the first candidate list. Each provider runs in registration order and receives the list produced by the previous provider. A runtime configuration replaces that scope’s autocomplete declaration. Omit the declaration from the new configuration to unload the provider.

For static candidates, include `suggestions: [{value, label, description}]` in the declaration. GoPi appends matching values to the previous list. For dynamic candidates, omit the declaration's `suggestions` and handle `ui/action` with `kind: "autocomplete"` and an `autocomplete` object.

```jsonl
{"jsonrpc":"2.0","id":7,"method":"ui/action","params":{"kind":"autocomplete","autocomplete":{"draft":"See #pr","cursor":7,"prefix":"#pr","previous":[]}}}
{"jsonrpc":"2.0","id":7,"result":{"suggestions":[{"value":"#project","label":"Project","description":"Insert a project reference","edit":{"start":4,"end":7,"text":"project()","cursor":12}}]}}
```

Return `{}` to preserve `previous`. Return `{suggestions: [...previous, ...items]}` to add candidates, or send a replacement list to filter or reorder them. An empty list clears the menu. Each candidate can provide a replacement `edit`. GoPi otherwise replaces the matched `prefix` immediately before the cursor with `value`. Edits use a half-open range and UTF-8 byte offsets. The optional `edit.cursor` is measured in the resulting draft and defaults to the end of the inserted text. Set `continue: true` to refresh suggestions after applying the candidate. When migrating Pi's `applyCompletion`, compute that edit while constructing each item.

The provider chain has a 500 ms deadline. A skipped, failed, or timed-out callback keeps the previous list. Draft changes, cursor moves, and provider retirement invalidate earlier work. Keep reading stdin while computing and handle `$/cancelRequest` for the corresponding request ID. A successful reload retires the old autocomplete provider as soon as the replacement catalog is published.

#### RPC client

RPC emits `extension_ui_request` with `method: "configure"` for a nonempty initialize declaration and for every accepted runtime configuration. Its `scope` identifies the process instance. Its `id` identifies that configuration. Display updates carry the same scope, and `reset` asks the client to discard that scope. `dismiss` carries the ID of a canceled or timed-out `component`. Classic dialogs retain their existing request and response records.

Send a frontend action as a normal command record. Its response uses `type: "response"` and carries the extension's structured result in `data`.

```jsonl
{"id":"format","type":"extension_ui_action","scope":"<scope>","action":{"kind":"editor","configId":"<configure-id>","key":"f7","draft":"check tests"}}
{"id":"choose","type":"extension_ui_action","scope":"<scope>","action":{"kind":"shortcut","key":"f6"}}
{"id":"draw","type":"extension_ui_action","scope":"<scope>","action":{"kind":"message","name":"assistant","width":80,"theme":{"name":"default"},"expanded":false,"isPartial":true,"message":{"role":"assistant","content":[{"type":"text","text":"Working"}]}}}
```

Clients can send the current configuration ID to reject a key queued under an earlier editor. Apply the result to the matching configuration and draft that produced it. To render, use the normal conversation stream as the source of transcript and tool data and provide the client's render context in the action. The example shortcut emits a component request before settling. Answer with `{"type":"extension_ui_response","id":"<component-id>","value":"approve"}`.

For autocomplete, send the current draft snapshot as its own command.

```jsonl
{"id":"draft-8","type":"extension_ui_autocomplete","autocomplete":{"draft":"See #pr","cursor":7}}
{"id":"dismiss","type":"extension_ui_autocomplete","autocomplete":null}
```

The result in `data.suggestions` includes concrete edits for both built-in and extension candidates. Each new request supersedes the previous one. A superseded request replies with `data.cancelled: true`. Clients should apply results only to the latest matching draft and cursor, and cancel when dismissing the menu. Discard cached suggestions when autocomplete registration changes, including a `resetAutocomplete` or `reset` event for a scope in `data.scopes`. A client can query again to recover the remaining candidates.

#### Try the advanced UI

Run the [advanced UI example](examples/advanced-ui.mts) with Node.js 22.18 or later. This command lets you exercise the UI without model credentials.

```sh
demo_dir=$(mktemp -d)
GOPI_HOME="$demo_dir" go run ./cmd/gopi --no-session --no-approve --no-mcp \
  --extension extensions/examples/advanced-ui.mts --tools review_example \
  --api openai-completions --base-url http://127.0.0.1:1/v1 --model extension-demo
```

Type a draft and press F7 to format it. Press F6 or run `/review-ui` to open the choices. Choose an item with the arrow keys and Enter to add a display entry and update the footer. F8 restores the editor and retains the draft. Run `/review-crash` to observe the default UI return, then `/reload` to start a new extension instance. With a configured model endpoint, ask it to call `review_example` to see the call and result presentations.

## Declaring MCP servers and model routes

An extension can include `mcpServers` and `providers` in its `initialize` result. Their entries use the same fields as the corresponding sections of `mcp.json` and `models.json`.

```json
{
  "protocolVersion": 1,
  "mcpServers": {
    "project-search": {
      "type": "streamable-http",
      "url": "http://127.0.0.1:8081/mcp",
      "exposure": "direct"
    }
  },
  "providers": {
    "project-models": {
      "api": "openai-completions",
      "baseUrl": "http://127.0.0.1:8082/v1",
      "apiKeyEnv": "PROJECT_MODELS_API_KEY",
      "models": [{ "id": "assistant", "name": "Project assistant" }]
    }
  }
}
```

MCP registrations support stdio and streamable HTTP and follow the usual tool exposure and selection settings. Omit `exposure` to make tools discoverable and callable from Codemode, which activates automatically by default. Set `autoEnableCodemode` to `false` in `mcp.json` to opt out of auto-activation. Set `exposure` to `direct` to declare the MCP tools individually to the model. Relative stdio working directories resolve from the session directory. The `--no-mcp` and `--no-tools` switches also apply to extension-declared servers.

Provider registrations support `openai-responses`, `openai-completions`, and `anthropic-messages`. In registry mode, use `--model provider/id` at startup, the model picker, or RPC `set_model`. The CLI includes extension models in `--list-models`. Extensions can declare `apiKeyEnv` or use an endpoint-specific saved key. A CLI invocation configured for a single endpoint continues to select models on that endpoint.

Each provider and MCP server needs its own name across configuration and extensions. MCP names that normalize to the same tool namespace also conflict. Reload reads the full declarations from the replacement processes, so an omitted entry is removed. Select another model before removing the selected extension model. A validation or connection failure keeps the current catalog and processes available.

## Command-line flags

Declare startup flags in the `initialize` result. Use a long option name without the leading dashes, a `string` or `bool` type, a description, and an optional typed default. The protocol also accepts Pi's `boolean` spelling. Omitted defaults are the empty string and false. Names are unique across loaded extensions and the CLI's built-in flags.

```json
{
  "protocolVersion": 1,
  "flags": [
    {"name":"virtual-label","type":"string","description":"Prefix model replies","default":"Virtual: "},
    {"name":"virtual-upper","type":"bool","description":"Uppercase the reply","default":false}
  ]
}
```

After parsing a normal invocation, the host sends `flags/set` to each declaring process with its resolved values, for example `{"values":{"virtual-label":"Demo: ","virtual-upper":true}}`. Store the values and reply with `{}`. This runs before resource discovery and makes the values available to commands, tools, and model callbacks. Reload reuses explicit values for the same extension path and flag name, and resolves omitted values from the new declarations. The CLI displays extension options and defaults in `--help`.

Put extension and trust selection options before extension flags, or attach a string value with `--name=value` when selection options follow. Use the same form for a value beginning with `-`. Boolean flags accept `--flag` and `--flag=false`. An explicit `-e` path opts that extension in, and automatic project extension discovery follows the project trust decision.

```sh
go run ./cmd/gopi -e examples/extension/virtual-model.mjs --help
go run ./cmd/gopi -e examples/extension/virtual-model.mjs --print --no-session \
  --no-approve --no-mcp --model virtual/demo --virtual-label='Demo: ' --virtual-upper 'hello'
```

The second invocation returns `Demo: HELLO`.

## Streaming a virtual model

A provider declaration with a `stream` callback name has the same model IDs, aliases, and thinking levels as other routes. The process supplies the backend. Configure its credentials inside the extension. The host passes the effective thinking level and optional output cap, and the callback applies them.

```json
{
  "protocolVersion": 1,
  "providers": {
    "virtual": {
      "stream": "generate",
      "models": [{"id":"demo","aliases":["virtual-demo"]}]
    }
  }
}
```

The host sends `model/stream` with `provider`, `callback`, `model` (the native ID), `system`, `messages`, `tools`, and optional `thinking` and `maxTokens`. Messages carry their roles, agent content blocks, and any `toolCallId`. Tool definitions include their JSON Schema. Send incremental blocks while handling the request.

```jsonl
{"jsonrpc":"2.0","method":"model/delta","params":{"id":7,"block":{"type":"text","text":"Hello"}}}
{"jsonrpc":"2.0","id":7,"result":{"content":[{"type":"text","text":"Hello!"}],"stopReason":"stop","usage":{"input":13,"output":2}}}
```

The final `content` contains the full blocks. For a tool call, include `{"type":"tool_call","id":"call-1","name":"greet","arguments":{"name":"Ada"}}` in the final content and return `stopReason: "tool_use"`. GoPi invokes the tool and sends the result in the conversation on the next request. Optional usage fields are `input`, `output`, `cacheRead`, and `cacheWrite`. Report failures with a JSON-RPC error for the same request ID. Handle `$/cancelRequest` by stopping work for its `params.id`. Independent requests can overlap, so continue reading stdin while a callback runs.

## Discovering and updating resources

Register the `resources_discover` hook to return `skillPaths`, `promptPaths`, and `themePaths`. The host calls `hook/resources_discover` with `{"cwd":"/project","reason":"startup"}` or `reason: "reload"` while staging the next catalog. The initialize reply can declare these paths directly as well. Resolve relative paths from the extension entry point or launch manifest. Each path names a file. GoPi checks names against the other visible resources and applies the resource flags for skills, prompts, and themes.

A running process can send a `resources/update` request with the full set of declarations it wants to own. The parameters are an object with any of `providers`, `mcpServers`, `tools`, `commands`, `skillPaths`, `promptPaths`, and `themePaths`. Omitted collections are empty. Use a positive ID greater than all previous update IDs from this process and wait for the reply before another update. The host returns `{}` after publication or a JSON-RPC error on failure. Running a discovery request and resolving its paths finish before publication. If an update conflicts with another registration, has an invalid definition, or cannot connect to MCP, the previous catalog stays active. Switch models before removing the currently selected route.

For a hot update, `model/stream`, `tool/call`, and `command/run` carry `resourceRevision` equal to the update's request ID. Initial declarations have an implicit revision of zero. Stage handlers for the new revision before sending the update, and keep handlers for previously published revisions available while outstanding requests finish. A request already using the old catalog can still invoke the old tools. Subsequent model requests acquire the new catalog. Hot updates keep the extension process, subscriptions and UI scope open. `/reload` starts new processes and retires the previous ones after the pinned requests finish. The generation that observes `turn_start` receives that turn's events through `turn_end`.

### Try the virtual model

```sh
demo_dir=$(mktemp -d)
GOPI_HOME="$demo_dir" go run ./cmd/gopi --print --no-session --no-approve \
  --no-builtin-tools --no-mcp --extension examples/extension/virtual-model.mjs \
  --model virtual/demo 'greet Ada'
```

The assistant's final text is `Virtual: Hello, Ada!`. With `--mode rpc` in place of `--print`, omit the positional prompt and send `get_available_models` or `prompt` records. A prompt with `message: "/publish-virtual"` adds `virtual/extra` and changes subsequent replies to start with `Updated:`. Use `fail` to exercise a model error or submit `wait` followed by `abort` to cancel a live stream. [virtual-model.mjs](../examples/extension/virtual-model.mjs)

## Prompt cache warming

In registry mode, configure the short prompt cache TTL in seconds for a model served by a stateless OpenAI Chat Completions or Responses endpoint. Add token prices per million in USD to let GoPi estimate the expected savings. This example shows the corresponding model entry in `models.json`.

```json
{
  "id": "cached-model",
  "promptCache": {"short": 300},
  "cost": {"input": 3.0, "output": 12.0, "cacheRead": 0.3, "cacheWrite": 0}
}
```

The `cacheWarming` setting defaults to `"idle"`, which starts warming after a successful agent run using its last completed eligible request. Set `"streaming"` to permit refreshes of completed requests while the same agent run is active, or `"off"` to disable them. The scheduler requires a TTL greater than ten seconds. It targets 90% of that TTL and reserves at least ten seconds before expiry. Idle warming is bounded to 30 minutes from the original request, and streaming warming to one hour. `--offline` disables automatic refreshes.

At each refresh, GoPi estimates the price of a cache read and the minimum output cap. It proposes `"warm"` when the estimated savings reach USD 0.05. For idle requests it uses the upstream continuation probability of 0.15. With unknown prices or usage it proposes `"stop"`. An extension can register `cache_warming_decision` in `initialize.hooks` and override that proposal with `{"action":"warm"}` or `{"action":"stop"}`. The last valid override wins. Errors and omitted actions preserve the current decision.

The refresh reuses the original model, system prompt, history, tools, and request settings. Chat Completions caps output at one token and Responses caps it at the API minimum of 16. GoPi discards the refresh reply, including proposed tool calls. A failed refresh stops the schedule. Abort, a new request, a model or branch change, catalog replacement, and CLI shutdown cancel or invalidate outstanding refreshes.

The current Pi default Magpie route `group/ds-flash` has no declared TTL. The user's Pi configuration declares 300 seconds for Magpie `codex/gpt-6.2-sol`. GoPi reads the TTL from its own model registry. The supported replay routes use stateless OpenAI-compatible HTTP, with an explicit short TTL. [Pi cache policy at the comparison revision](https://github.com/earendil-works/pi/blob/d4d188646c6bbd5d103238cbd05f1e5c01feb9e4/packages/ai/src/cache-warming.ts)

## Migrating a Pi TypeScript extension

Pi calls your `export default function (pi: ExtensionAPI)` inside its runtime. GoPi starts a separate process and asks it for declarations with `initialize`. Move business logic into functions that take ordinary values, then adapt Pi handler inputs and outputs at the process boundary. The greeting example uses a single `greet()` function for both entry points and runs on Node.js 22.18 or later with built-in TypeScript stripping. [hello.mts](../examples/extension/hello.mts)

| Pi TypeScript API | GoPi stdio equivalent |
| --- | --- |
| `pi.registerTool({ name, description, parameters, execute })` | Return `name`, `description`, and the JSON Schema for `parameters` in `initialize.result.tools`. Set `executionMode: "sequential"` to run the whole assistant batch in order whenever this tool is called. Read `params.arguments` in `tool/call` and return `{ content }`. |
| `pi.registerCommand(name, { description, handler })` | Return `{ name, description }` in `initialize.result.commands`. Read `params.args` in `command/run` and return `{ text }` for the command output. |
| `pi.on("turn_end", handler)` for observation | Add `"turn_end"` to `initialize.result.events` and handle `event` notifications with `params.type === "turn_end"`. Use the [GoPi event fields](../agent/events.go). |
| `pi.on("before_agent_start", handler)` | Register `before_agent_start` and return the model selector, thinking level, or active tool names for the round. |
| `pi.on("before_provider_request", handler)` | Register `before_provider_request` and return the replacement native body in `payload`. |
| `pi.on("tool_call", handler)` | Register `tool_call` and a `hookVersion`. Return `{ deny: reason }` to block or `{ arguments: updatedInput }` to pass the updated inputs to the tool. |
| `execute(..., signal, onUpdate, ...)` for asynchronous work | Use the request ID in `tool/progress` notifications. Keep reading stdin and use `$/cancelRequest` with the same ID to abort the matching operation. |
| `ctx.ui.notify()` or `ctx.ui.confirm()` | Send `ui/request` as a notification or a request, respectively. See [Frontend UI](#frontend-ui) for the dialog lifecycle. |
| `ctx.ui.addAutocompleteProvider()` | Declare `ui.autocomplete`. Read `previous` in the autocomplete callback and return candidates with edits for custom insertion or cursor placement. See [Autocomplete](#autocomplete). |
| `pi.registerFlag()` and `pi.getFlag()` | Declare `flags` in `initialize.result`. Read invocation values from `flags/set` before discovery. |
| `pi.registerMcpServer()` or `pi.registerProvider()` | Declare `mcpServers` or `providers`. Send `resources/update` to publish a replacement while running. |
| Provider `streamSimple` or `refreshModels` | Implement `model/stream` for a callback provider. Refresh its available models by sending updated declarations after discovering the new list. |
| `pi.on("resources_discover", handler)` | Register the `resources_discover` hook and return contributed paths from `hook/resources_discover`. |

See [Advanced frontend UI](#advanced-frontend-ui) for the supported presentation and interaction contracts. The GoPi catalog starts with each process generation's `initialize` reply and can be updated by the running extension. Use Node-compatible imports and syntax, or compile extensions that require TypeScript transforms to JavaScript before loading them. Explicit `--extension` paths opt in to execution. Automatic discovery from `.gopi/extensions` requires project trust.

### Try registration, invocation, and reload over RPC

Run this from the repository root. The temporary copy can be edited while GoPi is running, and the loopback endpoint lets the slash-command walkthrough run without model credentials.

```sh
demo_dir=$(mktemp -d)
cp examples/extension/hello.mts "$demo_dir/hello.mts"
echo "Edit $demo_dir/hello.mts during the reload step"
GOPI_HOME="$demo_dir/home" go run ./cmd/gopi --mode rpc --no-session \
  --no-approve --no-mcp --extension "$demo_dir/hello.mts" \
  --tools migration_hello --api openai-completions \
  --base-url http://127.0.0.1:1/v1 --model extension-demo
```

Send one JSON line at a time and wait for its response. These are GoPi frontend RPC records. GoPi sends the extension its own JSON-RPC requests over the child process's stdin.

```jsonl
{"id":"list","type":"get_commands"}
{"id":"before","type":"prompt","message":"/migration-hello Ada"}
```

The command list includes `migration-hello`. The second response has `data.text` equal to `Hello, Ada! (v1)` and `data.disposition` equal to `handled`.

In another terminal, change `const revision = "v1"` to `const revision = "v2"` in the temporary copy. Send the next two lines to the same process, waiting for `reload` to succeed before invoking the command again.

```jsonl
{"id":"reload","type":"reload"}
{"id":"after","type":"prompt","message":"/migration-hello Ada"}
```

The second invocation returns `Hello, Ada! (v2)`. Close stdin with Ctrl-D to exit. To try the tool path, launch with a configured model endpoint and send a `prompt` asking the model to call `migration_hello` with `name` set to `Ada`. The RPC stream reports the tool result in `tool_execution_end`, and the extension writes its `turn_end` diagnostic to stderr.

## Replacing a generation

The CLI opens and validates the replacement generation before publishing its provider and tools together with `SetExecution`. The same generation wraps tools made available to Codemode. Wait for the channel returned by `SetExecution` before closing the retired host. A failed `Open` closes its partially started generation and leaves the active generation under the caller's control.
