# GoPi Codemode

`codemode.New(tools)` creates a JavaScript tool with its own in-memory session store. Reuse the tool for calls within one session. Hosts that rebuild tool catalogs can use `NewWithStore(tools, store)` with the same store. `NewDurableStore(runtime, sessionKey)` uses a document in the host's SQLite runtime and restores values when the host reopens that runtime with the same key. Each conversation or branch uses its own store or durable key. The CLI stores each successful delta with its tool result in the transcript. A fork inherits values through its fork point, and switching branches restores the values from the selected ancestry. New in-memory sessions start with an empty store. Existing companion files supply the initial values for older sessions.

Scripts run as async function bodies. Use `await tools.name(args)` and `Promise.allSettled` for calls, `ALL_TOOLS`, `searchTools`, and `describeTool` for discovery, and `text` or `image` for output. The explicit catalog grants each guest its tool capabilities. The guest has its own QuickJS heap and a 48 MiB WebAssembly memory limit. Its default deadline is 30 seconds. The host supplies WASI with an empty filesystem and environment and provides no network, module loader, or Node globals.

## Script output

GoPi accepts raw JavaScript on OpenAI Responses routes that enable grammar tools. Add `--openai-grammar-tools` with a direct `--api openai-responses` endpoint, or set `supportsOpenAIGrammarTools: true` on a compatible entry in `models.json`. The default route uses the tool's JSON `code` argument. In either form, the first line can set the estimated text budget and the script deadline.

```js
// @options: {"max_output_tokens": 2000, "timeout_ms": 60000}
const result = await tools.bash({command: "git status --short"});
console.log("exit code", result.exit_code);
return result.output;
```

The default budget is 10,000 tokens, estimated at four UTF-16 code units per token. Longer output keeps its beginning and end and includes the path to the complete text. The script fails if output exceeds 16,777,216 characters of text and base64 image data or 100,000 output calls. The existing `timeout_ms` tool argument can also set the deadline. If both forms are supplied, use the same value in both. The maximum deadline is 300,000 ms.

`text(value)` and a top-level return emit text. Multiple text items are numbered. `console.log`, `info`, `warn`, `error`, and `debug` appear together after regular output. `exit()` finishes successfully and applies the store writes made up to that point. Script failures include the output captured before the failure. The error carries the formatted text and file paths for model-facing callers. Go callers of `Execute` also receive the image blocks in the result.

`image(value)` accepts a base64 data URL, an `{ image_url }` object, or an image block with `type: "image"` and base64 `data`. PNG, JPEG, GIF, and WebP images are attached and saved as temporary files. The path appears beside the image. A script can pass that path to a later tool call.

The built-in `bash` result is `{ output, truncated, full_output_path?, exit_code, wall_time_seconds }`. Nonzero exit status is available in `exit_code`. The output contains up to 1 MiB of raw transcript before UTF-8 decoding. Above that limit, it includes the first and last 512 KiB and a path to the full transcript. `read` returns text or an image block with a `note` from the read tool.

Nested MCP calls resolve to their protocol `CallToolResult` with full `content`, optional `structuredContent` and `isError`, and any remaining protocol fields exposed by the SDK after removing top-level `_meta`. Check `isError` for operational failures. Invalid arguments and transport or protocol errors reject the promise.

`ALL_TOOLS` and `await searchTools(query, { limit, namespace })` return entries with a callable name and a TypeScript declaration in `description`. Search ranks matching tools and defaults to eight entries. `await describeTool(name)` returns one declaration, and `await describeNamespace(name)` lists the tools from that namespace. The model-facing description has a 3,000-token declaration budget and lists directly exposed tools. Deferred and Codemode-only tools are available through script discovery.

SDK hosts can implement `codemode.StructuredTool` with `ExecuteStructured(ctx, args) (json.RawMessage, error)` and set `ToolSpec.OutputSchema` for the discovery declaration. Codemode applies the tool's regular argument schema before invocation and exposes the resulting JSON value to the script. A Go error rejects the promise. Direct calls continue to use the tool's ordinary `Execute` method.

## Session state

`store(key, value)` snapshots small JSON values. `load(key)` returns a fresh copy or `undefined`. Passing `undefined` to `store` deletes a key. The host merges stored values after a successful script. A value can occupy 256 KiB and the session can hold 1 MiB. In durable sessions, each nested call has its own SQLite intent and receipt. Recovery reuses completed receipts, retries pending safe calls with their stored intent IDs, and gives the script a rejected promise with an unknown outcome for each pending unsafe call. It delivers replayed replies in recorded order and reports a conflict when the script changes the tool or arguments at a recorded position or skips a recorded call. The script uses its original store snapshot on restart. The successful store delta has a separate idempotent effect.

The outer tool receipt remains the final transcript result. Existing outer receipts are reused. An interrupted outer intent admitted under the earlier format still settles as unknown.

The behavior follows Pi at commit `d4d188646c6bbd5d103238cbd05f1e5c01feb9e4`. The bundled QuickJS guest and verification details are documented alongside the binary. [Pi Codemode](https://github.com/earendil-works/pi/blob/d4d188646c6bbd5d103238cbd05f1e5c01feb9e4/packages/coding-agent/docs/codemode.md) · [QuickJS provenance](quickjs/README.md)

## Script models

The CLI enables `models` when an effective `settings.json` contains a `codemodeModels` array. The same configuration rules apply to personal settings and trusted project settings. SDK hosts can inject their own catalog and execution implementation with `NewWithModels(tools, store, models)`.

For example, configure a System One classifier and an OpenAI-compatible image endpoint.

```json
{
  "codemodeModels": [
    {
      "provider": "typesafe",
      "id": "jev-latest",
      "type": "classifier",
      "api": "typesafe-system-one",
      "baseUrl": "https://api.typesafe.ai/v1",
      "apiKeyEnv": "TYPESAFE_API_KEY",
      "input": ["text", "image"]
    },
    {
      "provider": "openai",
      "id": "gpt-image-1",
      "type": "image",
      "api": "openai-images",
      "baseUrl": "https://api.openai.com/v1",
      "apiKeyEnv": "OPENAI_API_KEY",
      "input": ["text", "image"]
    }
  ]
}
```

Each request uses the configured route for its provider and model ID. Credentials come from an explicit `apiKey`, an existing CLI credential for the endpoint, or `apiKeyEnv` in that order. A required but missing credential leaves the route unavailable. An explicit local endpoint can omit credentials.

| API | Requests | Image handling |
| --- | --- | --- |
| `typesafe-system-one` | `POST /systemone` | PNG and JPEG assets by default. Set `imageInput` to `state-image-urls` for a router or compatible proxy. OpenRouter uses that format by default. |
| `llama-cpp-classify` | `POST /tokenize`, `/apply-template`, `/completion` at the llama-server root | Text input. |
| `openai-decisions` | `POST /decisions` | Inline images when the route declares image input. |
| `openai-images` | `POST /images/generations` and multipart `POST /images/edits` | Inline reference images and base64 responses. |
| `openrouter-images` | `POST /chat/completions` with image modality | Inline references and inline output images. Set `outputText: true` to request accompanying text. |

Use `getAvailable(provider?)` or `getAvailableOfType(type, provider?)` to list available routes. `getModelsOfType(type, provider?)` includes unavailable routes. `getModel(provider, id)` and `getModelOfType(type, provider, id)` return one entry or `undefined`. Chat models appear in discovery. Classifiers and image models execute through their respective methods.

```js
const classifier = (await models.getAvailableOfType("classifier"))[0];
if (!classifier) return "Configure a classifier in codemodeModels";
const result = await models.classify(classifier, {
  state: { message: "The deployment succeeded." },
  questions: {
    success: {
      type: "bool",
      instructions: "Does the message report a successful deployment?",
      criteria: { true: "Success", false: "Failure or unknown" },
    },
  },
});
if (result.stopReason !== "stop") return result.errorMessage;
return result.answers.success.probability;
```

`classify(model, { state, questions, images })` accepts `choice`, `score`, and `bool` questions. `generateImages(model, { input })` accepts a text prompt and optional inline references. Output contains image and text blocks, which scripts can emit with `image(block)` and `text(block.text)`. Provider failures appear in `stopReason` and `errorMessage`. Replies include token counts and cost when the endpoint reports them. Set the tool's `timeout_ms` for longer image requests.

For `llama-cpp-classify`, set `baseUrl` to the server root or its `/v1` URL. Each question uses single-token labels. The route reads next-token log probabilities and normalizes them over the labels. An incomplete readout triggers a deeper request for the same prompt.

A script can issue 16 model calls, including discovery, out of its 32 total bridge calls. Up to four model executions run concurrently. Model inputs are capped at 1 MiB per call and 4 MiB per script. Individual model responses are capped at 4 MiB and count toward the script's 8 MiB nested result budget.

Durable sessions journal discovery and model execution alongside other nested calls. Discovery can rerun when its receipt is missing. An execution with a receipt reuses the recorded result, including provider errors and usage. If an execution has an intent and no receipt after a crash, the script receives an error result with an unknown outcome. The existing outer receipt remains the final script result.
