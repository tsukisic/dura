import { appendFileSync } from "node:fs";
import { createInterface } from "node:readline";

const input = createInterface({ input: process.stdin });
for await (const line of input) {
  const { id, method, params } = JSON.parse(line);
  if (id === undefined) continue;
  appendFileSync(process.env.GOPI_REQUEST_CONTROL_LOG, JSON.stringify({ method, params }) + "\n");
  let result = {};
  switch (method) {
    case "initialize":
      result = {
        protocolVersion: 1,
        hooks: ["before_agent_start", "before_request", "before_provider_request", "tool_call", "tool_result"],
        hookVersion: "request-control-v1",
        tools: ["allowed", "hidden"].map((name) => ({
          name, parameters: { type: "object", properties: { value: { type: "string" } } },
        })),
      };
      break;
    case "hook/before_agent_start":
      if (params.prompt === "defaults") break;
      result = {
        model: params.prompt === "unknown model" ? "fixture/missing" : "selected-alias",
        thinking: params.prompt === "unsupported thinking" ? "max" : "high",
        activeTools: params.prompt === "unknown tool" ? ["invented"] :
          params.prompt === "empty tools" ? [] : ["allowed"],
        systemPrompt: "turn system",
      };
      break;
    case "hook/before_request":
      result = {
        system: params.system + " / logical",
        model: "ignored-legacy-field",
        thinking: "max",
        tools: [{ name: "invented" }],
      };
      break;
    case "hook/before_provider_request":
      result = { payload: { ...params.payload, temperature: 0.25 } };
      break;
    case "hook/tool_call":
      if (params.arguments.value === "deny") result = { deny: "denied by fixture" };
      else result = { arguments: { value: params.arguments.value + " rewritten" } };
      break;
    case "tool/call":
      result = { content: [{ type: "text", text: params.arguments.value }] };
      break;
    case "hook/tool_result":
      result = { content: [{ type: "text", text: params.arguments.value + " settled" }] };
      break;
  }
  process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id, result }) + "\n");
}
