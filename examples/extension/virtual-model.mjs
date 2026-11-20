import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";

const lines = createInterface({ input: process.stdin });
const tool = {
  name: "virtual_greet",
  description: "Greet someone by name",
  parameters: { type: "object", properties: { name: { type: "string" } }, required: ["name"] },
};
const running = new Map();
const updates = new Map();
let revision = 0;
let flags = {};
const flagSpecs = [
  { name: "virtual-label", type: "string", description: "Prefix replies from the virtual model", default: "Virtual: " },
  { name: "virtual-upper", type: "bool", description: "Uppercase the final virtual reply", default: false },
];

function declarations(updated = false) {
  const models = [{ id: "demo", name: "Virtual demo", aliases: ["virtual-demo"] }];
  if (updated) models.push({ id: "extra", name: "Extra virtual model" });
  return {
    providers: { virtual: { stream: updated ? "updated" : "original", models } },
    tools: [tool],
    commands: [{ name: "publish-virtual", description: "Publish the updated virtual models" }],
  };
}
function send(record) {
  process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...record }) + "\n");
}
function delta(id, block) {
  send({ method: "model/delta", params: { id, block } });
}
function publish() {
  const id = ++revision;
  return new Promise((resolve, reject) => {
    updates.set(id, { resolve, reject });
    send({ id, method: "resources/update", params: declarations(true) });
  });
}
async function stream(id, request, signal) {
  const last = request.messages.at(-1);
  const input = last?.content.map((block) => block.text ?? "").join("") ?? "";
  if (input === "fail") throw new Error("virtual model error");

  const prefix = request.callback === "updated" ? "Updated: " : flags["virtual-label"];
  delta(id, { type: "text", text: prefix });
  await delay(input === "wait" ? 30_000 : 30, undefined, { signal });
  if (last?.role === "user" && input.startsWith("greet ") && request.tools?.some((spec) => spec.name === tool.name)) {
    const call = { type: "tool_call", id: "greet-" + id, name: tool.name, arguments: { name: input.slice(6) } };
    delta(id, call);
    return { content: [{ type: "text", text: prefix }, call], stopReason: "tool_use" };
  }
  const answer = flags["virtual-upper"] ? input.toUpperCase() : input;
  delta(id, { type: "text", text: answer });
  return { content: [{ type: "text", text: prefix + answer }], stopReason: "stop" };
}

async function request({ id, method, params }, signal) {
  switch (method) {
    case "initialize":
      return { protocolVersion: 1, flags: flagSpecs, ...declarations() };
    case "flags/set":
      flags = params.values;
      return {};
    case "model/stream":
      return stream(id, params, signal);
    case "tool/call":
      return { content: [{ type: "text", text: "Hello, " + params.arguments.name + "!" }] };
    case "command/run":
      await publish();
      return { text: "Published virtual/extra" };
    default:
      throw new Error("unknown method " + method);
  }
}

lines.on("line", (line) => {
  const message = JSON.parse(line);
  const { id, method, params, error } = message;
  if (method === "$/cancelRequest") {
    running.get(params.id)?.abort();
    return;
  }
  if (!method) {
    const update = updates.get(id);
    if (update) {
      updates.delete(id);
      if (error) update.reject(new Error(error.message));
      else update.resolve();
    }
    return;
  }
  if (id === undefined) return;
  const controller = new AbortController();
  running.set(id, controller);
  void request(message, controller.signal)
    .then((result) => send({ id, result }), (err) => send({ id, error: { code: -32000, message: err.message } }))
    .finally(() => running.delete(id));
});
lines.on("close", () => {
  for (const request of running.values()) request.abort();
});
