import { appendFileSync } from "node:fs";
import { createInterface } from "node:readline";

const tool = "editor_render_tool";
const surfaces = {
  renderers: [
    { kind: "message", name: "assistant" },
    { kind: "toolCall", name: tool },
    { kind: "toolResult", name: tool },
  ],
};
const commands = ["editor-install", "editor-replace", "editor-release", "editor-crash"];
const configure = (prompt) => ({
  ...surfaces,
  editor: prompt && { prompt, placeholder: "fixture draft", keys: ["enter", "esc", "x", "+", "界", "f7", "f8"] },
});

function send(message) {
  process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...message }) + "\n");
}
const result = (id, value) => send({ id, result: value });

let requestID = 1000;
const pending = new Map();
for await (const line of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
  const { id, method, params, result: response, error } = JSON.parse(line);
  if (process.env.EDITOR_RENDER_LOG) {
    appendFileSync(process.env.EDITOR_RENDER_LOG, JSON.stringify({ id, method, params }) + "\n");
  }
  switch (method) {
    case "initialize":
      result(id, {
        protocolVersion: 1,
        ui: surfaces,
        commands: commands.map((name) => ({ name })),
        tools: [{ name: tool, description: "Emit progress.", parameters: { type: "object" } }],
        themePaths: ["editor-render-theme.json"],
      });
      break;
    case "command/run": {
      if (params.name === "editor-crash") process.exit(17);
      const prompt = { "editor-install": "One>", "editor-replace": "Two>" }[params.name] ?? null;
      const updateID = ++requestID;
      pending.set(updateID, id);
      send({ id: updateID, method: "ui/request", params: { method: "configure", config: configure(prompt) } });
      break;
    }
    case "tool/call":
      send({ method: "tool/progress", params: { id, text: "progress-first" } });
      setTimeout(() => send({ method: "tool/progress", params: { id, text: "-second" } }), 250);
      setTimeout(() => result(id, { content: [{ type: "text", text: "tool-final" }] }), 550);
      break;
    case "ui/action": {
      const { kind, key, draft, isPartial, expanded, width, theme } = params;
      if (kind === "editor") {
        if (key === "f7") {
          setTimeout(() => result(id, { draft: "STALE EDITOR RESPONSE", restore: true }), 600);
        } else if (key === "f8") {
          result(id, { restore: true });
        } else if (key === "x" || key === "界") {
          result(id, { draft: draft + "[" + (params.text || key) + "]" });
        } else if (key === "enter" && draft.endsWith("+")) {
          result(id, { draft: draft.slice(0, -1) + "!" });
        } else {
          result(id, { passThrough: true });
        }
        break;
      }
      const content = params.message?.content?.map((block) => block.text ?? "").join("") || params.output || "";
      const label = [kind, isPartial ? "partial" : "final", expanded ? "open" : "closed", width, theme?.name || "default"].join(" ");
      result(id, { presentation: { title: label, lines: [content] } });
      break;
    }
    case undefined: {
      const command = pending.get(id);
      if (command !== undefined) {
        pending.delete(id);
        result(command, { text: !error && !response?.cancelled ? "configure accepted" : "configure rejected" });
      }
      break;
    }
  }
}
