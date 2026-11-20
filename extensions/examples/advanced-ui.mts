import { createInterface } from "node:readline";

const registration = {
  protocolVersion: 1,
  ui: {
    shortcuts: [{ key: "f6", description: "Open review choices" }],
    footer: { lines: ["Review mode   F6 choices   F7 format draft"] },
    editor: { prompt: "Review>", placeholder: "Review notes", keys: ["f7", "f8"] },
    renderers: [
      { kind: "message", name: "assistant" },
      { kind: "entry", name: "review-choice" },
      { kind: "toolCall", name: "review_example" },
      { kind: "toolResult", name: "review_example" },
    ],
  },
  commands: [
    { name: "review-ui", description: "Open review choices" },
    { name: "review-crash", description: "Exit the extension to demonstrate recovery" },
  ],
  tools: [{
    name: "review_example",
    description: "Return the review status.",
    parameters: { type: "object", properties: {}, additionalProperties: false },
  }],
};

type HostMessage = {
  id?: number;
  method?: string;
  params?: {
    name?: string;
    kind?: string;
    key?: string;
    draft?: string;
    message?: { content: { type: string; text?: string }[] };
    entry?: { data?: { choice?: string } };
  };
  result?: { value?: string; cancelled?: boolean };
};

let nextDialog = 100;
const dialogs = new Map<number, number>();

function send(message: object): void {
  process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...message }) + "\n");
}

function display(params: object): void {
  send({ method: "ui/request", params });
}

function showChoices(requestId: number): void {
  const id = ++nextDialog;
  dialogs.set(id, requestId);
  send({
    id,
    method: "ui/request",
    params: {
      method: "component", requestId,
      presentation: { title: "Review choices", lines: ["Choose the next review step."] },
      choices: [{ id: "approve", label: "Approve" }, { id: "revise", label: "Request changes" }],
      timeout: 20000,
    },
  });
}

for await (const line of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
  const { id, method, params, result } = JSON.parse(line) as HostMessage;
  if (id === undefined) continue;
  if (method === undefined) {
    const requestId = dialogs.get(id);
    if (requestId === undefined) continue;
    dialogs.delete(id);
    if (result?.value) {
      display({
        method: "showEntry",
        entry: {
          customType: "review-choice",
          data: { choice: result.value },
          presentation: { title: "Review decision", lines: [result.value] },
        },
      });
      display({ method: "setFooter", presentation: { lines: [`Review decision: ${result.value}`] } });
    }
    send({ id: requestId, result: {} });
    continue;
  }
  switch (method) {
    case "initialize":
      send({ id, result: registration });
      break;
    case "command/run":
      if (params?.name === "review-crash") process.exit(7);
      showChoices(id);
      break;
    case "tool/call":
      send({ id, result: { content: [{ type: "text", text: "Review complete" }] } });
      break;
    case "ui/action":
      switch (params?.kind) {
        case "shortcut":
          showChoices(id);
          break;
        case "editor":
          if (params.key === "f8") {
            send({ id, result: { restore: true } });
          } else {
            send({ id, result: {
              draft: (params.draft ?? "").toUpperCase(),
              presentation: { lines: ["Draft formatted   F8 restore editor"] },
            } });
          }
          break;
        case "entry":
          send({ id, result: { presentation: {
            title: "Recorded choice", lines: [params.entry?.data?.choice ?? ""],
          } } });
          break;
        case "message": {
          const lines = params.message?.content.filter(block => block.type === "text").map(block => block.text ?? "");
          send({ id, result: { presentation: { title: "Review reply", lines } } });
          break;
        }
        case "toolCall":
          send({ id, result: { presentation: { title: "Checking review status" } } });
          break;
        case "toolResult":
          send({ id, result: { presentation: { title: "Review status", lines: ["Checklist complete"] } } });
          break;
        default:
          send({ id, result: {} });
      }
      break;
    default:
      send({ id, error: { code: -32601, message: `Unknown method ${method}` } });
  }
}
