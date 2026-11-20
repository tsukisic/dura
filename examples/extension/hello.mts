import { createInterface } from "node:readline";

const revision = "v1";
const toolName = "migration_hello";
const commandName = "migration-hello";
const turnEnd = "turn_end";

const registration = {
  protocolVersion: 1,
  tools: [{
    name: toolName,
    description: "Greet someone by name.",
    parameters: {
      type: "object",
      properties: { name: { type: "string" } },
      required: ["name"],
      additionalProperties: false,
    },
  }],
  commands: [{ name: commandName, description: "Greet someone by name." }],
  events: [turnEnd],
  hooks: ["before_agent_start", "tool_call"],
  hookVersion: "greeting-v1",
};

type HostMessage = {
  id?: number;
  method: string;
  params?: {
    protocolVersion?: number;
    name?: string;
    args?: string;
    arguments?: { name?: unknown };
    type?: string;
    prompt?: string;
    activeTools?: string[];
  };
};

function greet(name: string): string {
  return `Hello, ${name.trim() || "world"}! (${revision})`;
}

function send(message: object): void {
  process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...message }) + "\n");
}

const input = createInterface({ input: process.stdin, crlfDelay: Infinity });
for await (const line of input) {
  const { id, method, params } = JSON.parse(line) as HostMessage;

  if (id === undefined) {
    if (method === "event" && params?.type === turnEnd) {
      console.error(`[migration-hello ${revision}] turn ended`);
    }
    continue;
  }

  switch (method) {
    case "initialize":
      if (params?.protocolVersion !== registration.protocolVersion) {
        send({ id, error: { code: -32602, message: "Expected extension protocol version 1" } });
      } else {
        send({ id, result: registration });
      }
      break;
    case "hook/before_agent_start": {
      const greeting = params?.prompt?.startsWith("greet:") && params?.activeTools?.includes(toolName);
      send({ id, result: greeting ? { activeTools: [toolName] } : {} });
      break;
    }
    case "hook/tool_call": {
      const name = params?.arguments?.name;
      const argumentsPatch = params?.name === toolName && typeof name === "string" ? { name: name.trim() || "world" } : undefined;
      send({ id, result: argumentsPatch ? { arguments: argumentsPatch } : {} });
      break;
    }
    case "tool/call": {
      const name = params?.arguments?.name;
      if (params?.name !== toolName || typeof name !== "string") {
        send({ id, error: { code: -32602, message: `Expected ${toolName} with a string name` } });
      } else {
        send({ id, result: { content: [{ type: "text", text: greet(name) }] } });
      }
      break;
    }
    case "command/run":
      if (params?.name !== commandName) {
        send({ id, error: { code: -32602, message: `Expected command ${commandName}` } });
      } else {
        send({ id, result: { text: greet(params.args ?? "") } });
      }
      break;
    default:
      send({ id, error: { code: -32601, message: `Unknown method ${method}` } });
  }
}
