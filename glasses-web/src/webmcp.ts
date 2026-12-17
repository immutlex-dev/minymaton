import { NudgeKind } from './mcpClient';

export type ModelContextTool = {
  name: string;
  description: string;
  inputSchema: Record<string, unknown>;
  execute: (
    args: Record<string, unknown>,
    context?: { signal?: AbortSignal },
  ) => Promise<unknown> | unknown;
};

export type ModelContextApi = {
  registerTool: (tool: ModelContextTool, options?: { signal?: AbortSignal }) => void;
};

declare global {
  interface Document {
    modelContext?: ModelContextApi;
  }
}

export type WebMcpActions = {
  listBuses: () => Promise<unknown>;
  switchBus: (busId: string) => Promise<unknown>;
  listStreams: () => Promise<unknown>;
  selectStream: (stream: string) => Promise<unknown>;
  getRoster: (stream?: string) => Promise<unknown>;
  readMessages: (limit?: number) => Promise<unknown>;
  sendNudge: (kind: NudgeKind, text?: string, to?: string) => Promise<unknown>;
};

export function buildWebMcpTools(actions: WebMcpActions): ModelContextTool[] {
  return [
    {
      name: 'list_buses',
      description: 'List available Minymaton buses (default and custom) and their auth status.',
      inputSchema: { type: 'object', properties: {} },
      execute: () => actions.listBuses(),
    },
    {
      name: 'switch_bus',
      description: 'Switch the active Minymaton bus and load its streams.',
      inputSchema: {
        type: 'object',
        properties: {
          bus_id: {
            type: 'string',
            description: 'Bus identifier: default or a custom bus id.',
          },
        },
        required: ['bus_id'],
      },
      execute: (args) => actions.switchBus(String(args.bus_id ?? '')),
    },
    {
      name: 'list_streams',
      description: 'List Minymaton streams on the currently active bus.',
      inputSchema: { type: 'object', properties: {} },
      execute: () => actions.listStreams(),
    },
    {
      name: 'select_stream',
      description: 'Open a Minymaton stream, join it, and load recent messages and roster.',
      inputSchema: {
        type: 'object',
        properties: {
          stream: { type: 'string', description: 'Exact stream name, e.g. aiworkcell or agents.' },
        },
        required: ['stream'],
      },
      execute: (args) => actions.selectStream(String(args.stream ?? '')),
    },
    {
      name: 'get_roster',
      description: 'List subscribers and waiting status on the active (or named) Minymaton stream.',
      inputSchema: {
        type: 'object',
        properties: {
          stream: { type: 'string', description: 'Optional stream name; defaults to active stream.' },
        },
      },
      execute: (args) =>
        actions.getRoster(typeof args.stream === 'string' && args.stream.trim() ? args.stream : undefined),
    },
    {
      name: 'read_messages',
      description: 'Read the latest messages displayed in the active Minymaton stream.',
      inputSchema: {
        type: 'object',
        properties: {
          limit: { type: 'integer', minimum: 1, maximum: 30, description: 'Number of recent messages to return.' },
        },
      },
      execute: (args) =>
        actions.readMessages(typeof args.limit === 'number' ? args.limit : undefined),
    },
    {
      name: 'send_nudge',
      description: 'Send a quick decision (yes_go, no_stop, catch_up) or custom message to the active Minymaton stream.',
      inputSchema: {
        type: 'object',
        properties: {
          kind: {
            type: 'string',
            enum: ['yes_go', 'no_stop', 'catch_up', 'custom'],
            description: 'Quick decision kind or custom message.',
          },
          text: { type: 'string', description: 'Message text when kind is custom.' },
          to: { type: 'string', description: 'Optional @recipient subscriber label.' },
        },
        required: ['kind'],
      },
      execute: (args) =>
        actions.sendNudge(
          (args.kind as NudgeKind) || 'custom',
          typeof args.text === 'string' ? args.text : undefined,
          typeof args.to === 'string' ? args.to : undefined,
        ),
    },
  ];
}

export function registerWebMcpTools(actions: WebMcpActions): () => void {
  const ctx = document.modelContext;
  if (!ctx || typeof ctx.registerTool !== 'function') {
    return () => {};
  }
  const controller = new AbortController();
  const tools = buildWebMcpTools(actions);
  for (const tool of tools) {
    ctx.registerTool(tool, { signal: controller.signal });
  }
  return () => controller.abort();
}
