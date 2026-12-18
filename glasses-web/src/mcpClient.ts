import { resolveUrl } from './buses';

export type NudgeKind = 'yes_go' | 'no_stop' | 'catch_up' | 'custom';

export type RosterEntry = {
  label: string;
  waiting: boolean;
  last_active_at?: string;
  metadata?: Record<string, unknown>;
};

export type BusMessage = {
  message_id: string;
  sequence: number;
  published_at: string;
  payload: unknown;
  publisher?: string | null;
  sender?: string | null;
  recipient?: string | null;
  delivery?: string;
};

export type StreamsResult = {
  status: string;
  streams: string[];
  next_after: string | null;
};

export type RosterResult = {
  status: string;
  stream: string;
  subscriptions: RosterEntry[];
  next_after: string | null;
};

export type SubscriptionCreated = {
  status: string;
  handle: string;
  stream: string;
  label: string;
};

export type ReceiveBatch = {
  status: string;
  batch_id?: string;
  ack_after_handling?: string;
  events?: BusMessage[];
  has_more?: boolean;
  wait?: { ended_by?: string };
};

export type PublishResult = {
  status: string;
  stream: string;
  message_id: string;
  sequence: number;
  published_at: string;
};

export class McpError extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly httpStatus?: number,
  ) {
    super(message);
  }
}

export function messageText(payload: unknown): string {
  if (typeof payload === 'string') return payload;
  if (payload && typeof payload === 'object') {
    for (const key of ['text', 'body', 'summary'] as const) {
      const value = (payload as Record<string, unknown>)[key];
      if (typeof value === 'string') return value;
    }
  }
  return JSON.stringify(payload, null, 2);
}

export function cleanRecipient(raw: string): string | null {
  const cleaned = raw.trim().replace(/^@+/, '').trim();
  return cleaned.length > 0 ? cleaned : null;
}

export function nudgeText(kind: NudgeKind, text?: string): string {
  switch (kind) {
    case 'yes_go':
      return 'YES / GO';
    case 'no_stop':
      return 'NO / STOP';
    case 'catch_up':
      return 'CATCH UP';
    case 'custom': {
      const trimmed = (text ?? '').trim();
      if (!trimmed) throw new McpError('invalid_arguments', 'Message text cannot be empty');
      return trimmed;
    }
  }
}

export function freshIdempotencyKey(prefix = 'glasses'): string {
  const bytes = new Uint8Array(12);
  crypto.getRandomValues(bytes);
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('');
  return `${prefix}-${hex}`;
}

export function parseSseJsonRpc(bodyText: string, expectedId: number): unknown {
  const blocks = bodyText.split(/\r?\n\r?\n/);
  let lastParsed: unknown = null;
  for (const block of blocks) {
    const dataLines = block
      .split(/\r?\n/)
      .filter((line) => line.startsWith('data:'))
      .map((line) => line.slice(5).trimStart());
    if (dataLines.length === 0) continue;
    const raw = dataLines.join('\n').trim();
    if (!raw || raw === '[DONE]') continue;
    try {
      const parsed = JSON.parse(raw) as { id?: number };
      lastParsed = parsed;
      if (parsed.id === expectedId) {
        return parsed;
      }
    } catch {
      // Ignore partial/comment frames.
    }
  }
  if (lastParsed !== null) return lastParsed;
  throw new McpError('protocol_failed', 'Empty SSE response from MCP server');
}

export function extractToolJson<T>(rpcResult: unknown): T {
  const res = rpcResult as {
    isError?: boolean;
    structuredContent?: unknown;
    content?: Array<{ type?: string; text?: string }>;
  };
  let value: unknown = res.structuredContent;
  if (value === undefined && Array.isArray(res.content)) {
    const textBlock = res.content.find((item) => item.type === 'text' && typeof item.text === 'string');
    if (textBlock?.text) {
      try {
        value = JSON.parse(textBlock.text);
      } catch {
        value = { message: textBlock.text };
      }
    }
  }
  if (res.isError) {
    const errObj = (value ?? {}) as { code?: string; message?: string };
    throw new McpError(
      errObj.code || 'tool_error',
      errObj.message || JSON.stringify(value ?? 'MCP tool error'),
    );
  }
  return value as T;
}

export class MinymatonMcpClient {
  private sessionId: string | null = null;
  private protocolVersion = '2026-07-28';
  private nextId = 1;
  private initialized = false;
  private initPromise: Promise<void> | null = null;

  constructor(
    private readonly mcpUrl: string,
    private getToken: () => string | null,
    private onUnauthorized?: () => Promise<string | null>,
  ) {}

  resetSession(): void {
    this.sessionId = null;
    this.initialized = false;
    this.initPromise = null;
  }

  private endpoint(): string {
    return resolveUrl(this.mcpUrl);
  }

  private async postJsonRpc(
    payload: Record<string, unknown>,
    options: {
      signal?: AbortSignal;
      keepalive?: boolean;
      expectReply?: boolean;
      allowRefresh?: boolean;
      tokenOverride?: string;
    } = {},
  ): Promise<unknown> {
    const expectReply = options.expectReply ?? true;
    const allowRefresh = options.allowRefresh ?? true;
    const token = options.tokenOverride ?? this.getToken();
    const headers: Record<string, string> = {
      'Content-Type': 'application/json',
      Accept: 'application/json, text/event-stream',
      'MCP-Protocol-Version': this.protocolVersion,
    };
    if (token) {
      headers.Authorization = `Bearer ${token}`;
    }
    if (this.sessionId) {
      headers['Mcp-Session-Id'] = this.sessionId;
    }

    const response = await fetch(this.endpoint(), {
      method: 'POST',
      headers,
      body: JSON.stringify(payload),
      signal: options.signal,
      keepalive: options.keepalive,
    });

    if (response.status === 401) {
      if (allowRefresh && this.onUnauthorized) {
        const refreshed = await this.onUnauthorized();
        if (refreshed) {
          this.resetSession();
          return this.postJsonRpc(payload, {
            ...options,
            allowRefresh: false,
            tokenOverride: refreshed,
          });
        }
      }
      throw new McpError('unauthorized', 'Authentication required (HTTP 401)', 401);
    }

    if (!response.ok) {
      const body = await response.text().catch(() => '');
      throw new McpError(
        'http_error',
        body ? `HTTP ${response.status}: ${body}` : `HTTP ${response.status}`,
        response.status,
      );
    }

    const sid = response.headers.get('Mcp-Session-Id') || response.headers.get('mcp-session-id');
    if (sid) {
      this.sessionId = sid;
    }

    if (!expectReply || response.status === 202 || response.status === 204) {
      return null;
    }

    const contentType = (response.headers.get('Content-Type') || '').toLowerCase();
    const text = await response.text();
    if (!text.trim()) return null;

    const rpc = contentType.includes('text/event-stream')
      ? parseSseJsonRpc(text, Number(payload.id))
      : (JSON.parse(text) as unknown);

    const typed = rpc as { result?: unknown; error?: { code?: number; message?: string } };
    if (typed.error) {
      throw new McpError(
        String(typed.error.code ?? 'rpc_error'),
        typed.error.message || 'JSON-RPC error',
      );
    }
    return typed.result;
  }

  async ensureInitialized(signal?: AbortSignal): Promise<void> {
    if (this.initialized) return;
    if (this.initPromise) return this.initPromise;
    this.initPromise = (async () => {
      const id = this.nextId++;
      const initResult = (await this.postJsonRpc(
        {
          jsonrpc: '2.0',
          id,
          method: 'initialize',
          params: {
            protocolVersion: this.protocolVersion,
            capabilities: {},
            clientInfo: { name: 'minymaton-glasses-web', version: '0.0.0' },
          },
        },
        { signal },
      )) as { protocolVersion?: string } | null;

      if (initResult?.protocolVersion) {
        this.protocolVersion = initResult.protocolVersion;
      }
      await this.postJsonRpc(
        {
          jsonrpc: '2.0',
          method: 'notifications/initialized',
        },
        { signal, expectReply: false },
      );
      this.initialized = true;
    })();
    try {
      await this.initPromise;
    } finally {
      this.initPromise = null;
    }
  }

  async callTool<T>(
    name: string,
    args: Record<string, unknown>,
    options: { signal?: AbortSignal; keepalive?: boolean } = {},
  ): Promise<T> {
    await this.ensureInitialized(options.signal);
    const id = this.nextId++;
    try {
      const result = await this.postJsonRpc(
        {
          jsonrpc: '2.0',
          id,
          method: 'tools/call',
          params: { name, arguments: args },
        },
        options,
      );
      return extractToolJson<T>(result);
    } catch (err) {
      if (err instanceof McpError && err.httpStatus === 404 && this.sessionId) {
        this.resetSession();
        await this.ensureInitialized(options.signal);
        const retryId = this.nextId++;
        const result = await this.postJsonRpc(
          {
            jsonrpc: '2.0',
            id: retryId,
            method: 'tools/call',
            params: { name, arguments: args },
          },
          options,
        );
        return extractToolJson<T>(result);
      }
      throw err;
    }
  }

  listStreams(after?: string | null, limit = 50, signal?: AbortSignal): Promise<StreamsResult> {
    const args: Record<string, unknown> = { action: 'list', limit };
    if (after) args.after = after;
    return this.callTool<StreamsResult>('stream', args, { signal });
  }

  listRoster(stream: string, after?: string | null, limit = 100, signal?: AbortSignal): Promise<RosterResult> {
    const args: Record<string, unknown> = { action: 'list', stream, limit };
    if (after) args.after = after;
    return this.callTool<RosterResult>('subscription', args, { signal });
  }

  createSubscription(
    stream: string,
    options: { startAt?: 'earliest' | 'latest'; label?: string; signal?: AbortSignal } = {},
  ): Promise<SubscriptionCreated> {
    const args: Record<string, unknown> = {
      action: 'create',
      stream,
      start_at: options.startAt ?? 'latest',
      metadata: {
        harness: 'meta-ray-ban-display',
        client: 'minymaton-glasses-web',
      },
    };
    if (options.label) args.label = options.label;
    return this.callTool<SubscriptionCreated>('subscription', args, { signal: options.signal });
  }

  async joinSubscription(
    stream: string,
    label = 'glasses',
    options: { startAt?: 'earliest' | 'latest'; signal?: AbortSignal } = {},
  ): Promise<SubscriptionCreated> {
    try {
      return await this.createSubscription(stream, { ...options, label });
    } catch (err) {
      if (err instanceof McpError && err.code === 'subscription_exists' && label) {
        return this.callTool<SubscriptionCreated>(
          'subscription',
          {
            action: 'recover',
            stream,
            label,
            metadata: {
              harness: 'meta-ray-ban-display',
              client: 'minymaton-glasses-web',
            },
          },
          { signal: options.signal },
        );
      }
      throw err;
    }
  }

  deleteSubscription(
    stream: string,
    label: string,
    options: { keepalive?: boolean } = {},
  ): Promise<{ status: string }> {
    return this.callTool<{ status: string }>(
      'subscription',
      { action: 'delete', stream, label },
      { keepalive: options.keepalive },
    );
  }

  receive(
    handle: string,
    options: {
      wait?: boolean;
      maxEvents?: number;
      maxBytes?: number;
      ack?: string;
      signal?: AbortSignal;
    } = {},
  ): Promise<ReceiveBatch> {
    const args: Record<string, unknown> = { handle };
    if (options.maxEvents !== undefined) args.max_events = options.maxEvents;
    if (options.maxBytes !== undefined) args.max_bytes = options.maxBytes;
    if (options.wait !== undefined) args.wait = options.wait;
    if (options.ack) args.ack = options.ack;
    return this.callTool<ReceiveBatch>('receive', args, { signal: options.signal });
  }

  publish(
    stream: string,
    options: {
      from?: string;
      to?: string | null;
      payload: Record<string, unknown>;
      ack?: string;
      idempotencyKey?: string;
      signal?: AbortSignal;
    },
  ): Promise<PublishResult> {
    const args: Record<string, unknown> = {
      stream,
      idempotency_key: options.idempotencyKey ?? freshIdempotencyKey('glasses'),
      payload: options.payload,
    };
    if (options.from) args.from = options.from;
    const recipient = options.to ? cleanRecipient(options.to) : null;
    if (recipient) args.to = recipient;
    if (options.ack) args.ack = options.ack;
    return this.callTool<PublishResult>('publish', args, { signal: options.signal });
  }

  async syncStreamHistory(
    stream: string,
    options: {
      maxRetained?: number;
      signal?: AbortSignal;
      onBatch?: (newestDesc: BusMessage[], hasMore: boolean, totalSeen: number) => void;
    } = {},
  ): Promise<BusMessage[]> {
    const maxRetained = options.maxRetained ?? 500;
    const temp = await this.createSubscription(stream, {
      startAt: 'earliest',
      signal: options.signal,
    });
    let retained: BusMessage[] = [];
    let pendingAck: string | undefined;
    let batches = 0;
    let totalSeen = 0;
    try {
      while (!options.signal?.aborted) {
        const batch = await this.receive(temp.handle, {
          wait: false,
          maxEvents: 200,
          maxBytes: 16384,
          ack: pendingAck,
          signal: options.signal,
        });
        pendingAck = batch.ack_after_handling;
        if (batch.events && batch.events.length > 0) {
          batches += 1;
          totalSeen += batch.events.length;
          retained = sortMessagesDesc([...batch.events, ...retained]).slice(0, maxRetained);
          if (batches === 1 || batches % 10 === 0 || !batch.has_more) {
            options.onBatch?.(retained, Boolean(batch.has_more), totalSeen);
          }
        }
        if (!batch.has_more) break;
      }
      if (pendingAck && !options.signal?.aborted) {
        await this.receive(temp.handle, {
          maxEvents: 0,
          ack: pendingAck,
          signal: options.signal,
        });
      }
    } finally {
      await this.deleteSubscription(stream, temp.label, { keepalive: true }).catch(() => {});
    }
    return retained;
  }

  async replayRecent(
    stream: string,
    maxMessages = 25,
    signal?: AbortSignal,
  ): Promise<BusMessage[]> {
    const all = await this.syncStreamHistory(stream, { signal });
    return all.slice(0, maxMessages);
  }
}

export function sortMessagesDesc(items: BusMessage[]): BusMessage[] {
  const byId = new Map<string, BusMessage>();
  for (const item of items) {
    byId.set(item.message_id, item);
  }
  return Array.from(byId.values()).sort((a, b) => b.sequence - a.sequence);
}

export function paginateMessages(
  sortedDesc: BusMessage[],
  before?: number | null,
  limit = 25,
): { items: BusMessage[]; nextBefore: number | null } {
  const filtered =
    before !== null && before !== undefined
      ? sortedDesc.filter((m) => m.sequence < before)
      : sortedDesc;
  const items = filtered.slice(0, limit);
  const hasOlder = filtered.length > items.length;
  const nextBefore = hasOlder && items.length > 0 ? items[items.length - 1].sequence : null;
  return { items, nextBefore };
}
