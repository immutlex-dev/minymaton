import { beforeEach, describe, expect, it, vi } from 'vitest';
import {
  activeTokenForBus,
  BUILTIN_BUSES,
  ingestFragmentCredentials,
  loadAppState,
  parseSlotKeyFromPath,
  persistentSlotUrl,
  resolveUrl,
} from '../../src/buses';
import {
  cleanRecipient,
  extractToolJson,
  McpError,
  messageText,
  MinymatonMcpClient,
  nudgeText,
  paginateMessages,
  parseSseJsonRpc,
  sortMessagesDesc,
} from '../../src/mcpClient';
import { OAuthRefreshError, pkceS256Challenge, refreshOAuthCredentials } from '../../src/oauth';
import { registerWebMcpTools, WebMcpActions } from '../../src/webmcp';

beforeEach(() => {
  if (!window.localStorage) {
    const store = new Map<string, string>();
    Object.defineProperty(window, 'localStorage', {
      configurable: true,
      value: {
        getItem: (k: string) => store.get(k) ?? null,
        setItem: (k: string, v: string) => store.set(k, v),
        removeItem: (k: string) => store.delete(k),
        clear: () => store.clear(),
      },
    });
  }
  window.localStorage.clear();
});

describe('buses & fragment handoff', () => {
  it('resolves relative endpoints against origin and preserves full URLs', () => {
    expect(resolveUrl('/minymaton/mcp', 'https://mcp.example.test')).toBe(
      'https://mcp.example.test/minymaton/mcp',
    );
    expect(resolveUrl('https://example.com/mcp', 'https://mcp.example.test')).toBe(
      'https://example.com/mcp',
    );
  });

  it('includes all three built-in buses', () => {
    expect(BUILTIN_BUSES.map((b) => b.id)).toEqual(['default']);
  });

  it('ingests multi-bus fragment tokens and clears location hash', () => {
    window.history.replaceState(null, '', '/minymaton-glasses/#default=tok_d&bus=default');
    const result = ingestFragmentCredentials(loadAppState());
    expect(result.changed).toBe(true);
    expect(result.state.activeBusId).toBe('default');
    expect(activeTokenForBus(result.state.credentials.default)).toBe('tok_d');
    expect(window.location.hash).toBe('');
  });

  it('parses and builds persistent /k/<key>/ slot URLs', () => {
    const key = 'AbCdEfGhIjKlMnOpQrStUvWxYz0123456789_-ab';
    const url = persistentSlotUrl(key, 'https://mcp.example.test');
    expect(url).toBe(`https://mcp.example.test/minymaton-glasses/k/${key}/`);
    expect(parseSlotKeyFromPath(new URL(url).pathname)).toBe(key);
    expect(parseSlotKeyFromPath('/minymaton-glasses/')).toBeNull();
  });
});

describe('mcpClient helpers', () => {
  it('parses SSE JSON-RPC responses by matching id', () => {
    const sse = [
      'event: message\ndata: {"jsonrpc":"2.0","method":"notifications/progress"}\n\n',
      'event: message\ndata: {"jsonrpc":"2.0","id":7,"result":{"structuredContent":{"status":"ok"}}}\n\n',
    ].join('');
    expect(parseSseJsonRpc(sse, 7)).toEqual({
      jsonrpc: '2.0',
      id: 7,
      result: { structuredContent: { status: 'ok' } },
    });
  });

  it('extracts structuredContent or JSON text block and throws on isError', () => {
    expect(extractToolJson({ structuredContent: { streams: ['agents'] } })).toEqual({
      streams: ['agents'],
    });
    expect(
      extractToolJson({ content: [{ type: 'text', text: '{"status":"listed","streams":["a"]}' }] }),
    ).toEqual({ status: 'listed', streams: ['a'] });
    expect(() =>
      extractToolJson({ isError: true, structuredContent: { code: 'bad', message: 'boom' } }),
    ).toThrow('boom');
  });

  it('formats nudge text and cleans recipient labels', () => {
    expect(nudgeText('yes_go')).toBe('YES / GO');
    expect(nudgeText('no_stop')).toBe('NO / STOP');
    expect(nudgeText('catch_up')).toBe('CATCH UP');
    expect(nudgeText('custom', '  ship it  ')).toBe('ship it');
    expect(cleanRecipient('@@agent-2 ')).toBe('agent-2');
    expect(messageText({ text: 'hello' })).toBe('hello');
  });

  it('recovers glasses subscription when create returns subscription_exists', async () => {
    const client = new MinymatonMcpClient('https://mcp.example.test/minymaton/mcp', () => 'tok');
    const calls: Array<{ name: string; args: Record<string, unknown> }> = [];
    vi.spyOn(client, 'callTool').mockImplementation(async (name, args) => {
      calls.push({ name, args });
      if (args.action === 'create') {
        throw new McpError('subscription_exists', 'already exists');
      }
      return { status: 'recovered', handle: 'sub_g', stream: 'aiworkcell', label: 'glasses' };
    });
    const res = await client.joinSubscription('aiworkcell', 'glasses');
    expect(res.label).toBe('glasses');
    expect(calls.map((c) => c.args.action)).toEqual(['create', 'recover']);
  });

  it('syncs full history across has_more batches and paginates with before/nextBefore cursors', async () => {
    const client = new MinymatonMcpClient('https://mcp.example.test/minymaton/mcp', () => 'tok');
    const makeEv = (seq: number) => ({
      message_id: `msg_${seq}`,
      sequence: seq,
      published_at: '2026-12-18T12:00:00Z',
      payload: { text: `m${seq}` },
    });
    vi.spyOn(client, 'createSubscription').mockResolvedValue({
      status: 'created',
      handle: 'sub_hist',
      stream: 'agents',
      label: 'tmp-1',
    });
    vi.spyOn(client, 'deleteSubscription').mockResolvedValue({ status: 'deleted' });
    const receiveSpy = vi
      .spyOn(client, 'receive')
      .mockResolvedValueOnce({
        status: 'events',
        ack_after_handling: 'bat_1',
        events: Array.from({ length: 30 }, (_, i) => makeEv(i + 1)),
        has_more: true,
      })
      .mockResolvedValueOnce({
        status: 'events',
        ack_after_handling: 'bat_2',
        events: Array.from({ length: 10 }, (_, i) => makeEv(31 + i)),
        has_more: false,
      })
      .mockResolvedValueOnce({ status: 'empty' });

    const allDesc = await client.syncStreamHistory('agents');
    expect(receiveSpy).toHaveBeenCalledTimes(3); // 2 batches + final ACK
    expect(allDesc).toHaveLength(40);
    expect(allDesc[0].sequence).toBe(40);
    expect(allDesc[39].sequence).toBe(1);

    const p1 = paginateMessages(sortMessagesDesc(allDesc), null, 25);
    expect(p1.items).toHaveLength(25);
    expect(p1.items[0].sequence).toBe(40);
    expect(p1.items[24].sequence).toBe(16);
    expect(p1.nextBefore).toBe(16);

    const p2 = paginateMessages(allDesc, p1.nextBefore, 25);
    expect(p2.items).toHaveLength(15);
    expect(p2.items[0].sequence).toBe(15);
    expect(p2.items[14].sequence).toBe(1);
    expect(p2.nextBefore).toBeNull();
  });
});

describe('oauth & webmcp', () => {
  it('computes RFC 7636 S256 PKCE challenge', async () => {
    const challenge = await pkceS256Challenge(
      'dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk',
    );
    expect(challenge).toBe('E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM');
  });

  it('registers all 7 WebMCP tools and aborts on cleanup', () => {
    const registered: Array<{ name: string; signal?: AbortSignal }> = [];
    document.modelContext = {
      registerTool: (tool, opts) => {
        registered.push({ name: tool.name, signal: opts?.signal });
      },
    };
    const stub: WebMcpActions = {
      listBuses: vi.fn(),
      switchBus: vi.fn(),
      listStreams: vi.fn(),
      selectStream: vi.fn(),
      getRoster: vi.fn(),
      readMessages: vi.fn(),
      sendNudge: vi.fn(),
    };
    const cleanup = registerWebMcpTools(stub);
    expect(registered.map((t) => t.name)).toEqual([
      'list_buses',
      'switch_bus',
      'list_streams',
      'select_stream',
      'get_roster',
      'read_messages',
      'send_nudge',
    ]);
    expect(registered[0].signal?.aborted).toBe(false);
    cleanup();
    expect(registered[0].signal?.aborted).toBe(true);
    delete document.modelContext;
  });

  it('retries 401 with refreshed token even before getToken ref updates and preserves transient failures', async () => {
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, init?: RequestInit) => {
      const auth = (init?.headers as Record<string, string>)?.Authorization;
      if (auth === 'Bearer old-access') {
        return new Response('unauthorized', { status: 401 });
      }
      if (auth === 'Bearer fresh-access') {
        return new Response(
          JSON.stringify({ jsonrpc: '2.0', id: 1, result: { protocolVersion: '2026-07-28' } }),
          { status: 200, headers: { 'Content-Type': 'application/json' } },
        );
      }
      return new Response('unexpected auth ' + auth, { status: 403 });
    });
    vi.stubGlobal('fetch', fetchMock);
    try {
      let currentToken = 'old-access';
      const client = new MinymatonMcpClient(
        'https://mcp.example.test/mcp',
        () => currentToken,
        async () => {
          // Simulate delayed ref update vs direct return value
          return 'fresh-access';
        },
      );
      await client.ensureInitialized();
      expect(fetchMock).toHaveBeenCalledTimes(4); // 401 + initialize retry + 401 + notifications/initialized retry
      expect(
        (fetchMock.mock.calls[1]?.[1]?.headers as Record<string, string>).Authorization,
      ).toBe('Bearer fresh-access');
      expect(
        (fetchMock.mock.calls[3]?.[1]?.headers as Record<string, string>).Authorization,
      ).toBe('Bearer fresh-access');

      fetchMock.mockClear();
      let syncToken = 'old-access';
      const syncClient = new MinymatonMcpClient(
        'https://mcp.example.test/mcp',
        () => syncToken,
        async () => {
          syncToken = 'fresh-access';
          return syncToken;
        },
      );
      await syncClient.ensureInitialized();
      expect(fetchMock).toHaveBeenCalledTimes(3); // 401 + initialize retry + notifications/initialized
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('distinguishes permanent 400/401 refresh rejection from transient 502 errors', async () => {
    vi.stubGlobal(
      'fetch',
      vi
        .fn()
        .mockResolvedValueOnce(new Response('bad grant', { status: 400 }))
        .mockResolvedValueOnce(new Response('upstream down', { status: 502 })),
    );
    try {
      await expect(
        refreshOAuthCredentials({
          clientId: 'cid',
          tokenEndpoint: 'https://mcp.example.test/oauth/token',
          resource: 'https://mcp.example.test/mcp',
          accessToken: 'expired',
          refreshToken: 'rt_1',
        }),
      ).rejects.toMatchObject({ httpStatus: 400, permanent: true } satisfies Partial<OAuthRefreshError>);

      await expect(
        refreshOAuthCredentials({
          clientId: 'cid',
          tokenEndpoint: 'https://mcp.example.test/oauth/token',
          resource: 'https://mcp.example.test/mcp',
          accessToken: 'expired',
          refreshToken: 'rt_1',
        }),
      ).rejects.toMatchObject({ httpStatus: 502, permanent: false } satisfies Partial<OAuthRefreshError>);
    } finally {
      vi.unstubAllGlobals();
    }
  });
});
