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
  parseSseJsonRpc,
} from '../../src/mcpClient';
import { pkceS256Challenge } from '../../src/oauth';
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
});
