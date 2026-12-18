import { expect, test } from '@playwright/test';
import { ChildProcess, spawn } from 'node:child_process';
import fs from 'node:fs';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';

const MINYMATON_SERVER = process.env.MINYMATON_SERVER ?? 'minymaton-server';
const VAULT_SERVER =
  process.env.MINYMATON_GLASSES_VAULT ??
  path.resolve(import.meta.dirname, '../../../target/debug/minymaton-glasses-vault');
const DIST_DIR = path.resolve(import.meta.dirname, '../../dist');
const TEST_TOKEN = 'e2e_test_bearer_token_0123456789abcdef0123456789';
const EXPIRED_OAUTH_TOKEN = 'e2e_expired_oauth_access_token';

type RunningFixture = {
  baseUrl: string;
  close: () => Promise<void>;
};

async function freePort(): Promise<number> {
  const probe = http.createServer();
  await new Promise<void>((resolve) => probe.listen(0, '127.0.0.1', resolve));
  const port = (probe.address() as { port: number }).port;
  await new Promise<void>((resolve) => probe.close(() => resolve()));
  return port;
}

async function waitListening(proc: ChildProcess, label: string): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    let out = '';
    const onData = (chunk: Buffer) => {
      out += chunk.toString();
      if (out.includes('listening on ')) {
        proc.stdout?.off('data', onData);
        resolve();
      }
    };
    proc.stdout?.on('data', onData);
    proc.stderr?.on('data', (chunk) => {
      out += chunk.toString();
    });
    proc.once('exit', (code) => reject(new Error(`${label} exited ${code}: ${out}`)));
  });
}

async function startFixture(): Promise<RunningFixture> {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'miny-glasses-e2e-'));
  const dbPath = path.join(tmpDir, 'minymaton.sqlite3');
  const tokenFile = path.join(tmpDir, 'tokens.tsv');
  const vaultDir = path.join(tmpDir, 'vault');
  fs.writeFileSync(tokenFile, `glasses-e2e\t${TEST_TOKEN}\n`);

  const minyPort = await freePort();
  const vaultPort = await freePort();

  const minyProc = spawn(
    MINYMATON_SERVER,
    ['--listen', `127.0.0.1:${minyPort}`, '--db', dbPath, '--bearer-token-file', tokenFile],
    { stdio: ['ignore', 'pipe', 'pipe'] },
  );
  const vaultProc = spawn(
    VAULT_SERVER,
    ['--listen', `127.0.0.1:${vaultPort}`, '--state-dir', vaultDir],
    { stdio: ['ignore', 'pipe', 'pipe'] },
  );

  await Promise.all([
    waitListening(minyProc, 'minymaton-server'),
    waitListening(vaultProc, 'minymaton-glasses-vault'),
  ]);

  const webServer = http.createServer((req, res) => {
    const urlPath = (req.url || '/').split('?')[0];
    if (urlPath === '/minymaton/oauth/token' && req.method === 'POST') {
      let raw = '';
      req.on('data', (chunk) => {
        raw += chunk.toString();
      });
      req.on('end', () => {
        const params = new URLSearchParams(raw);
        const rt = params.get('refresh_token');
        if (rt !== 'rt_initial_1') {
          res.writeHead(400, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'invalid_grant' }));
          return;
        }
        res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
        res.end(
          JSON.stringify({
            access_token: TEST_TOKEN,
            refresh_token: 'rt_rotated_2',
            token_type: 'Bearer',
            expires_in: 300,
          }),
        );
      });
      return;
    }

    if (urlPath === '/minymaton/mcp') {
      if (req.headers.authorization === `Bearer ${EXPIRED_OAUTH_TOKEN}`) {
        res.writeHead(401, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'invalid_token' }));
        return;
      }
      const proxy = http.request(
        {
          hostname: '127.0.0.1',
          port: minyPort,
          path: '/mcp',
          method: req.method,
          headers: { ...req.headers, host: `127.0.0.1:${minyPort}` },
        },
        (upstream) => {
          res.writeHead(upstream.statusCode || 502, upstream.headers);
          upstream.pipe(res);
        },
      );
      proxy.on('error', (err) => {
        res.statusCode = 502;
        res.end(String(err));
      });
      req.pipe(proxy);
      return;
    }

    if (urlPath.startsWith('/minymaton-glasses/api/')) {
      const stripped = req.url!.replace(/^\/minymaton-glasses/, '');
      const proxy = http.request(
        {
          hostname: '127.0.0.1',
          port: vaultPort,
          path: stripped,
          method: req.method,
          headers: { ...req.headers, host: `127.0.0.1:${vaultPort}` },
        },
        (upstream) => {
          res.writeHead(upstream.statusCode || 502, upstream.headers);
          upstream.pipe(res);
        },
      );
      proxy.on('error', (err) => {
        res.statusCode = 502;
        res.end(String(err));
      });
      req.pipe(proxy);
      return;
    }

    let rel = 'index.html';
    if (urlPath.startsWith('/minymaton-glasses/assets/')) {
      rel = urlPath.replace(/^\/minymaton-glasses\//, '');
    } else if (!urlPath.startsWith('/minymaton-glasses')) {
      res.statusCode = 404;
      res.end('Not found');
      return;
    }

    const filePath = path.join(DIST_DIR, rel);
    if (!filePath.startsWith(DIST_DIR) || !fs.existsSync(filePath)) {
      res.statusCode = 404;
      res.end('Not found');
      return;
    }
    const ext = path.extname(filePath);
    const mime =
      ext === '.html'
        ? 'text/html; charset=utf-8'
        : ext === '.js'
          ? 'application/javascript; charset=utf-8'
          : ext === '.css'
            ? 'text/css; charset=utf-8'
            : 'application/octet-stream';
    res.writeHead(200, { 'Content-Type': mime });
    fs.createReadStream(filePath).pipe(res);
  });

  await new Promise<void>((resolve) => webServer.listen(0, '127.0.0.1', resolve));
  const webPort = (webServer.address() as { port: number }).port;

  return {
    baseUrl: `http://127.0.0.1:${webPort}/minymaton-glasses`,
    close: async () => {
      webServer.closeAllConnections?.();
      await new Promise<void>((resolve) => webServer.close(() => resolve()));
      minyProc.kill('SIGTERM');
      vaultProc.kill('SIGTERM');
      fs.rmSync(tmpDir, { recursive: true, force: true });
    },
  };
}

test('600x600 persistent slot survives cleared storage + Neural Band + WebMCP', async ({ browser }) => {
  const fixture = await startFixture();
  try {
    // 1. Phone context sets token and creates a persistent /k/<key>/ URL.
    const phoneContext = await browser.newContext({ viewport: { width: 600, height: 600 } });
    const phonePage = await phoneContext.newPage();
    await phonePage.goto(`${fixture.baseUrl}/#bus=default&token=${TEST_TOKEN}`);
    await expect(phonePage.getByRole('button', { name: /#agents/i })).toBeVisible();
    await phonePage.getByRole('button', { name: 'Switch Bus' }).click();
    await phonePage.getByRole('button', { name: 'Create Persistent Glasses URL' }).click();
    await expect.poll(() => new URL(phonePage.url()).pathname).toMatch(/\/minymaton-glasses\/k\/[A-Za-z0-9_-]+\/$/);
    const persistentUrl = phonePage.url();
    await phoneContext.close();

    // 2. Fresh incognito glasses context (zero localStorage/cookies) opens the saved URL directly.
    const glassesContext = await browser.newContext({ viewport: { width: 600, height: 600 } });
    const page = await glassesContext.newPage();
    await page.addInitScript(() => {
      const tools = new Map<string, { execute: (args: Record<string, unknown>) => Promise<unknown> }>();
      (window as unknown as { __webMcpTools: typeof tools }).__webMcpTools = tools;
      Object.defineProperty(document, 'modelContext', {
        configurable: true,
        value: {
          registerTool(tool: { name: string; execute: (args: Record<string, unknown>) => Promise<unknown> }) {
            tools.set(tool.name, tool);
          },
        },
      });
    });

    await page.goto(persistentUrl);
    const agentsBtn = page.getByRole('button', { name: /#agents/i });
    await expect(agentsBtn).toBeVisible();

    for (let i = 0; i < 6; i += 1) {
      await page.keyboard.press('ArrowDown');
      const isFocused = await agentsBtn.evaluate((el) => document.activeElement === el);
      if (isFocused) break;
    }
    await expect(agentsBtn).toBeFocused();
    await page.keyboard.press('Enter');

    await expect(page.getByText('@glasses · WAIT')).toBeVisible();

    const goBtn = page.getByRole('button', { name: 'YES / GO' });
    await goBtn.focus();
    await page.keyboard.press('Enter');
    await expect(page.getByText('YES / GO', { exact: false }).nth(1)).toBeVisible();

    const webMcpResult = await page.evaluate(async () => {
      const tools = (
        window as unknown as {
          __webMcpTools: Map<string, { execute: (args: Record<string, unknown>) => Promise<unknown> }>;
        }
      ).__webMcpTools;
      const names = Array.from(tools.keys());
      const pub = await tools.get('send_nudge')!.execute({ kind: 'custom', text: 'hello from webmcp' });
      const msgs = await tools.get('read_messages')!.execute({ limit: 5 });
      return { names, pub, msgs };
    });

    expect(webMcpResult.names).toEqual([
      'list_buses',
      'switch_bus',
      'list_streams',
      'select_stream',
      'get_roster',
      'read_messages',
      'send_nudge',
    ]);
    await expect(page.getByText('hello from webmcp')).toBeVisible();

    // Publish 28 messages so cursor pagination kicks in (25 per page), then test Replay + Load older + fixed topbar scroll down/up.
    await page.evaluate(async () => {
      const tools = (
        window as unknown as {
          __webMcpTools: Map<string, { execute: (args: Record<string, unknown>) => Promise<unknown> }>;
        }
      ).__webMcpTools;
      for (let i = 1; i <= 28; i += 1) {
        const text = i === 28 ? Array.from({ length: 14 }, (_, l) => `hist-28-line-${l + 1}`).join('\n') : `hist-msg-${i}`;
        await tools.get('send_nudge')!.execute({ kind: 'custom', text });
      }
    });
    await page.getByRole('button', { name: 'Replay' }).click();
    await expect(page.getByText('hist-28-line-1')).toBeVisible();
    const loadOlderBtn = page.getByRole('button', { name: /Load older \(before #/i });
    await expect(loadOlderBtn).toBeVisible();
    await expect(page.getByText('hist-msg-1', { exact: true })).toHaveCount(0);

    await page.setViewportSize({ width: 380, height: 380 });
    const docOverflow = await page.evaluate(() => document.documentElement.scrollHeight - window.innerHeight);
    expect(docOverflow).toBeGreaterThan(200);

    await page.getByRole('button', { name: 'Scroll down' }).click();
    const scrollYAfterBtn = await page.evaluate(() => window.scrollY);
    expect(scrollYAfterBtn).toBeGreaterThan(100);

    // Fixed topbar must remain pinned on screen (never scrolled up off view).
    const topbarTop = await page.locator('.topbar').evaluate((el) => el.getBoundingClientRect().top);
    expect(topbarTop).toBeGreaterThanOrEqual(0);
    expect(topbarTop).toBeLessThanOrEqual(12);

    // Scroll back up to top using ▲ button.
    await page.getByRole('button', { name: 'Scroll up' }).click();
    const scrollYAfterUp = await page.evaluate(() => window.scrollY);
    expect(scrollYAfterUp).toBeLessThan(scrollYAfterBtn);

    // Neural Band ArrowDown scrolls into messages and Load older brings in older cursor page.
    await page.getByRole('button', { name: 'SEND' }).focus();
    for (let i = 0; i < 12; i += 1) {
      await page.keyboard.press('ArrowDown');
    }
    expect(await page.evaluate(() => window.scrollY)).toBeGreaterThan(0);

    await loadOlderBtn.click();
    await expect(page.getByText('hist-msg-1', { exact: true })).toBeVisible();
    await expect(loadOlderBtn).toHaveCount(0);

    await glassesContext.close();
  } finally {
    await fixture.close();
  }
});


test('persistent /k/<key>/ slot silently refreshes expired OAuth token and persists rotated refresh token', async ({ browser }) => {
  const fixture = await startFixture();
  try {
    const createResp = await fetch(`${fixture.baseUrl}/api/slots`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        state: {
          activeBusId: 'default',
          customBuses: [],
          credentials: {
            default: {
              oauth: {
                clientId: 'e2e_client',
                tokenEndpoint: `${fixture.baseUrl.replace(/\/minymaton-glasses$/, '')}/minymaton/oauth/token`,
                resource: `${fixture.baseUrl.replace(/\/minymaton-glasses$/, '')}/minymaton/mcp`,
                accessToken: EXPIRED_OAUTH_TOKEN,
                refreshToken: 'rt_initial_1',
                expiresAtMs: Date.now() - 60_000,
              },
            },
          },
          oauthClients: {},
        },
      }),
    });
    expect(createResp.status).toBe(201);
    const { key } = (await createResp.json()) as { key: string };
    const slotUrl = `${fixture.baseUrl}/k/${key}/`;

    const ctx1 = await browser.newContext({ viewport: { width: 600, height: 600 } });
    const page1 = await ctx1.newPage();
    await page1.goto(slotUrl);
    await expect(page1.getByRole('button', { name: /#agents/i })).toBeVisible();
    await ctx1.close();

    // Verify rotated refresh token + fresh access token were persisted in the vault slot.
    const slotResp = await fetch(`${fixture.baseUrl}/api/slots/${key}`);
    expect(slotResp.status).toBe(200);
    const slotJson = (await slotResp.json()) as {
      state: { credentials: { default?: { oauth?: { accessToken?: string; refreshToken?: string } } } };
    };
    expect(slotJson.state.credentials.default?.oauth?.accessToken).toBe(TEST_TOKEN);
    expect(slotJson.state.credentials.default?.oauth?.refreshToken).toBe('rt_rotated_2');

    // Reopening the same /k/<key>/ URL in another fresh context stays authenticated without re-auth.
    const ctx2 = await browser.newContext({ viewport: { width: 600, height: 600 } });
    const page2 = await ctx2.newPage();
    await page2.goto(slotUrl);
    await expect(page2.getByRole('button', { name: /#agents/i })).toBeVisible();
    await ctx2.close();
  } finally {
    await fixture.close();
  }
});
