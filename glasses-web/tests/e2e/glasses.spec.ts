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
    if (urlPath === '/minymaton/mcp') {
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
    await glassesContext.close();
  } finally {
    await fixture.close();
  }
});
