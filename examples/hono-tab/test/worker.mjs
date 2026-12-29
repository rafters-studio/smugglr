// Runs this example's Worker locally (wrangler dev, with a local D1) for a
// test, with a page of its own beside it, and opens tabs on it in headless
// Chromium.
//
// Needs vendor/smugglr-web (`pnpm vendor`) and Playwright's Chromium, as
// the smugglr package's own tests do (`pnpm exec playwright install
// chromium-headless-shell` in packages/web).

import { execFileSync, spawn } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { createRequire } from 'node:module';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const example = fileURLToPath(new URL('..', import.meta.url));
if (!existsSync(path.join(example, 'vendor/smugglr-web'))) {
  throw new Error('vendor/smugglr-web is missing: run `pnpm vendor` first');
}
// The smugglr package's own Playwright, so the example adds no browser dependency.
const { chromium } = createRequire(path.join(example, '../../packages/web/package.json'))('playwright');

/** The key the Worker signs stash blobs with. */
export const KEY = 'a1'.repeat(32);

/**
 * Starts the Worker on a D1 made with the SQL file `schema` and holding
 * `rows`, serving the page that `layOut(folder)` puts into a folder.
 */
export async function start({ schema, rows, layOut }) {
  const work = mkdtempSync(path.join(tmpdir(), 'hono-tab-'));
  const assets = path.join(work, 'public');
  layOut(assets);
  const persist = ['--local', '--persist-to', path.join(work, 'state')];
  const d1 = (...args) =>
    execFileSync('pnpm', ['exec', 'wrangler', 'd1', 'execute', 'DB', ...persist, ...args], {
      cwd: example,
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
    });
  // Runs SQL on the D1, and returns its rows, each as an array.
  const sql = (command) => JSON.parse(d1('--json', '--command', command))[0].results.map((row) => Object.values(row));
  d1('--file', schema);
  sql(rows);

  const port = await new Promise((resolve) => {
    const server = createServer().listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      server.close(() => resolve(port));
    });
  });
  const origin = `http://127.0.0.1:${port}`;
  // Not through pnpm: the signal that stops it must reach wrangler itself.
  const dev = spawn(
    path.join(example, 'node_modules/.bin/wrangler'),
    ['dev', '--ip', '127.0.0.1', '--port', String(port), ...persist.slice(1),
      '--assets', assets, '--var', `SMUGGLR_KEY:${KEY}`, '--show-interactive-dev-session=false'],
    { cwd: example, stdio: ['ignore', 'pipe', 'pipe'], env: { ...process.env, WRANGLER_SEND_METRICS: 'false' } },
  );
  let log = '';
  // Settles when wrangler says the Worker is ready, or that it will not be.
  const ready = new Promise((resolve, reject) => {
    const failed = () => reject(new Error(`wrangler dev did not start:\n${log}`));
    const logged = (chunk) => {
      log += chunk;
      if (process.env.SMUGGLR_DEBUG) process.stderr.write(chunk);
      if (log.includes('Ready on ')) resolve();
      if (log.includes('Build failed')) failed();
    };
    dev.stdout.on('data', logged);
    dev.stderr.on('data', logged);
    dev.on('exit', failed);
  });

  const exited = new Promise((resolve) => dev.on('exit', resolve));

  let browser;
  const stop = async () => {
    await browser?.close();
    dev.kill();
    await exited;
    rmSync(work, { recursive: true, force: true });
  };
  try {
    await ready;
    browser = await chromium.launch();
  } catch (err) {
    await stop();
    throw err;
  }

  let failed = false;
  return {
    origin,
    sql,
    stop,
    /** A page of a fresh browser context: an origin whose tabs hold nothing yet. */
    async page() {
      const page = await (await browser.newContext()).newPage();
      if (process.env.SMUGGLR_DEBUG) {
        page.on('console', (message) => process.stderr.write(`tab: ${message.text()}\n`));
      }
      await page.goto(`${origin}/`);
      return page;
    },
    /** Runs one check and prints its line. */
    async check(name, body) {
      let timer;
      try {
        const late = new Promise((_, reject) => {
          timer = setTimeout(() => reject(new Error(`no answer in 120 s\n${log.slice(-4000)}`)), 120_000);
        });
        await Promise.race([body(), late]);
        console.log(`ok   ${name}`);
      } catch (err) {
        failed = true;
        console.log(`FAIL ${name}\n     ${String(err?.message ?? err).split('\n').join('\n     ')}`);
      } finally {
        clearTimeout(timer);
      }
    },
    /** True once a check has failed. */
    failed: () => failed,
  };
}
