// Drives tabs of one origin in headless Chromium for smugglr-web's
// scenarios (FR-SMUGGLR-062).
//
// Usage: node test/driver.mjs <origin>. Reads one JSON command per line on
// stdin and answers each with one JSON line on stdout, carrying its id;
// commands run at once, so two tabs can act at the same moment:
//   {"id", "op": "eval", "tab": n, "js": "<expression>"}  evaluates in tab n
//     (opened at <origin>/ on first use) and answers its value;
//   {"id", "op": "close", "tab": n}                        closes tab n;
//   {"id", "op": "die", "tab": n, "words": "<why>"}        throws an error
//     nothing catches in the worker of tab n's database;
//   {"id", "op": "workers", "tab": n}                      answers how many
//     workers hold a database in tab n;
//   {"id", "op": "clear"}                                  clears the
//     origin's data: every file in its origin private file system.
// The browser opens no connection. On Windows one it opens is refused now and
// then (ERR_NO_BUFFER_SPACE, #579), so the driver takes every request the
// browser makes, before it reaches the network, and asks <origin> itself, over
// connections it keeps open. It does so through the browser's own DevTools
// session: Playwright's routing misses the script of a worker that a worker
// starts, which SQLite's OPFS proxy is.
//
// Unasked, it also tells each thing the browser sees go wrong, as a line with
// no id, {"at": <ms since 1970>, "saw": "<words>"}: a request that failed,
// with its network error code, and why the driver's own request for it failed,
// when it did; an answer of 400 or more; a page that crashed;
// the browser gone.
//
// Needs Playwright's Chromium (`pnpm exec playwright install
// chromium-headless-shell`).

import { Agent, request as ask } from 'node:http';
import { createInterface } from 'node:readline';
import { chromium } from 'playwright';

const origin = process.argv[2];
const browser = await chromium.launch();
const context = await browser.newContext();
const tabs = new Map();

const answer = (line) => process.stdout.write(`${JSON.stringify(line)}\n`);
const saw = (words) => answer({ at: Date.now(), saw: words });
const named = (request) => `${request.method()} ${request.url()} (${request.resourceType()})`;

browser.on('disconnected', () => saw('the browser is gone'));
context.on('page', (page) => page.on('crash', () => saw('a page crashed')));
const asked = new WeakMap();
context.on('request', (request) => asked.set(request, Date.now()));
context.on('requestfailed', (request) => {
  const took = Date.now() - asked.get(request);
  saw(`${named(request)} failed: ${request.failure()?.errorText}, ${took} ms after it was asked`);
});
context.on('response', (response) => {
  if (response.status() >= 400) {
    saw(`${named(response.request())} answered ${response.status()}`);
  }
});

async function tab(n) {
  if (!tabs.has(n)) {
    tabs.set(
      n,
      (async () => {
        const page = await context.newPage();
        if (process.env.SMUGGLR_DEBUG) {
          page.on('console', (message) => process.stderr.write(`tab ${n}: ${message.text()}\n`));
        }
        await page.goto(`${origin}/`);
        return page;
      })(),
    );
  }
  return tabs.get(n);
}

// As many connections at once as Chromium opens to one host.
const agent = new Agent({ keepAlive: true, maxSockets: 6 });

// Asks <origin> what the browser asked, and resolves to the whole answer.
function fromOrigin({ url, method, headers, postDataEntries = [], hasPostData }) {
  return new Promise((done, failed) => {
    if (!url.startsWith(`${origin}/`)) {
      throw new Error(`${url} is not of ${origin}`);
    }
    const body = Buffer.concat(postDataEntries.map(({ bytes }) => Buffer.from(bytes, 'base64')));
    if (hasPostData && !body.length) {
      throw new Error('the browser did not tell the body');
    }
    const asking = ask(url, { agent, method, headers: { ...headers, 'x-driver': 'asks' } }, async (answered) => {
      try {
        done({ answered, body: Buffer.concat(await answered.toArray()) });
      } catch (err) {
        failed(err);
      }
    });
    asking.on('error', failed);
    asking.end(body);
  });
}

const network = await browser.newBrowserCDPSession();
network.on('Fetch.requestPaused', async ({ requestId, request }) => {
  const reply = await fromOrigin(request).then(
    ({ answered, body }) => [
      'Fetch.fulfillRequest',
      {
        responseCode: answered.statusCode,
        responseHeaders: Object.entries(answered.headers).map(([name, value]) => ({ name, value: String(value) })),
        body: body.toString('base64'),
      },
    ],
    (err) => {
      saw(`the driver's own request for ${request.method} ${request.url} failed: ${err.code ?? ''} ${err.message}`);
      return ['Fetch.failRequest', { errorReason: 'ConnectionClosed' }];
    },
  );
  await network.send(reply[0], { requestId, ...reply[1] }).catch((err) => {
    // The page that asked is gone, or the browser is.
    saw(`${request.method} ${request.url} was not answered: ${err.message}`);
  });
});
await network.send('Fetch.enable', { patterns: [{ urlPattern: '*' }] });

const holding = (page) => page.workers().filter((worker) => worker.url().endsWith('/worker.js'));

const ops = {
  async eval({ tab: n, js }) {
    const page = await tab(n);
    return page.evaluate(js);
  },
  async close({ tab: n }) {
    const page = await tab(n);
    tabs.delete(n);
    await page.close();
    return null;
  },
  async die({ tab: n, words }) {
    const [worker] = holding(await tab(n));
    await worker.evaluate((why) => {
      setTimeout(() => {
        throw new Error(why);
      });
    }, words);
    return null;
  },
  async workers({ tab: n }) {
    return holding(await tab(n)).length;
  },
  async clear() {
    const page = await context.newPage();
    await page.goto(`${origin}/`);
    await page.evaluate(async () => {
      const root = await navigator.storage.getDirectory();
      for await (const name of root.keys()) {
        await root.removeEntry(name, { recursive: true });
      }
    });
    await page.close();
    return null;
  },
};

const lines = createInterface({ input: process.stdin });
lines.on('line', async (line) => {
  const command = JSON.parse(line);
  try {
    answer({ id: command.id, ok: true, value: (await ops[command.op](command)) ?? null });
  } catch (err) {
    answer({ id: command.id, ok: false, error: String(err?.message ?? err) });
  }
});
lines.on('close', async () => {
  await browser.close();
});
