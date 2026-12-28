// Drives tabs of one origin in headless Chromium for smugglr-web's
// scenarios (FR-SMUGGLR-062).
//
// Usage: node test/driver.mjs <origin>. Reads one JSON command per line on
// stdin and answers each with one JSON line on stdout, carrying its id;
// commands run at once, so two tabs can act at the same moment:
//   {"id", "op": "eval", "tab": n, "js": "<expression>"}  evaluates in tab n
//     (opened at <origin>/ on first use) and answers its value;
//   {"id", "op": "close", "tab": n}                        closes tab n;
//   {"id", "op": "clear"}                                  clears the
//     origin's data: every file in its origin private file system.
// Unasked, it also tells each thing the browser sees go wrong, as a line with
// no id, {"at": <ms since 1970>, "saw": "<words>"}: a request that failed,
// with its network error code; an answer of 400 or more; a page that crashed;
// the browser gone.
//
// Needs Playwright's Chromium (`pnpm exec playwright install
// chromium-headless-shell`).

import { createInterface } from 'node:readline';
import { chromium } from 'playwright';

const origin = process.argv[2];
// #579's experiment: on Windows, Chromium's connections come from ports that
// jump about, and one is refused now and then. The last name here is suspected
// to be the feature that picks them. A second --disable-features may replace
// Playwright's own, so the names Playwright 1.64.0 passes come first.
const browser = await chromium.launch({
  args: [
    '--disable-features=AvoidUnnecessaryBeforeUnloadCheckSync,DestroyProfileOnBrowserClose,DialMediaRouteProvider,GlobalMediaControls,HttpsUpgrades,LensOverlay,MediaRouter,PaintHolding,ThirdPartyStoragePartitioning,BlockOriginHeaderModificationOnRedirect,Translate,AutoDeElevate,OptimizationHints,NetworkTimeServiceQuerying,AimEnabled,msForceBrowserSignIn,msEdgeUpdateLaunchServicesPreferredVersion,EnableTcpPortRandomization',
  ],
});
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
