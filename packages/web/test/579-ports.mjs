// Temporary, for #579: does the driver's launch argument change how Chromium
// picks the local port of a connection? Opens 30 connections one after another
// with the argument and without it, and prints the ports. Ports that count up
// are picked in order; ports that jump about are picked at random.
//
// Usage: node test/579-ports.mjs

import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { chromium } from 'playwright';

const driver = readFileSync(new URL('./driver.mjs', import.meta.url), 'utf8');
const [argument] = driver.match(/--disable-features=[\w,]+/);

for (const args of [[], [argument]]) {
  const ports = [];
  const server = createServer((request, response) => {
    if (request.url === '/count') {
      ports.push(request.socket.remotePort);
    }
    response.writeHead(200, { 'Content-Type': 'text/html', Connection: 'close' });
    response.end('<!doctype html>');
  });
  await new Promise((done) => server.listen(0, '127.0.0.1', done));
  const browser = await chromium.launch({ args });
  const page = await browser.newPage();
  await page.goto(`http://127.0.0.1:${server.address().port}/`);
  await page.evaluate(async () => {
    for (let i = 0; i < 30; i++) {
      await (await fetch('/count', { cache: 'no-store' })).text();
    }
  });
  const near = ports.slice(1).filter((port, i) => port > ports[i] && port - ports[i] <= 32);
  console.log(`${args.length ? 'with' : 'without'} the argument, Chromium ${browser.version()}:`);
  console.log(`${near.length} of ${ports.length - 1} ports just above the one before: ${ports.join(' ')}`);
  await browser.close();
  server.close();
}
