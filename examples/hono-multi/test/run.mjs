// Runs the README's `console` blocks, in order: each command in the folder its
// prompt names, against `wrangler dev` with a local R2 bucket and the smugglr
// binary built from this repository. What a command prints must be what the
// README shows for it. Then checks the rows each device holds, that the bucket
// kept no blob, and that a Worker with no TOKEN lets nobody in. Any failure
// exits 1.
//
// SMUGGLR_DEBUG=1 prints each command's stderr and wrangler's log.

import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { createInterface } from 'node:readline';
import { DatabaseSync } from 'node:sqlite';
import { fileURLToPath } from 'node:url';

const example = fileURLToPath(new URL('..', import.meta.url));
const repository = path.join(example, '../..');
const DEVICES = ['laptop', 'phone', 'tablet'];
const ROWS = [
  ['n1', 'milk'],
  ['n2', 'bread'],
];
const LIMIT = 120_000;
const debug = Boolean(process.env.SMUGGLR_DEBUG);

// The repository's own smugglr, built now, wherever cargo's target directory is.
function smugglr() {
  const built = spawnSync('cargo', ['build', '-p', 'smugglr', '--bin', 'smugglr', '--message-format=json-render-diagnostics'], {
    cwd: repository,
    encoding: 'utf8',
    maxBuffer: 1 << 28,
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  if (built.error || built.status !== 0) {
    throw new Error(`cannot build smugglr from this repository: ${built.error?.message ?? `cargo exited ${built.status}`}`);
  }
  const binary = built.stdout
    .split('\n')
    .filter(Boolean)
    .map((line) => JSON.parse(line))
    .find((message) => message.executable && message.target.name === 'smugglr')?.executable;
  if (!binary) throw new Error('cannot build smugglr from this repository: cargo named no binary');
  return binary;
}

// The README's commands: the folder each runs in, and the output shown for it.
function steps(readme) {
  const found = [];
  for (const [, block] of readme.matchAll(/^```console\n(.*?)^```$/gms)) {
    let step;
    let more = false;
    for (const line of block.trimEnd().split('\n')) {
      const prompt = more ? null : /^([\w-]*)\$ (.*)$/.exec(line);
      if (prompt) {
        step = { folder: prompt[1], command: prompt[2], shown: [] };
        found.push(step);
      } else if (more) {
        step.command += `\n${line}`;
      } else {
        assert.ok(step, `a README block starts with no command: ${line}`);
        step.shown.push(line);
      }
      more = (prompt !== null || more) && line.endsWith('\\');
    }
  }
  return found;
}

const trim = (text) => text.split('\n').map((line) => line.trimEnd()).join('\n').trimEnd();

const binary = smugglr();
const work = mkdtempSync(path.join(tmpdir(), 'hono-multi-'));
const env = {
  ...process.env,
  PATH: [path.dirname(binary), path.join(example, 'node_modules/.bin'), process.env.PATH].join(path.delimiter),
  TOKEN: 'a-token',
  WRANGLER_SEND_METRICS: 'false',
};
// Each device has its own smugglr config directory, as on its own machine.
const inFolder = (folder) => ({ ...env, XDG_CONFIG_HOME: path.join(work, folder, 'config') });

// Every `wrangler dev` started, each with a promise of its end.
const started = [];

// Starts a `wrangler dev` command on a free port, with its bucket in a folder
// of its own, and gives the address it says it is ready on.
function start(command) {
  // Not through pnpm: the signal that stops it must reach wrangler itself.
  const direct = command.replace(/^pnpm exec /, '');
  const dev = spawn('bash', ['-c', `exec ${direct} --port 0 --persist-to "$STATE" --show-interactive-dev-session=false`], {
    cwd: example,
    env: { ...inFolder('.'), STATE: path.join(work, `state-${started.length}`) },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const ended = new Promise((resolve) => dev.once('close', resolve));
  started.push({ dev, ended });
  let log = '';
  return new Promise((resolve, reject) => {
    const fail = (why) => reject(new Error(`wrangler dev ${why}\n${log}`));
    const late = setTimeout(() => fail(`was not ready in ${LIMIT / 1000} s`), LIMIT);
    dev.once('error', (err) => fail(err.message));
    ended.then(() => {
      clearTimeout(late);
      fail('ended before it was ready');
    });
    for (const stream of [dev.stdout, dev.stderr]) {
      createInterface({ input: stream }).on('line', (line) => {
        log += `${line}\n`;
        if (debug) console.error(line);
        const ready = /Ready on (http:\/\/[\w.:]+)/.exec(line);
        if (ready) {
          clearTimeout(late);
          resolve(ready[1]);
        }
      });
    }
  });
}

function run({ folder, command, shown }) {
  const { stdout, stderr, status, error } = spawnSync('bash', ['-c', command], {
    cwd: path.join(work, folder),
    env: inFolder(folder),
    encoding: 'utf8',
    timeout: LIMIT,
  });
  if (debug) console.error(stderr);
  if (error) throw error;
  assert.equal(status, 0, `exited ${status}\n${stdout}${stderr}`);
  const blob = /^\.\/outbox\/(\d+-[0-9a-f]+\.blob)$/.exec(stdout.trim());
  if (blob) {
    env.BLOB = blob[1];
    blobs.push(blob[1]);
  }
  const expected = shown
    .join('\n')
    .replaceAll('<millis>-<hash>.blob', env.BLOB ?? '')
    .replaceAll('$BLOB', env.BLOB ?? '');
  assert.equal(trim(stdout), trim(expected), 'the output is not what the README shows');
}

const blobs = [];
let step = 'the README';
try {
  for (const { folder, command, shown } of steps(readFileSync(path.join(example, 'README.md'), 'utf8'))) {
    step = `${folder}$ ${command}`;
    if (folder === 'hono-multi') {
      env.APP = await start(command);
    } else {
      run({ folder, command, shown });
    }
    console.log(`ok   ${step}`);
  }

  for (const device of DEVICES) {
    step = `${device} ends with every row`;
    const db = new DatabaseSync(path.join(work, device, 'notes.db'), { readOnly: true });
    const rows = db.prepare('SELECT id, body FROM notes ORDER BY id').all();
    db.close();
    assert.deepEqual(rows.map((row) => [row.id, row.body]), ROWS);
    console.log(`ok   ${step}`);
  }

  step = 'each blob every target crossed off is deleted';
  const headers = { authorization: `Bearer ${env.TOKEN}` };
  assert.equal(blobs.length, 2, 'the README stashes twice');
  for (const blob of blobs) {
    assert.equal((await fetch(`${env.APP}/blobs/${blob}`, { headers })).status, 404, blob);
  }
  for (const device of DEVICES) {
    assert.deepEqual(await (await fetch(`${env.APP}/blobs/for/${device}`, { headers })).json(), [], device);
  }
  console.log(`ok   ${step}`);

  step = 'a Worker with no TOKEN refuses every request';
  const closed = await start('pnpm exec wrangler dev');
  for (const authorization of ['Bearer undefined', 'Bearer ', undefined]) {
    const response = await fetch(`${closed}/devices`, { headers: authorization === undefined ? {} : { authorization } });
    assert.equal(response.status, 401, `authorization: ${authorization ?? '(no header)'}`);
  }
  console.log(`ok   ${step}`);
} catch (err) {
  process.exitCode = 1;
  console.log(`FAIL ${step}\n     ${String(err?.message ?? err).split('\n').join('\n     ')}`);
} finally {
  for (const { dev, ended } of started) {
    dev.kill();
    await ended;
  }
  rmSync(work, { recursive: true, force: true });
}
