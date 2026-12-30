// One story: a shop on a laptop and an empty libSQL database, kept in step by
// the smugglr binary built from this repository. Each step prints as it
// passes; the first that fails exits 1.
//
// It runs against the server `pnpm vendor` got, which asks for a token, or
// against the service at LIBSQL_URL with the token in LIBSQL_AUTH_TOKEN.

import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { generateKeyPairSync, sign } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';

const example = path.join(import.meta.dirname, '..');
const work = mkdtempSync(path.join(tmpdir(), 'smugglr-libsql-'));
const schema = readFileSync(path.join(example, 'schema.sql'), 'utf8');
const shop = readFileSync(path.join(example, 'shop.sql'), 'utf8');
const KEYS = { artist: 'id', album: 'id', orders: 'id' };

/** The repository's own smugglr, built now. */
function build() {
  const built = spawnSync('cargo', ['build', '-p', 'smugglr', '--bin', 'smugglr', '--message-format=json-render-diagnostics'], {
    cwd: path.join(example, '../..'),
    encoding: 'utf8',
    maxBuffer: 1 << 28,
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  assert.equal(built.status, 0, 'cannot build smugglr from this repository');
  const messages = built.stdout.split('\n').filter(Boolean).map((line) => JSON.parse(line));
  return messages.find((message) => message.executable && message.target.name === 'smugglr').executable;
}

/** A server of her own, which lets in only who has a token it can check. */
async function serve() {
  const { publicKey, privateKey } = generateKeyPairSync('ed25519');
  const part = (json) => Buffer.from(JSON.stringify(json)).toString('base64url');
  const claims = `${part({ alg: 'EdDSA', typ: 'JWT' })}.${part({ exp: Math.floor(Date.now() / 1000) + 3600 })}`;
  const token = `${claims}.${sign(null, Buffer.from(claims), privateKey).toString('base64url')}`;
  const port = await new Promise((resolve) => {
    const free = createServer().listen(0, '127.0.0.1', () => {
      const { port } = free.address();
      free.close(() => resolve(port));
    });
  });
  const server = spawn(path.join(example, 'vendor/sqld'), ['-d', path.join(work, 'server'), '--http-listen-addr', `127.0.0.1:${port}`], {
    env: { ...process.env, SQLD_AUTH_JWT_KEY: publicKey.export({ format: 'jwk' }).x },
    stdio: 'ignore',
  });
  for (let tries = 0; ; tries += 1) {
    try {
      await fetch(`http://127.0.0.1:${port}/health`);
      break;
    } catch (err) {
      if (tries === 100) throw new Error('the server was not ready in 20 s', { cause: err });
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
  }
  return { server, address: `libsql://127.0.0.1:${port}?tls=0`, token };
}

let server;
let step = 'smugglr is built, and the libSQL database answers';
const passed = (next) => {
  console.log(`ok   ${step}`);
  step = next;
};
try {
  const binary = build();
  let address = process.env.LIBSQL_URL;
  let token = process.env.LIBSQL_AUTH_TOKEN;
  if (!address) ({ server, address, token } = await serve());
  const url = `${address.replace(/^libsql/, address.endsWith('?tls=0') ? 'http' : 'https').replace(/\/?(\?tls=0)?$/, '')}/v2/pipeline`;

  const laptop = new DatabaseSync(path.join(work, 'shop.db'));

  /** Runs statements on the libSQL side, as another program would. */
  const there = async (...statements) => {
    const response = await fetch(url, {
      method: 'POST',
      headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
      body: JSON.stringify({ requests: [...statements.map((sql) => ({ type: 'execute', stmt: { sql } })), { type: 'close' }] }),
    });
    assert.equal(response.status, 200, 'the libSQL database refused the story itself');
    const { results } = await response.json();
    for (const { error } of results) assert.equal(error, undefined);
    return results.slice(0, -1).map(({ response }) => response.result);
  };

  // Every value as its type and what it holds, a decimal as its eight bytes.
  const bits = (number) => Buffer.from(new Float64Array([number]).buffer).toString('hex');
  const here = (table) => {
    const rows = laptop.prepare(`SELECT * FROM ${table} ORDER BY ${KEYS[table]}`);
    rows.setReadBigInts(true);
    return rows.all().map((row) =>
      Object.values(row).map((value) => {
        if (value === null) return 'null';
        if (typeof value === 'bigint') return `integer ${value}`;
        if (typeof value === 'number') return `float ${bits(value)}`;
        if (typeof value === 'string') return `text ${value}`;
        return `blob ${Buffer.from(value).toString('hex')}`;
      }),
    );
  };
  const shown = ({ type, value, base64 }) => {
    if (type === 'null') return 'null';
    if (type === 'float') return `float ${bits(value)}`;
    if (type === 'blob') return `blob ${Buffer.from(base64, 'base64').toString('hex')}`;
    return `${type} ${value}`;
  };
  /** Both sides hold the same shop, value for value; returns its rows. */
  const both = async () => {
    const shop = {};
    for (const [table, key] of Object.entries(KEYS)) {
      const [{ rows }] = await there(`SELECT * FROM ${table} ORDER BY ${key}`);
      shop[table] = here(table);
      assert.deepEqual(rows.map((row) => row.map(shown)), shop[table], `${table} differs`);
    }
    return shop;
  };
  const ids = (rows) => rows.map(([id]) => id.replace('text ', ''));

  const sync = (exit, ...flags) => {
    const { status, stdout, stderr } = spawnSync(binary, ['sync', path.join(work, 'shop.db'), address, ...flags], {
      encoding: 'utf8',
      env: { ...process.env, XDG_CONFIG_HOME: path.join(work, 'config'), LIBSQL_AUTH_TOKEN: token },
    });
    const said = `${stdout}${stderr}`;
    assert.ok(!said.includes(token), 'smugglr printed the token');
    assert.equal(status, exit, `exited ${status}\n${said}`);
    return said;
  };

  passed('a shop on a laptop, and an empty libSQL database with its tables');
  laptop.exec(`PRAGMA foreign_keys = ON; ${schema} ${shop}`);
  await there(...schema.split(';').filter((sql) => sql.trim()));

  passed('she syncs, and it has the whole shop');
  sync(0);
  const whole = await both();
  assert.deepEqual([whole.artist.length, whole.album.length, whole.orders.length], [3, 4, 2]);

  passed('she adds an album on the laptop and an order is edited there; she syncs, and both have both');
  laptop.exec("INSERT INTO album VALUES ('vespertine', 'bjork', 'Vespertine', 21.99, NULL, NULL)");
  await there("UPDATE orders SET note = 'gift wrap, s''il vous plaît' WHERE id = 'o1'");
  sync(0);
  const more = await both();
  assert.ok(ids(more.album).includes('vespertine'));
  assert.equal(more.orders[0].at(-1), "text gift wrap, s'il vous plaît");

  passed('both sides change one price; she syncs, and it stops and names it');
  laptop.exec("UPDATE album SET price = 14.99 WHERE id = 'post'");
  await there("UPDATE album SET price = 15.49 WHERE id = 'post'");
  assert.match(sync(3), /album.*\bpost\b/s);
  const [{ rows }] = await there("SELECT price FROM album WHERE id = 'post'");
  assert.equal(rows[0][0].value, 15.49);

  passed('she says the laptop wins, and both have her price');
  sync(0, '--sync-mode', 'source');
  const priced = await both();
  assert.equal(priced.album.find(([id]) => id === 'text post')[3], `float ${bits(14.99)}`);

  passed('she deletes an artist; the artist and their albums are gone from both, and nothing else is');
  laptop.exec("DELETE FROM artist WHERE id = 'bjork'");
  sync(0);
  const left = await both();
  assert.deepEqual(left, {
    artist: priced.artist.filter(([id]) => id !== 'text bjork'),
    album: priced.album.filter(([, artist]) => artist !== 'text bjork'),
    orders: priced.orders,
  });

  passed('she syncs again, and it says in step');
  assert.match(sync(0), /in step/);
  assert.deepEqual(await both(), left);
  passed();
} catch (err) {
  process.exitCode = 1;
  console.log(`FAIL ${step}\n     ${String(err?.message ?? err).split('\n').join('\n     ')}`);
} finally {
  if (server) {
    const ended = new Promise((resolve) => server.once('close', resolve));
    server.kill();
    await ended;
  }
  rmSync(work, { recursive: true, force: true });
}
