// One story: a shop on a laptop and an empty database on a service, kept in
// step by the smugglr binary built from this repository. Each step prints as
// it passes; the first that fails exits 1.
//
// `examples/libsql` and `examples/rqlite` each start their server and tell it.

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';

const example = path.join(import.meta.dirname, '..');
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

/** A port of this machine that is free. */
export const freePort = () =>
  new Promise((resolve) => {
    const free = createServer().listen(0, '127.0.0.1', () => {
      const { port } = free.address();
      free.close(() => resolve(port));
    });
  });

/** Waits until `ready` says the server is. */
export async function until(ready) {
  for (let tries = 0; ; tries += 1) {
    const cause = await ready().then(
      (is) => (is ? null : new Error('it answers, and is not ready')),
      (err) => err,
    );
    if (cause === null) return;
    if (tries === 100) throw new Error('the server was not ready in 20 s', { cause });
    await new Promise((resolve) => setTimeout(resolve, 200));
  }
}

/** A decimal as its eight bytes. */
export const float = (number) => `float ${Buffer.from(new Float64Array([number]).buffer).toString('hex')}`;

/**
 * Tells the story to the `name` database `serve` gives, with a folder for its
 * files: its `address`; the `env` smugglr finds what it signs in with in, and
 * the `secret` there; its `server`, to stop at the end, if it started one; and
 * `there`, which runs statements on it, as another program would, and gives
 * each one's rows, every value as its type and what it holds.
 */
export async function tell(name, serve) {
  const work = mkdtempSync(path.join(tmpdir(), 'smugglr-shop-'));
  let server;
  let step = `smugglr is built, and the ${name} database answers`;
  const passed = (next) => {
    console.log(`ok   ${step}`);
    step = next;
  };
  try {
    const binary = build();
    const database = await serve(work);
    ({ server } = database);
    const { address, env, secret, there } = database;

    const laptop = new DatabaseSync(path.join(work, 'shop.db'));

    /** The laptop's rows, as `there` gives the service's. */
    const here = (table) => {
      const rows = laptop.prepare(`SELECT * FROM ${table} ORDER BY ${KEYS[table]}`);
      rows.setReadBigInts(true);
      return rows.all().map((row) =>
        Object.values(row).map((value) => {
          if (value === null) return 'null';
          if (typeof value === 'bigint') return `integer ${value}`;
          if (typeof value === 'number') return float(value);
          if (typeof value === 'string') return `text ${value}`;
          return `blob ${Buffer.from(value).toString('hex')}`;
        }),
      );
    };
    /** Both sides hold the same shop, value for value; returns its rows. */
    const both = async () => {
      const shop = {};
      for (const [table, key] of Object.entries(KEYS)) {
        const [rows] = await there(`SELECT * FROM ${table} ORDER BY ${key}`);
        shop[table] = here(table);
        assert.deepEqual(rows, shop[table], `${table} differs`);
      }
      return shop;
    };
    const ids = (rows) => rows.map(([id]) => id.replace('text ', ''));

    const sync = (exit, ...flags) => {
      const { status, stdout, stderr } = spawnSync(binary, ['sync', path.join(work, 'shop.db'), address, ...flags], {
        encoding: 'utf8',
        env: { ...process.env, XDG_CONFIG_HOME: path.join(work, 'config'), ...env },
      });
      const said = `${stdout}${stderr}`;
      assert.ok(!said.includes(secret), 'smugglr printed what it signs in with');
      assert.equal(status, exit, `exited ${status}\n${said}`);
      return said;
    };

    passed(`a shop on a laptop, and an empty ${name} database with its tables`);
    laptop.exec(`PRAGMA foreign_keys = ON; ${schema} ${shop}`);
    await there(...schema.split(';').filter((sql) => sql.trim()));

    passed('she syncs, and it has the whole shop');
    sync(0);
    const whole = await both();
    assert.deepEqual([whole.artist.length, whole.album.length, whole.orders.length], [3, 4, 2]);

    passed('she adds an album on the laptop and an order is edited there; she syncs, and both have both');
    laptop.exec("INSERT INTO album VALUES ('vespertine', 'bjork', 'Vespertine', 21.99, NULL, NULL, 7)");
    await there("UPDATE orders SET note = 'gift wrap, s''il vous plaît' WHERE id = 'o1'");
    sync(0);
    const more = await both();
    assert.ok(ids(more.album).includes('vespertine'));
    assert.equal(more.orders[0].at(-1), "text gift wrap, s'il vous plaît");

    passed('both sides change one price; she syncs, and it stops and names it');
    laptop.exec("UPDATE album SET price = 14.99 WHERE id = 'post'");
    await there("UPDATE album SET price = 15.49 WHERE id = 'post'");
    assert.match(sync(3), /album.*\bpost\b/s);
    const [rows] = await there("SELECT price FROM album WHERE id = 'post'");
    assert.deepEqual(rows, [[float(15.49)]]);

    passed('she says the laptop wins, and both have her price');
    sync(0, '--sync-mode', 'source');
    const priced = await both();
    assert.equal(priced.album.find(([id]) => id === 'text post')[3], float(14.99));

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
}
