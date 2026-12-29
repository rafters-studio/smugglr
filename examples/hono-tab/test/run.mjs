// Keeps tabs built by the smugglr package, packed from this repository, in step with
// the example Worker, run locally, in headless Chromium. Each check prints
// one line; any failure exits 1. ./worker.mjs says what it needs.

import assert from 'node:assert/strict';
import { cpSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { KEY, start } from './worker.mjs';

const example = fileURLToPath(new URL('..', import.meta.url));

const SCHEMA = 'CREATE TABLE IF NOT EXISTS notes (id TEXT PRIMARY KEY, owner TEXT NOT NULL, body TEXT);' +
  'CREATE TABLE IF NOT EXISTS tags (owner TEXT NOT NULL, name TEXT NOT NULL, n INTEGER, PRIMARY KEY (owner, name));';
const ROWS = [
  "INSERT INTO sessions VALUES ('t-ada', 'ada'), ('t-grace', 'grace')",
  "INSERT INTO notes VALUES ('n1', 'ada', 'it''s ada''s'), ('n2', 'ada', NULL), ('n3', 'grace', 'grace''s')",
  "INSERT INTO tags VALUES ('ada', 'home', 9223372036854775807), ('ada', 'work', 2), ('grace', 'home', 3)",
].join(';');
const QUERY = {
  notes: 'SELECT quote(id), quote(owner), quote(body) FROM notes',
  tags: 'SELECT quote(owner), quote(name), quote(n) FROM tags',
};

const worker = await start({
  schema: path.join(example, 'schema.sql'),
  rows: ROWS,
  layOut(assets) {
    cpSync(path.join(example, 'test/public'), assets, { recursive: true });
    cpSync(path.join(example, 'vendor/smugglr-web'), path.join(assets, 'smugglr-web'), { recursive: true });
  },
});
const { origin, check } = worker;

// The rows D1 holds, by the person who owns them, as quote() text.
const d1 = (table, owner) => worker.sql(`${QUERY[table]} WHERE owner = '${owner}' ORDER BY 1, 2`);

try {
  const loaded = (p) => p.waitForFunction(() => window.web !== undefined);
  const page = async () => {
    const p = await worker.page();
    await loaded(p);
    return p;
  };
  const options = (name, extra = {}) => ({
    endpoint: `${origin}/place`,
    headers: { authorization: 'Bearer t-ada' },
    schema: SCHEMA,
    name,
    ...extra,
  });
  const tabRows = (p, table) =>
    p.evaluate((sql) => window.tab.query(sql), `${QUERY[table]} ORDER BY 1, 2`);

  await check('a tab opened against the Worker completes its first sync and holds the person\'s rows, and only theirs', async () => {
    const p = await page();
    const record = await p.evaluate(async (o) => {
      window.tab = await window.web.open(o);
      return window.tab.record;
    }, options('first.db'));
    assert.equal(record?.status, 'done', JSON.stringify(record));
    for (const table of ['notes', 'tags']) {
      const here = await tabRows(p, table);
      assert.deepEqual(here, d1(table, 'ada'), `the tab's ${table}`);
      assert.ok(here.every((row) => row.includes("'ada'")), `another person's row in the tab's ${table}`);
    }
    // The page loads again: open() runs the schema on the tables it made.
    await p.evaluate(() => window.tab.close());
    await p.reload();
    await loaded(p);
    await p.evaluate(async (o) => {
      window.tab = await window.web.open(o);
    }, options('first.db'));
    assert.deepEqual(await tabRows(p, 'notes'), d1('notes', 'ada'), "the tab's notes after a second open()");
  });

  await check('a tab filled by retrieve() from a blob the Worker made, then synced, holds every row D1 holds for the person', async () => {
    const response = await fetch(`${origin}/stash/tab-b`, { headers: { authorization: 'Bearer t-ada' } });
    assert.equal(response.status, 200, await response.clone().text());
    const blob = await response.text();
    // A row changed after the stash arrives with the sync that follows.
    worker.sql("UPDATE notes SET body = 'changed after the stash' WHERE id = 'n2'");
    const p = await page();
    const records = await p.evaluate(
      async ({ o, blob, multi }) => {
        window.tab = await window.web.open(o);
        const opened = window.tab.record;
        const retrieved = await window.tab.retrieve(blob, multi);
        const synced = await window.tab.sync();
        return { opened, retrieved, synced };
      },
      { o: options('retrieved.db', { maxWire: 1 }), blob, multi: { key: KEY, node: 'tab-b' } },
    );
    assert.equal(records.opened?.status, 'too much', JSON.stringify(records.opened));
    assert.equal(records.retrieved?.status, 'done', JSON.stringify(records.retrieved));
    assert.equal(records.synced?.status, 'done', JSON.stringify(records.synced));
    for (const table of ['notes', 'tags']) {
      assert.deepEqual(await tabRows(p, table), d1(table, 'ada'), `the tab's ${table}`);
    }
  });

  await check('a write to another person\'s row, or giving a row another owner, is refused with 403', async () => {
    const write = (changes) =>
      fetch(`${origin}/place`, {
        method: 'POST',
        headers: { authorization: 'Bearer t-ada', 'content-type': 'application/json' },
        body: JSON.stringify({ op: 'write', table: 'notes', changes }),
      });
    const theirs = await write([{ op: 'up', key: ["'n3'"], from: null, to: null, values: ["'n3'", "'ada'", "'mine now'"] }]);
    assert.equal(theirs.status, 403, await theirs.text());
    const given = await write([{ op: 'up', key: ["'n9'"], from: null, to: null, values: ["'n9'", "'grace'", "'for grace'"] }]);
    assert.equal(given.status, 403, await given.text());
    assert.deepEqual(d1('notes', 'grace'), [["'n3'", "'grace'", "'grace''s'"]]);
  });

  await check('a body that is not JSON is refused with 400', async () => {
    const response = await fetch(`${origin}/place`, {
      method: 'POST',
      headers: { authorization: 'Bearer t-ada', 'content-type': 'application/json' },
      body: '{"op":',
    });
    assert.equal(response.status, 400, await response.clone().text());
    assert.equal(await response.text(), 'the body is not JSON');
  });

  await check('no session, no answer', async () => {
    const response = await fetch(`${origin}/place`, { method: 'POST', body: '{"op":"tables"}' });
    assert.equal(response.status, 401);
  });
} finally {
  await worker.stop();
}
process.exit(worker.failed() ? 1 : 0);
