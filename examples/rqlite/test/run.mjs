// The shop's story, told to an empty rqlite database: at the server
// of `./vendor.mjs`, which asks for a name and password. The story and the
// shop's files are examples/libsql's.

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { writeFileSync } from 'node:fs';
import path from 'node:path';
import { float, freePort, tell, until } from '../../libsql/test/story.mjs';
import { rqlited } from './vendor.mjs';

// rqlite names no type for a column that has none: there the value says.
const shown = (type, value) => {
  if (value === null) return 'null';
  const { number } = value;
  if (number !== undefined) return type === 'real' || (type === '' && /[.e]/i.test(number)) ? float(Number(number)) : `integer ${number}`;
  if (type === 'blob') return `blob ${Buffer.from(value, 'base64').toString('hex')}`;
  return `text ${value}`;
};

await tell('rqlite', async (work) => {
  const password = randomUUID();
  const users = path.join(work, 'users.json');
  writeFileSync(users, JSON.stringify([{ username: 'ada', password, perms: ['all'] }]));
  const [port, raft] = [await freePort(), await freePort()];
  const server = spawn(
    rqlited,
    ['-auth', users, '-http-addr', `127.0.0.1:${port}`, '-raft-addr', `127.0.0.1:${raft}`, path.join(work, 'server')],
    { stdio: 'ignore' },
  );
  const url = `http://127.0.0.1:${port}`;
  const headers = { authorization: `Basic ${Buffer.from(`ada:${password}`).toString('base64')}` };
  await until(async () => (await fetch(`${url}/readyz`, { headers })).ok);

  const there = async (...statements) => {
    const response = await fetch(`${url}/db/request?level=linearizable`, {
      method: 'POST',
      headers: { ...headers, 'content-type': 'application/json' },
      body: JSON.stringify(statements),
    });
    assert.equal(response.status, 200, 'the rqlite database refused the story itself');
    // A number as it is written, since JavaScript's own loses a large integer.
    const { results } = JSON.parse(await response.text(), (_, value, { source }) => (typeof value === 'number' ? { number: source } : value));
    return results.map(({ error, types, values = [] }) => {
      assert.equal(error, undefined);
      return values.map((row) => row.map((value, i) => shown(types[i], value)));
    });
  };
  return { server, address: `rqlite://127.0.0.1:${port}?tls=0`, env: { RQLITE_AUTH: `ada:${password}` }, secret: password, there };
});
