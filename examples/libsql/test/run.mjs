// The shop's story, told to an empty libSQL database: at the server
// `pnpm vendor` got, which asks for a token, or at the service at LIBSQL_URL,
// with the token in LIBSQL_AUTH_TOKEN.

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { generateKeyPairSync, sign } from 'node:crypto';
import path from 'node:path';
import { float, freePort, tell, until } from './story.mjs';

/** A server of her own, which lets in only who has a token it can check. */
async function serve(work) {
  const { publicKey, privateKey } = generateKeyPairSync('ed25519');
  const part = (json) => Buffer.from(JSON.stringify(json)).toString('base64url');
  const claims = `${part({ alg: 'EdDSA', typ: 'JWT' })}.${part({ exp: Math.floor(Date.now() / 1000) + 3600 })}`;
  const token = `${claims}.${sign(null, Buffer.from(claims), privateKey).toString('base64url')}`;
  const port = await freePort();
  const server = spawn(path.join(import.meta.dirname, '../vendor/sqld'), ['-d', path.join(work, 'server'), '--http-listen-addr', `127.0.0.1:${port}`], {
    env: { ...process.env, SQLD_AUTH_JWT_KEY: publicKey.export({ format: 'jwk' }).x },
    stdio: 'ignore',
  });
  await until(() => fetch(`http://127.0.0.1:${port}/health`));
  return { server, address: `libsql://127.0.0.1:${port}?tls=0`, token };
}

const shown = ({ type, value, base64 }) => {
  if (type === 'null') return 'null';
  if (type === 'float') return float(value);
  if (type === 'blob') return `blob ${Buffer.from(base64, 'base64').toString('hex')}`;
  return `${type} ${value}`;
};

await tell('libSQL', async (work) => {
  const given = { address: process.env.LIBSQL_URL, token: process.env.LIBSQL_AUTH_TOKEN };
  const { server, address, token } = given.address ? given : await serve(work);
  const url = `${address.replace(/^libsql/, address.endsWith('?tls=0') ? 'http' : 'https').replace(/\/?(\?tls=0)?$/, '')}/v2/pipeline`;
  const there = async (...statements) => {
    const response = await fetch(url, {
      method: 'POST',
      headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
      body: JSON.stringify({ requests: [...statements.map((sql) => ({ type: 'execute', stmt: { sql } })), { type: 'close' }] }),
    });
    assert.equal(response.status, 200, 'the libSQL database refused the story itself');
    const { results } = await response.json();
    for (const { error } of results) assert.equal(error, undefined);
    return results.slice(0, -1).map(({ response }) => response.result.rows.map((row) => row.map(shown)));
  };
  return { server, address, env: { LIBSQL_AUTH_TOKEN: token }, secret: token, there };
});
