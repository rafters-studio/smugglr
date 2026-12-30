// Downloads the libSQL server the story runs against into vendor/, once, and
// checks it before it is unpacked: `pnpm vendor`.

import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, writeFileSync } from 'node:fs';
import path from 'node:path';

const RELEASE = 'https://github.com/tursodatabase/libsql/releases/download/libsql-server-v0.24.31';
const BUILDS = {
  'linux-x64': ['x86_64-unknown-linux-gnu', 'edc6e17188d7f2e7c6a76eb7ea21f57f4f90fd49578f16a3884fe433e9ecbd84'],
  'linux-arm64': ['aarch64-unknown-linux-gnu', 'b4d5ba7a057f83295606edbdf2433e3c90f3f63f4cbcffa6cd58552d5b9f7323'],
  'darwin-x64': ['x86_64-apple-darwin', '13a250781c44210428b4c995d53c05374949b096e0c8fb6cd6dd1e21190cc016'],
  'darwin-arm64': ['aarch64-apple-darwin', '575b60f7eb47751ffebfe1520756696585649f0d091e7b0268af4ef290fc6ed3'],
};

const vendor = path.join(import.meta.dirname, '../vendor');
const build = BUILDS[`${process.platform}-${process.arch}`];
assert.ok(build, `libSQL has no server for ${process.platform} on ${process.arch}`);
const [target, sha256] = build;

if (!existsSync(path.join(vendor, 'sqld'))) {
  const response = await fetch(`${RELEASE}/libsql-server-${target}.tar.xz`);
  assert.ok(response.ok, `${response.url} answered ${response.status}`);
  const bytes = Buffer.from(await response.arrayBuffer());
  assert.equal(createHash('sha256').update(bytes).digest('hex'), sha256, `${response.url} is not the build pinned here`);
  mkdirSync(vendor, { recursive: true });
  const archive = path.join(vendor, 'sqld.tar.xz');
  writeFileSync(archive, bytes);
  execFileSync('tar', ['-xJf', archive, '-C', vendor, '--strip-components', '1']);
}
