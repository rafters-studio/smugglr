// The rqlite server the story runs against: `pnpm vendor`. On Linux it is
// downloaded into vendor/, once, and checked before it is unpacked. rqlite
// publishes none for macOS, so there it is the one on the PATH.

import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, writeFileSync } from 'node:fs';
import path from 'node:path';

const RELEASE = 'https://github.com/rqlite/rqlite/releases/download/v10.6.6';
const BUILDS = {
  'linux-x64': ['linux-amd64', 'b0fdc2d526b03c0d933e27bf84f53d447791d1a6e331e74fa2013750bf621aba'],
  'linux-arm64': ['linux-arm64', '8da274ea338e156522c00ec63650c1a3cdd1db1c3dd127b43fe955f221009c21'],
};

const vendor = path.join(import.meta.dirname, '../vendor');

/** The server's program. */
export const rqlited = process.platform === 'darwin' ? 'rqlited' : path.join(vendor, 'rqlited');

if (process.platform === 'darwin') {
  const { status } = spawnSync(rqlited, ['-version'], { stdio: 'inherit' });
  if (status !== 0) {
    console.error('there is no rqlited on the PATH: brew install rqlite');
    process.exit(1);
  }
} else if (!existsSync(rqlited)) {
  const build = BUILDS[`${process.platform}-${process.arch}`];
  assert.ok(build, `rqlite publishes no server for ${process.platform} on ${process.arch}`);
  const [target, sha256] = build;
  const response = await fetch(`${RELEASE}/rqlite-v10.6.6-${target}.tar.gz`);
  assert.ok(response.ok, `${response.url} answered ${response.status}`);
  const bytes = Buffer.from(await response.arrayBuffer());
  assert.equal(createHash('sha256').update(bytes).digest('hex'), sha256, `${response.url} is not the build pinned here`);
  mkdirSync(vendor, { recursive: true });
  const archive = path.join(vendor, 'rqlite.tar.gz');
  writeFileSync(archive, bytes);
  execFileSync('tar', ['-xzf', archive, '-C', vendor, '--strip-components', '1']);
}
