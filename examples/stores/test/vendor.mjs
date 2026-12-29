// Gets hono-tab ready to run, the smugglr package packed with it, and packs
// @smugglr/zustand and @smugglr/nanostores from this repository into vendor/,
// where the example installs them from.

import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { pack } from '../../hono-tab/test/pack.mjs';

const cwd = fileURLToPath(new URL('../../hono-tab', import.meta.url));
execFileSync('pnpm', ['vendor'], { cwd, stdio: 'inherit' });
execFileSync('pnpm', ['install', '--frozen-lockfile'], { cwd, stdio: 'inherit' });
for (const name of ['zustand', 'nanostores']) {
  pack(name, fileURLToPath(new URL(`../vendor/smugglr-${name}`, import.meta.url)));
}
