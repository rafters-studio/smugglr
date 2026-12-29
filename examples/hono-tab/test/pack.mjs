// Packs a package from this repository, as npm would hold it, and lays it
// out in a folder.

import { execFileSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const packages = fileURLToPath(new URL('../../../packages', import.meta.url));

/** Packs `name` (web, zustand or nanostores) into the folder `into`. */
export function pack(name, into) {
  const cwd = path.join(packages, name);
  const packed = mkdtempSync(path.join(tmpdir(), `smugglr-${name}-`));
  execFileSync('pnpm', ['install', '--frozen-lockfile'], { cwd, stdio: 'inherit' });
  execFileSync('pnpm', ['pack', '--pack-destination', packed], { cwd, stdio: 'inherit' });
  const tarball = readdirSync(packed).find((file) => file.endsWith('.tgz'));
  if (tarball === undefined) {
    throw new Error(`pnpm pack wrote no tarball into ${packed}`);
  }
  rmSync(into, { recursive: true, force: true });
  mkdirSync(into, { recursive: true });
  execFileSync('tar', ['-xzf', path.join(packed, tarball), '-C', into, '--strip-components', '1']);
  rmSync(packed, { recursive: true, force: true });
}
