// Runs every example's test, against the packages and crates in this
// repository: `pnpm examples`, from the repository's root. Each folder beside
// this file is an example. One whose test fails fails the run, and so does
// one with no test or no lock file; the others still run.

import { spawnSync } from 'node:child_process';
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import path from 'node:path';

const examples = import.meta.dirname;

/** Runs the example in the folder `name`; returns why it failed, or null. */
function run(name) {
  const cwd = path.join(examples, name);
  const manifest = path.join(cwd, 'package.json');
  const scripts = existsSync(manifest) ? (JSON.parse(readFileSync(manifest, 'utf8')).scripts ?? {}) : {};
  if (scripts.test === undefined) {
    return 'it has no test';
  }
  if (!existsSync(path.join(cwd, 'pnpm-lock.yaml'))) {
    return 'it has no lock file';
  }
  const steps = [
    scripts.vendor && ['vendor'],
    ['install', '--frozen-lockfile'],
    scripts.typecheck && ['typecheck'],
    ['test'],
  ].filter(Boolean);
  for (const step of steps) {
    console.log(`\n${name}: pnpm ${step.join(' ')}`);
    if (spawnSync('pnpm', step, { cwd, stdio: 'inherit' }).status !== 0) {
      return `pnpm ${step.join(' ')} failed`;
    }
  }
  return null;
}

const names = readdirSync(examples, { withFileTypes: true })
  .filter((entry) => entry.isDirectory())
  .map((entry) => entry.name);
const results = names.map((name) => [name, run(name)]);

console.log('');
for (const [name, why] of results) {
  console.log(why === null ? `ok   ${name}` : `FAIL ${name}: ${why}`);
}
process.exit(results.length > 0 && results.every(([, why]) => why === null) ? 0 : 1);
