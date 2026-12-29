# Releasing smugglr

Pushing a tag `vX.Y.Z` runs `.github/workflows/release.yml`. It builds the
`smugglr` binary for each target onto a draft GitHub release, then publishes
the crates to crates.io and the browser packages to npm, side by side.

The eight crates go in dependency order:

smugglr-core, smugglr-place, smugglr-memory, smugglr-sync, smugglr-multi,
smugglr-mesh, smugglr-web, smugglr.

It refuses a tag that does not match the version in `[workspace.package]` of
`Cargo.toml`, skips a crate whose version is already on crates.io, and
authenticates with crates.io trusted publishing.

The three packages are `@smugglr/web`, with its engine built for release,
`@smugglr/zustand` and `@smugglr/nanostores`. `.github/publish-npm.sh` refuses
a tag that does not match the version in each one's `package.json`, skips a
package whose version is already on npm, and publishes with pnpm and npm
trusted publishing.

The release PR sets the new version in `Cargo.toml` and in
`packages/web/package.json`, `packages/zustand/package.json` and
`packages/nanostores/package.json`. `cargo test` fails while one differs.

## First publish to crates.io: the operator's

crates.io trusted publishing can only be configured for a crate that already
exists, so the first publish of each crate is done by the operator with
`cargo publish`, not by `release.yml`. smugglr and smugglr-core are on
crates.io; these six are not:

- smugglr-place
- smugglr-memory
- smugglr-sync
- smugglr-multi
- smugglr-mesh
- smugglr-web

The first release this covers is 0.6.4. 0.6.3 cannot be published by this
procedure: its tag was pushed before `release.yml` had a publish job.

For 0.6.4, after the release PR merges and before its tag is pushed:

1. Check out that release commit cleanly, so what is published matches the
   tag:

   ```bash
   git fetch origin
   git checkout --detach <release commit>
   git status --porcelain    # empty
   ```

2. Logged in with `cargo login`, publish all eight in dependency order. The
   six new crates need smugglr-core at the same version on crates.io, so
   smugglr-core goes first:

   ```bash
   cargo publish -p smugglr-core
   cargo publish -p smugglr-place
   cargo publish -p smugglr-memory
   cargo publish -p smugglr-sync
   cargo publish -p smugglr-multi
   cargo publish -p smugglr-mesh
   cargo publish -p smugglr-web
   cargo publish -p smugglr
   ```

3. For each of the eight crates on crates.io, add a trusted publisher:
   repository `rafters-studio/smugglr`, workflow `release.yml`.

4. Push the tag on that same commit:

   ```bash
   git tag -s v0.6.4 -m "smugglr 0.6.4" <release commit>
   git push origin v0.6.4
   ```

   The release run builds the binaries, finds all eight crates already
   published, and skips them.

Every later release needs no operator step for the crates: pushing its tag
publishes them.

## First publish to npm: the operator's

`@smugglr/zustand` and `@smugglr/nanostores` are on npm and already have a
trusted publisher. `@smugglr/web` is not, and a trusted publisher is added to
a package that exists, so its first publish is by hand.

1. After the release PR merges and before its tag is pushed, check out the
   release commit cleanly and publish from it. Building the engine needs
   wasm-pack and the `wasm32-unknown-unknown` target:

   ```bash
   git fetch origin
   git checkout --detach <release commit>
   git status --porcelain    # empty
   pnpm install --frozen-lockfile
   pnpm login
   pnpm --dir packages/web publish --no-git-checks
   ```

   `--no-git-checks`, because pnpm publishes from the main branch only and
   this is a detached commit; the line before it is the check.

2. Push the tag. The release run finds `@smugglr/web` already published and
   skips it, and publishes the other two.

3. On npmjs.com, in the settings of `@smugglr/web`, add a trusted publisher:
   repository `rafters-studio/smugglr`, workflow `release.yml`, and allow
   `npm publish`, which a new one does not allow by itself.

   A new trusted publisher must publish within 2 days or it expires, and the
   run in step 2 does not count, because it skips `@smugglr/web`. So add it
   within the 2 days before the next release's tag is pushed. One that expired
   is deleted and added again.

Every release after that needs no operator step.

## The old `smugglr` package on npm

npm's `smugglr` is 0.5.0, the browser library from before the rewrite. Once
`@smugglr/web` is on npm, the operator marks every version of it as
deprecated:

```bash
pnpm deprecate smugglr "smugglr in the browser is now @smugglr/web. The command line is at https://github.com/rafters-studio/smugglr"
```

## A run that fails partway

If a release run fails partway through publishing, re-run it:

```bash
gh run rerun <run id> --failed
```

It publishes only the crates whose version is not yet on crates.io, and the
packages whose version is not yet on npm.
