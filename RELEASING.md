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

Before the tag is pushed, run every example's test on the release commit:

```bash
pnpm install --frozen-lockfile
pnpm --dir packages/web exec playwright install chromium-headless-shell
pnpm examples
```

It runs each folder in `examples/` against the packages packed and the binary
built from that commit, and fails if one fails or has no test. CI runs it on
each pull request. Do not push the tag while it fails.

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
a package that exists. So the operator publishes a pre-release of it by hand,
once, and the release's own run publishes the release.

For 0.6.6, after the release PR merges and before its tag is pushed:

1. Check out the release commit cleanly and pack the pre-release from it.
   Packing builds the engine, which needs wasm-pack and the
   `wasm32-unknown-unknown` target. The version is changed only while it is
   packed, and nothing is committed or tagged:

   ```bash
   git fetch origin
   git checkout --detach <release commit>
   git status --porcelain    # empty
   pnpm install --frozen-lockfile
   packed="$(mktemp -d)"
   pnpm --dir packages/web version 0.6.6-rc.0 --no-git-tag-version
   pnpm --dir packages/web pack --pack-destination "$packed"
   git restore packages/web/package.json
   git status --porcelain    # empty
   ```

2. Publish that tarball under the dist-tag `next`:

   ```bash
   pnpm login
   pnpm publish "$packed/smugglr-web-0.6.6-rc.0.tgz" --tag next --access public --no-git-checks
   ```

   `--no-git-checks`, because pnpm publishes from the main branch only and
   this is a detached commit.

3. On npmjs.com, in the settings of `@smugglr/web`, add a trusted publisher:

   - GitHub Actions, organization `rafters-studio`, repository `smugglr`
   - workflow `release.yml`, and no environment
   - allowed actions: `npm publish`, which a new one does not allow by itself

4. Within 2 days, push the release's tag on that same commit. A new trusted
   publisher must publish within 2 days or it expires; one that expired is
   deleted and added again.

   ```bash
   git tag -s v0.6.6 -m "smugglr 0.6.6" <release commit>
   git push origin v0.6.6
   ```

   The run publishes `@smugglr/web` 0.6.6 itself, since only 0.6.6-rc.0 is on
   npm, and that proves the publisher.

No later release needs an operator step.

## The old `smugglr` package on npm

npm's `smugglr` is 0.5.0, the browser library from before the rewrite. Once
a release of `@smugglr/web` is on npm, the operator marks every version of it as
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
