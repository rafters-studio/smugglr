#!/usr/bin/env bash
# Publishes smugglr, @smugglr/zustand and @smugglr/nanostores to npm for the
# tag in GITHUB_REF_NAME, from release.yml. pnpm authenticates with npm
# trusted publishing, so there is no token here.
set -euo pipefail
cd "$(dirname "$0")/.."

# The folders in packages/; the first is smugglr.
packages="web zustand nanostores"

# Refuse before anything is published: the tag must name every version.
for package in $packages; do
  release="$(jq -r '.name + "@" + .version' "packages/$package/package.json")"
  if [ "$GITHUB_REF_NAME" != "v${release##*@}" ]; then
    echo "::error::tag $GITHUB_REF_NAME does not match $release"
    exit 1
  fi
done

on_npm() {
  [ "$(pnpm view "$1" version 2> /dev/null)" = "${1##*@}" ]
}

# A package whose version is already on npm counts as published, so a run
# that failed partway can be re-run and publishes only what is missing. A
# lookup that fails counts as not published: the publish is attempted, and
# when npm refuses it, a second lookup says whether the version was there.
# One that fails does not stop the others; the job fails at the end.
failed=0
for package in $packages; do
  release="$(jq -r '.name + "@" + .version' "packages/$package/package.json")"
  if on_npm "$release"; then
    echo "$release already on npm, skipping"
    continue
  fi

  echo "publishing $release"
  if pnpm --dir "packages/$package" publish --no-git-checks; then
    continue
  fi
  if on_npm "$release"; then
    echo "$release was already published; treating as success"
    continue
  fi
  echo "::error::publish failed for $release"
  failed=1
done
exit "$failed"
