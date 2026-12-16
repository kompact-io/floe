# Changelog

## Unreleased

- build-info: a vendored copy of floe (no `.git`, or inside another project's repo) no longer
  reruns `floe-build-info` and everything above it on every build; it reports `unknown`. The
  commit is taken from git only in floe's own checkout.
- build-info: the build script reruns on a commit, checkout or ref change, not on source
  edits, and works in linked worktrees. A plain `cargo build` no longer appends `-dirty`
  (the flake still does, from `dirtyRev`).

## 0.1.2

- First prebuilt binary release via GitHub Releases. No API changes.

## 0.1.1

- client: `submit_tx::Error::Rejected` now carries a typed `cause`, plus new `Busy`; map with `Rejection::of`. Breaking for matchers. Deploy the server first.
