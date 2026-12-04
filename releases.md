# Releases

`master` is always releasable. A release is the merge of one pull request, and it can happen at any time. We aim
for a release every two weeks.

## How it works

[release-please](https://github.com/googleapis/release-please) keeps a pull request titled `chore: release X.Y.Z`
open against `master` ([open release PRs](https://github.com/rudderlabs/rudder-server/pulls?q=is%3Apr+is%3Aopen+label%3A%22autorelease%3A+pending%22)).
Every merge to `master` updates it: the version, the `CHANGELOG.md` entry and the release notes.

The version comes from the [conventional commit](https://www.conventionalcommits.org) titles merged since the last
release:

| Merged since the last release | Next version     |
|-------------------------------|------------------|
| at least one `feat`           | minor (`1.95.0`) |
| only `fix`, `chore`, …        | patch (`1.94.5`) |

Anything merged to `master` ships with the next release. Work that is not ready for customers stays behind a config
flag that is off by default.

## Releasing

1. Open the release PR and read its changelog. It lists what will ship.
2. Check that CI on `master` is green.
3. Approve and **squash and merge** it.

The merge tags `vX.Y.Z` and creates the GitHub release. The [builds](https://github.com/rudderlabs/rudder-server/actions/workflows/builds.yml?query=event%3Arelease)
workflow then publishes the images.

## Urgent fixes

Merge the fix to `master`, then:

1. If the release PR lists no features, release `master`. It is a patch.
2. If it lists features, ask their authors whether they are safe to ship with an urgent fix, e.g. because they are
   behind a config flag that is off by default. If they all agree, release `master`.
3. Otherwise, release the fix from a release branch (below).

## Release branches (exception)

A release branch patches a released minor that is older than the version in the open release PR. With
`chore: release 1.96.0` open, `release/1.95.x` can patch `1.95`. With `chore: release 1.95.1` open, release `master`
instead. Never cut a release branch from `master` to prepare a new release: new releases always come from `master`.

1. Create the branch from the release tag, if it does not exist yet:
   `git push origin v1.95.0:refs/heads/release/1.95.x`
2. Merge the fix to `master` first.
3. Cherry-pick it in a pull request to `release/1.95.x` and squash and merge it.
4. release-please opens `chore: release 1.95.1` against `release/1.95.x`. Squash and merge it to release.

Nothing is synced back: `master` already has the fix, and its changelog and version are managed on `master`.

## Forcing a version

To release a version other than the one release-please picked, e.g. a new major, merge a commit with a
`Release-As: 2.0.0` footer.

## Images

Each release publishes the `rudderlabs/rudder-server` image on Docker Hub with the tags `X.Y.Z`, `X.Y`, `X`,
`latest` and `1-alpine`.

- To follow every release, use `1-alpine`.
- To stay on a release, use its version tag, e.g. `1.95.0`.
