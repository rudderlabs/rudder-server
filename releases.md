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
workflow then publishes the images and opens the deploy pull requests:

| Deployments                        | Deploy PRs in                                                                                                                             |
|------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------|
| staging, multitenant, enterprise   | [rudderstack-operator](https://github.com/rudderlabs/rudderstack-operator/pulls?q=is%3Apr+is%3Aopen+label%3Adeploy-rudder-server)        |
| hosted                             | [rudder-devops](https://github.com/rudderlabs/rudder-devops/pulls?q=is%3Apr+is%3Aopen+%22chore%28release%29%3A+release+server+version%22) |

Merge the staging PR first. Merge the production PRs after the release has been healthy on staging.

## Critical fixes

Merge the fix to `master` and release `master`. The release also carries every feature merged since the last
release, so it is usually a minor version.

## Backports (exception)

Use a release branch only when the fix must not wait for what is on `master`, or when an older release needs it.

1. Create the branch from the release tag, if it does not exist yet:
   `git push origin v1.95.0:refs/heads/release/1.95.x`
2. Merge the fix to `master` first.
3. Cherry-pick it in a pull request to `release/1.95.x` and squash and merge it.
4. release-please opens `chore: release 1.95.1` against `release/1.95.x`. Squash and merge it to release.

Nothing is synced back: `master` already has the fix, and its changelog and version are managed on `master`.

After a backport of the latest release, the next `master` release must not reuse the backported version. If
`master` has only fixes since then, force the version as below.

## Forcing a version

Merge a commit to the branch with a `Release-As` footer, for example an empty commit:

```
chore: release 1.96.0

Release-As: 1.96.0
```

## Images

Each release publishes `rudderlabs/rudder-server` (open source) and `rudderstack/rudder-server-enterprise` with the
tags `X.Y.Z`, `X.Y`, `X` and `latest`. The open source image also gets `1-alpine`.

- To follow every release, use `1-alpine`.
- To stay on a release, use its version tag, e.g. `1.95.0`.
