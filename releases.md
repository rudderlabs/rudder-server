# Releases

`master` is always releasable. Every release of a new version comes from `master`. We aim for a release every two
weeks, but a release can happen at any time.

## Terms

| Term            | Meaning                                                                                                   |
|-----------------|-----------------------------------------------------------------------------------------------------------|
| release PR      | The open pull request titled `chore: release X.Y.Z` against `master`, with the label `autorelease: pending` ([open release PRs](https://github.com/rudderlabs/rudder-server/pulls?q=is%3Apr+is%3Aopen+label%3A%22autorelease%3A+pending%22)). |
| release master  | Squash and merge the release PR.                                                                          |
| release branch  | A branch named `release/X.Y.x` that patches the released minor `X.Y`.                                     |

## How the version is set

[release-please](https://github.com/googleapis/release-please) updates the release PR after every merge to
`master`. It sets the version, the `CHANGELOG.md` entry and the release notes from the
[conventional commit](https://www.conventionalcommits.org) titles merged since the last release:

| Merged since the last release | Version in the release PR      |
|-------------------------------|--------------------------------|
| one or more `feat`            | next minor, e.g. `1.96.0`      |
| no `feat`                     | next patch, e.g. `1.95.1`      |

Every change merged to `master` ships with the next release. Keep work that is not ready for customers behind a
config flag that is off by default.

## Release master

1. Read the changelog in the release PR. It lists every change that will ship.
2. Make sure that CI on `master` passes.
3. Get an approval on the release PR.
4. Squash and merge the release PR.

The merge creates the tag `vX.Y.Z` and the GitHub release. The
[builds](https://github.com/rudderlabs/rudder-server/actions/workflows/builds.yml?query=event%3Arelease) workflow
then publishes the images.

## Urgent fixes

1. Merge the fix to `master`.
2. Wait for the release-please workflow on `master` to finish. Then read the title of the release PR.
3. If the version in the title is a patch (`X.Y.Z` with `Z` greater than 0), release master. Stop here.
4. If the version is a minor (`X.Y.0`), read the "Features" section of the release PR.
5. In each feature pull request, ask its author: "Can this feature ship now with an urgent fix?"
6. If every author answers yes, release master. Stop here.
7. If one or more authors answer no, use a release branch (next section).

## Release branches

Use a release branch only for a released minor that is older than the minor in the release PR. Example: if the
release PR is `chore: release 1.96.0`, a release branch can patch `1.95`. If the release PR is
`chore: release 1.95.1`, do not create `release/1.95.x`. Release master instead.

1. Compare the minor to patch with the minor in the release PR. If the minor to patch is not older, stop and release
   master.
2. Merge the fix to `master` first.
3. If `release/X.Y.x` does not exist, create it from the latest tag of that minor. Example:
   `git push origin v1.95.2:refs/heads/release/1.95.x`.
4. Open a pull request to `release/X.Y.x` that cherry-picks the fix. Squash and merge it.
5. release-please opens a pull request titled `chore: release X.Y.Z` against `release/X.Y.x`. Squash and merge it.

Do not sync the release branch back to `master`. `master` already has the fix.

## Never do this

- Do not create a release branch to prepare a new minor.
- Do not create prereleases or `-rc` versions.
- Do not create tags or GitHub releases by hand.
- Do not edit `CHANGELOG.md` or `.github/release-please-manifest.json` by hand.
- Do not merge a release PR with a merge commit or a rebase. Use squash and merge.
- Do not push directly to `master` or to a release branch. Use a pull request.

## Forcing a version

Only when a maintainer asks for a specific version (e.g. a new major): merge a commit to `master` with the footer
`Release-As: 2.0.0`. release-please then uses that version in the release PR.

## Images

Each release publishes the `rudderlabs/rudder-server` image on Docker Hub with the tags `X.Y.Z`, `X.Y`, `X`,
`latest` and `1-alpine`.

- To get every release, use `1-alpine`.
- To stay on one release, use its version tag, e.g. `1.95.0`.
