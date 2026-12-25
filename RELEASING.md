# Releasing

Releases are cut by merging a new `CHANGELOG.md` version to `main`. The
[Auto Release workflow](.github/workflows/auto-release.yml) waits for CI to pass
on the merged commit, creates the `vX.Y.Z` tag, and starts the release. The
[Release workflow](.github/workflows/release.yml) re-runs `gofmt`, `go vet`,
and the unit and contract tests, then publishes a GitHub release whose notes
are the matching `CHANGELOG.md` section. Tags with a pre-release suffix such as
`v0.2.0-rc.1` are published as GitHub pre-releases.

The Go module proxy serves the version once the tag is public; no other
publishing step is needed.

## Cutting a release

1. Make sure `main` is green in CI and your checkout is up to date:

   ```sh
   git switch main && git pull --ff-only
   ```

2. In `CHANGELOG.md`, rename `## [Unreleased]` to `## [X.Y.Z] - YYYY-MM-DD`,
   add a fresh empty `## [Unreleased]` heading above it, and update the link
   references at the bottom of the file:

   ```markdown
   [Unreleased]: https://github.com/andrew-bierman/taskstore/compare/vX.Y.Z...HEAD
   [X.Y.Z]: https://github.com/andrew-bierman/taskstore/releases/tag/vX.Y.Z
   ```

   For later releases, link `[X.Y.Z]` to `compare/vPREV...vX.Y.Z` instead.

3. Check that the release notes extract cleanly:

   ```sh
   ./scripts/changelog-notes.sh X.Y.Z
   ```

4. Land the changelog update through a pull request. Auto Release tags the merge
   commit once CI passes. If CI fails, fix or rerun it, then rerun the failed
   Auto Release job.

   Tagging by hand still works:

   ```sh
   git switch main && git pull --ff-only
   git tag -a vX.Y.Z -m "vX.Y.Z"
   git push origin vX.Y.Z
   ```

5. Confirm the release appeared under
   [Releases](https://github.com/andrew-bierman/taskstore/releases), then ask
   the module proxy for it so `pkg.go.dev` picks it up:

   ```sh
   curl -fsS https://proxy.golang.org/github.com/andrew-bierman/taskstore/@v/vX.Y.Z.info
   ```

If the workflow fails before publishing, fix the problem on `main`, delete the
tag (`git push --delete origin vX.Y.Z && git tag -d vX.Y.Z`), and tag again.
Never move a tag after the module proxy has fetched it: the proxy caches the
first version it sees, so ship the fix as the next patch version instead.

## First public release (v0.1.0)

The repository is public. Both [CI](.github/workflows/ci.yml) and the
[Release workflow](.github/workflows/release.yml) select `ubuntu-latest`
whenever the repository is public, so they already run on GitHub-hosted
runners; no workflow or repository setting needs to change.

`CHANGELOG.md` already contains the `## [0.1.0] - 2026-12-20` section that the
Release workflow publishes. What is left is to tag it:

1. Confirm the latest CI run on `main` is green.
2. Run `gh workflow run auto-release.yml`. It tags the latest commit on `main` with
   the top `CHANGELOG.md` version when that version has no tag yet. (The section is
   already on `main`, so no merge will trigger it.)
