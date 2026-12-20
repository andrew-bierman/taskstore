# Releasing

Releases are cut by pushing a `vX.Y.Z` tag. The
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

4. Land the changelog update through a pull request, then tag the merge commit
   on `main` and push the tag:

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

The repository starts private. Before tagging `v0.1.0`, finish the
owner-only steps tracked in issue #9:

1. Check the account's GitHub Actions billing. Public repositories run on
   GitHub-hosted runners for free, and both workflows switch from the
   self-hosted runner to `ubuntu-latest` automatically once the repository is
   public.
2. Add the tracking issues to GitHub Project #5. This needs a token with the
   `project` scope (`gh auth refresh -s project`):

   ```sh
   for n in 5 6 7 8 9; do
     gh project item-add 5 --owner andrew-bierman \
       --url "https://github.com/andrew-bierman/taskstore/issues/$n"
   done
   ```

3. Make the repository public:

   ```sh
   gh repo edit andrew-bierman/taskstore --visibility public \
     --accept-visibility-change-consequences
   ```

4. Confirm the next CI run on `main` uses `ubuntu-latest` and passes.
5. Cut `v0.1.0` with the steps above.
