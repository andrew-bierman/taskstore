# Releasing

Nobody picks a version number or pushes a tag. When a merge to `main` contains a
fix or a feature, [version.yml](.github/workflows/version.yml) waits for CI to
pass on that commit, tags it with the next `vX.Y.Z`, and starts the
[Release workflow](.github/workflows/release.yml) on the tag. That workflow
re-runs `gofmt`, `go vet`, and the unit and contract tests, then publishes a
GitHub release. Its notes are the `[Unreleased]` entries of `CHANGELOG.md` that
were added since the tag before, or the merged pull requests when there are none.

The Go module proxy serves the version once the tag is public; no other
publishing step is needed.

- A feature or a breaking change raises the minor number, and any other change
  that ships raises the patch. Merges with only docs, tests or CI commits release
  nothing. The commit subjects decide: see the
  [table](https://github.com/andrew-bierman/.github#versionyml).
- In each pull request, add user-visible changes under `## [Unreleased]`. Do not
  add a version heading.
- To choose the next number yourself, raise `start` in
  [version.json](.github/version.json) in a pull request.
- If CI fails on `main`, rerun it and then rerun the failed Version job, or merge
  a fix: the next tag covers both merges.
- Never move or delete a tag. The module proxy keeps the first version it sees,
  so ship a fix as the next version instead.

To check a release, ask the module proxy for it, which also makes `pkg.go.dev`
pick it up:

```sh
curl -fsS https://proxy.golang.org/github.com/andrew-bierman/taskstore/@v/vX.Y.Z.info
```
