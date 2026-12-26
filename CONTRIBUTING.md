# Contributing

Issues and pull requests are welcome. `taskstore` is pre-1.0 and the interface
is still settling, so open an issue to align on design before starting a large
change.

## Prerequisites

- Go 1.23+
- Optional tracker CLIs and runtimes for end-to-end tests:
  - [`br`](https://github.com/Dicklesworthstone/beads_rust) (`br-sqlite`)
  - [`bd`](https://github.com/steveyegge/beads) (`bd-dolt`)
  - [`tk`](https://github.com/wedow/ticket) (`tk`)
  - Node.js 22.18+ with `npm ci` inside `testdata/board-local-server` (`board` local backend E2E)

## Running Tests

Run the full test suite (unit, contract, and end-to-end tests) with the race
detector enabled:

```sh
go test -race ./...
```

End-to-end tests invoke real tracker binaries (`br`, `bd`, `tk`) or a local
`@vercel/board` Node server:

- **Locally:** if a tracker binary (`br`, `bd`, or `tk`) or the local
  `@vercel/board` dependency is missing, its E2E test skips automatically.
- **In CI (`CI` env var set):** missing required binaries or packages fail the
  test run instead of skipping.
- **CI coverage:** the `test` job installs `br` and `tk` (plus the local
  `@vercel/board` Node server) and runs
  `go test -race -v -run 'TestE2E(BRSQLite|TK|BoardLocalBackend)' ./...`. A
  separate `bd-dolt-e2e` job installs pinned `bd` v1.3.4 and Dolt v2.7.3 and
  runs `go test -race -count=1 -run 'TestE2EBDDolt' ./...`, so the `bd` E2E
  tests (`TestE2EBDDoltRoundTrip`, `TestE2EBDDoltReadOnlyAndEnvScrub`) run in
  CI too; run them locally with `bd` on `PATH`.

To run all unit and contract tests without tracker binaries installed:

```sh
go test -race -skip '^TestE2E' ./...
```

## Pure-Go and Vet Checks

`taskstore` must stay pure Go with zero CGO dependencies and compile cleanly
across platforms, including the standalone examples:

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build ./... ./examples/...
CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build ./... ./examples/...
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build ./... ./examples/...
go vet ./... ./examples/...
```

Built-in CLI adapters should always shell out to the tracker CLI rather than
opening a tracker's database directly, and HTTP/backend adapters should go
through the backend's protocol API, so each backend retains ownership of its
locks and storage format.

## Commits and Pull Requests

- Start commit subjects with a [gitmoji](https://gitmoji.dev) followed by a
  short imperative summary (for example, `🐛 Handle empty tk listing output`).
- Keep commits small and focused—one logical change per commit.
- Include unit or contract tests for behavior changes, and update `README.md`
  or `PROTOCOL.md` when changing public APIs, capabilities, or protocol
  behavior.
- Verify `gofmt -l .` is empty and `go test -race ./...`, `go vet ./...`, and
  `CGO_ENABLED=0 go build ./...` pass before opening a pull request.

## Releases

Releases are automatic: a merge to `main` that contains a fix or a feature is tagged
and published. Add an entry under `[Unreleased]` in `CHANGELOG.md`, and never pick a
version number. See [`RELEASING.md`](RELEASING.md).
