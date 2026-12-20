# Contributing

Issues and pull requests are welcome. The interface is pre-1.0 and still
changing, so open an issue before starting a large change.

## Tests

```sh
go test ./...
```

The full suite includes end-to-end tests that run real tracker CLIs and skip
locally when a binary is not on `PATH` (in CI, missing binaries fail). Install
[`br`](https://github.com/Dicklesworthstone/beads_rust),
[`bd`](https://github.com/steveyegge/beads), and
[`tk`](https://github.com/wedow/ticket) to run them, or run only the unit tests:

```sh
go test -run TestConfig ./...
```

CI runs the unit tests plus `go test -race -run 'TestE2E(BRSQLite|TK)' ./...`.

Keep the library pure Go: `CGO_ENABLED=0 go build ./...` must pass.

## Commits

Start commit subjects with a [gitmoji](https://gitmoji.dev), for example
`🐛 fix: handle empty tk output`.
