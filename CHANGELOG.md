# Changelog

All notable changes to `taskstore` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(pre-1.0: minor versions may include breaking API changes).

## [Unreleased]

### Added

- **Hosted Vercel Board support in the `board` adapter:**
  - `BoardConfig.Name`, `BoardConfig.Team`, and `BoardConfig.API` resolve the
    hosted mount `https://api.vercel.com/v1/messageboard/boards/<board>` (plus
    `?teamId=` / `?slug=`) when no `Board.URL` / `BOARD_URL` is configured;
    opting in requires `Name` or `Team` (or `BOARD_NAME` / `BOARD_TEAM` /
    `VERCEL_ORG_ID`).
  - `BoardHTTPBackend` now accepts a board URL carrying a query string, preserves
    those parameters on every request, and rejects base query keys the adapter
    sets itself (`channel`, `state`, `label`, `after`, `limit`).
  - Token resolution falls back to `BOARD_TOKEN` and then `VERCEL_AUTH_TOKEN`
    (never `VERCEL_TOKEN`).

## [0.1.0] - 2026-12-20

Initial public release (`v0.1.0`).

### Added

- **Core `TaskStore` interface and config loader:**
  - Backend-neutral Go interface covering task listing, ready queries, CRUD,
    claiming/leasing (`Claim`, `Release`, `Heartbeat`), closing, dependencies,
    labels, comments, and key-value metadata.
  - YAML and JSON configuration loading (`LoadConfig`, `ResolveConfig`, `Open`)
    with pure-Go (`CGO_ENABLED=0`) execution and process-group cleanup on Unix.
  - Runtime capability discovery (`Capabilities`) and normalized sentinel/typed
    errors (`ErrNotFound`, `ErrLostRace`, `*LostRaceError`, `ErrNotOwner`,
    `ErrFrozen`, `ErrUnsupported`, `ErrInvalidConfig`, `ErrReadOnly`,
    `ErrOutputLimit`, `*AdapterError`).
- **Five built-in adapters:**
  - `br-sqlite` (`AdapterBRSQLite`, default): delegates to `beads_rust` (`br`),
    including `BlockedBy` hydration on `List` and bulk comment hydration.
  - `bd-dolt` (`AdapterBDDolt`): delegates to classic Beads (`bd`) on Dolt.
  - `tk` (`AdapterTK`): delegates to `wedow/ticket` (`tk`) Markdown+YAML files.
  - `board` (`AdapterBoard`): speaks the `@vercel/board` (`0.87.1`) protocol
    over HTTP (`BOARD_URL` / `BOARD_TOKEN` + optional Cloudflare Access or
    static headers) or direct Go `BoardBackend` injection.
  - `command` (`AdapterCommand`): executes any external program speaking
    [taskstore Command Protocol v1](PROTOCOL.md) over `stdin`/`stdout`.
- **Cheap store-level change detection (`Revisioner`):**
  - Optional `Revisioner` interface (`Revision(ctx) (string, error)`) and
    `Capabilities.Revision` flag implemented with zero subprocesses on
    `br-sqlite`, `bd-dolt` (local Dolt), and `tk`, and via the optional
    `revision` RPC on `command`.
- **Bulk read & comment hydration:**
  - Extended `Task` fields (`Design`, `Notes`, `AcceptanceCriteria`,
    `Comments`), `ListQuery.IncludeComments`, and `Capabilities.BulkComments`
    for reading full task context without N per-task subprocess calls.
- **Embedding isolation & resource bounds:**
  - `Config.ReadOnly` (fail-closed `ErrReadOnly` across all adapters, read-only
    subcommand/RPC allow-lists, and `--readonly` / `--no-auto-import` flags).
  - `Config.Env`, `Config.EnvAllow`, and `Config.EnvScrub` applied consistently
    to subprocess environments, bare-binary `PATH` resolution, `Revision()`
    discovery, and `board` env fallbacks.
  - `Config.MaxOutputBytes` (default `DefaultMaxOutputBytes`, 16 MiB) and 1 MiB
    `stderr` cap with deterministic `ErrOutputLimit` reporting.
- **Documentation, examples, and verification:**
  - Full GoDoc coverage, runnable examples (`example_test.go`,
    `examples/beads-migration`, and pure-stdlib `examples/custom-adapter`),
    `PROTOCOL.md`, `SECURITY.md`, `CONTRIBUTING.md`, MIT `LICENSE`, and
    adapter contract + real backend E2E test suites in CI.

[Unreleased]: https://github.com/andrew-bierman/taskstore/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/andrew-bierman/taskstore/releases/tag/v0.1.0
