# Changelog

All notable changes to `taskstore` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(pre-1.0: minor versions may include breaking API changes).

## [Unreleased]

- `taskstore sync`: a status change at the source no longer overwrites the status of a task its worker holds, such as a deferred one.
- `taskstore sync`: a mirror held for the worker or by the hold now closes with its source, unless its worker is running (#93).
- `taskstore sync`: `release: {label, claimant}` hands labelled tasks to a worker instead of holding them, and accepts the worker's claim.
- `gh-projects`: `query` reads one filtered slice of a project over REST (no GraphQL); it requires `read_only` (#89).
- `taskstore sync`: a held board mirror now takes close (canceling it), and status writes it can never take are reported once instead of on every run.

### Added

- **`taskstore sync` command** (`cmd/taskstore`): YAML config with an owner
  side and a hold assignee for mirrors, dry run by default, `--apply`,
  `--watch`, `--json`, a fingerprinted atomic state file, and a hold check
  that reports `DOUBLE DISPATCH` instead of overriding a mirror's assignee.
  See `docs/sync.md`.
- **`Sync` action detail and policies:** `SyncAction.Changes` (from -> to
  for updates, A/B values for conflicts and drift), `SyncAction.Title` for
  creates, `SyncActionDrift` with `SyncOptions.ReportDrift`,
  `SyncFailOnConflict` / `ErrSyncConflict`, `SyncOptions.PrepareCreate`,
  and `SyncOptions.Checkpoint` (called after each successful create/adopt).

- **`files` adapter** (`AdapterFiles`, `Config.Files`): one JSON file per
  task in a directory (`<path>/.tasks` by default, or `files.dir`), with the
  `Task` model as the on-disk record. No dependencies, no daemon, no
  subprocess. Mutations are read-modify-write under an exclusive `.lock`
  file (flock on Unix) and written atomically via temp file + rename, so
  concurrent claimers across processes see exactly one winner. Supports
  every `TaskStore` operation except delete; `Revision` hashes the task
  files. Local-only (`CrossHostClaim: false`).
- **Protocol gaps noted for `stop` / `retry` / hooks:** neither `TaskStore`
  nor protocol v1 defines them, so no private paths were added. Proposed
  additive v2 shape: `stop_task` / `retry_task` RPCs with capability flags
  (plus `TaskStore.Stop` / `TaskStore.Retry`), and an optional `hooks` /
  `on_event` notification mechanism. See README, "Files Adapter".

- **`Sync` reconciles two `TaskStore` values in both directions,** for example a
  GitHub Projects board and an Omnigent project. The pairing and the last
  synced values live in a caller-persisted `SyncState`, so neither store needs
  metadata support. Each field (title, description, and status by default;
  priority opt-in) is merged against the value that side held after the
  previous run; conflicts follow `SyncOptions.Conflict` (`SyncPreferA`,
  `SyncPreferB`, `SyncPreferNewer`, `SyncSkipConflicts`). `SyncOptions` also
  offers `Direction` for one-way sync, `Match` / `SyncMatchTitle` to adopt
  existing pairs, `Select`, `MaxCreates`, and `DryRun`. Per-task failures are
  reported on `SyncResult.Actions` (`SyncResult.Err`) and retried on the next
  run.
- **`omnigent` adapter** (`AdapterOmnigent`, `Config.Omnigent`) for the Omnigent
  Factory HTTP tickets API.
- **`gh-projects` adapter** (`AdapterGHProjects`, `Config.GHProjects`) for
  GitHub Projects v2 through the `gh` CLI.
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
- **Optional board claim store (`BoardClaimStore`, `BoardConfig.ClaimStore`):**
  - Claim credentials (`{epoch, token}`) can live outside the process so
    `Heartbeat`, `Release`, and `Close` work across processes and `Board`
    instances sharing a board. Implementations must be safe for concurrent use,
    and the highest `Epoch` wins.
  - A nil `ClaimStore` keeps the previous in-memory behaviour.
  - `FileBoardClaimStore` (`NewFileBoardClaimStore(path)`) provides a durable
    JSON-file store with cross-process locking, atomic `0o600` writes,
    highest-epoch CAS, matching-epoch deletes, and expired-lease pruning.
  - `BoardAPIError.RetryAfter` parses RFC 9110 `Retry-After` delta-seconds and
    HTTP-date values from board HTTP error responses.
- **`Config.CLIArgs` (`cli_args` in YAML/JSON) passes extra arguments to the
  `br`, `bd`, and `tk` CLIs:** each element is handed to the tracker CLI
  verbatim as one argv element — immediately before the adapter's trailing
  `--json` for the `br` and `bd` JSON invocations, and at the very end of argv
  for `bd --readonly export` and for every `tk` invocation. The adapters'
  minimal capability probes (`br --version`, `bd --version`, `tk help`) never
  receive them. Adapter construction fails with an error matching
  `ErrInvalidConfig` on a non-empty `CLIArgs` when `Config.ReadOnly` is true, on
  any element containing a NUL byte, and on any element duplicating a flag the
  adapter appends itself: `--json`, `--actor`, and `--lock-timeout` (the last
  in both its bare and `--lock-timeout=VALUE` forms). `--readonly` and
  `--no-auto-import` are accepted, because the adapters add them only in
  read-only mode, where `CLIArgs` is rejected anyway. Empty and nil values
  change nothing.
- **`bd-dolt-e2e` CI job:** a separate workflow job installs pinned Dolt v2.7.3
  and `bd` v1.3.4 release artifacts and runs
  `go test -race -count=1 -run 'TestE2EBDDolt' ./...`, so the `bd` end-to-end
  tests, which previously ran only on developer machines, run on every pull
  request and push to `main`.
- **`Config.BRLockTimeout` (`br_lock_timeout` in YAML/JSON) sets the SQLite
  busy/write-lock timeout the `br-sqlite` adapter passes to `br`** as
  `--lock-timeout <milliseconds>`, truncated to whole milliseconds; every other
  adapter ignores it. Values `<= 0` keep the previous 5 second default, so an
  unset field leaves argv unchanged, and a positive value below 1ms cannot be
  expressed in `br`'s whole-millisecond granularity and is rejected with
  `ErrInvalidConfig` by `NewBRSQLite` before any subprocess is spawned.
  `Config.CLIArgs` cannot override it: `--lock-timeout`, in both the bare and
  `--lock-timeout=VALUE` forms, is an adapter-owned flag.
- **`BoardConfig.LabelPrefix` (`board.label_prefix`) and
  `BoardConfig.MetadataPrefix` (`board.metadata_prefix`) override the board
  label-key namespaces,** which default to `label.` for bare task tags and
  `meta.` for task metadata; the three `taskstore.*` keys stay reserved.
  `NewBoard` (and therefore `NewBoardWithBackend`) validates both with
  `ErrInvalidConfig` before any backend or HTTP client is built: a prefix must
  not be whitespace-only (an empty string still means "default"), must contain
  no whitespace, control character, or `=`, must not start with `taskstore.`,
  must satisfy the `@vercel/board` label-key rules, must be at most 52
  characters so prefix+slug still fits the 64-character label-key limit, and the
  two resolved prefixes must differ. Labels in namespaces the adapter does not
  own are left untouched and surface as plain board labels.

### Changed

- **`omnigent` adapter hardening:**
  - Redirects are never followed (a followed redirect turned a write into a
    body-less GET that reported success), and an injected `HTTPClient` without
    a timeout now gets `Config.Timeout`.
  - `NewOmnigent` rejects a URL carrying credentials (and no longer echoes the
    URL in the error), a `project_id` of `.` or `..`, and `Content-Type`, `Accept`,
    or blank keys in `Headers` (plus `Authorization` when a token is set).
  - Ticket IDs that would change the request path (`.`, `..`, `/`, `\`, `?`,
    `#`, control characters) fail with `ErrInvalidConfig` before any request.
  - A 2xx `Get` or `Create` response with no ticket `id` is an `*AdapterError`
    instead of an open, unclaimed task.
  - A pagination cursor that loops back to an earlier page is an error instead
    of up to 1000 requests.
  - `AddLabel`, `RemoveLabel`, and `CreateInput.Labels` reject the label keys
    the adapter stores task fields in (`kind`, `assignee`, `priority`,
    `deferred`, `blocked`, `needs-human`), which could steal or drop a claim;
    a malformed create label is an error instead of being dropped.
  - `Release` on a closed ticket returns `ErrNotOwner` instead of reopening it,
    and `Claim` returns `ErrLostRace` (after moving the ticket back) when the
    server did not apply the assignee.
  - A `deferred` label whose timestamp has passed no longer keeps the ticket
    deferred. `Update` sends one `deferred` operation when `DeferUntil` is
    combined with a status, and rejects `ClearDefer` with `Status: deferred`.
  - Non-JSON error bodies are truncated to 256 bytes in error messages.
- **`gh-projects` adapter hardening:**
  - An item ID that belongs to another project is `ErrNotFound`; it could
    previously be retitled, commented on, or closed.
  - `Claim` checks the board has an in-progress option, then assigns the actor
    before moving the card, so a login GitHub refuses to assign no longer
    leaves the card in progress with no owner.
  - `Release` on a closed item returns `ErrNotOwner` instead of reopening the
    issue.
  - `Close` posts the reason comment last, so a retry after a failed close does
    not post it twice.
  - `List` and `Ready` skip redacted items; pull-request items are read with
    their title and state (`Type: "pull_request"`, merged reads as closed).
  - `Create` fails with an `*AdapterError` when GitHub returns no item ID, and
    names the created issue when adding it to the project fails.
  - `NewGHProjects` rejects `repo` values outside `owner/repo` with plain name
    characters (including `gh`'s `{owner}/{repo}` placeholders) and
    `status_map` entries with a blank option name or an unknown status.
  - When neither the user nor the organization lookup finds the project, the
    error reports both. Comment listing errors at the page cap instead of
    returning a partial list. Items read up to 100 labels and 50 field values.
- **`UpdateInput.Status` is validated before any tracker CLI is spawned**
  (`br-sqlite`, `bd-dolt`, `tk`): `validateStatusInput` rejects a status that is
  empty or whitespace-only, contains whitespace or a control character, starts
  with `-` (the tracker CLI would parse it as an argv flag), or is longer than
  64 bytes. The rejection wraps `ErrInvalidConfig` and is reported before the
  adapter spawns a subprocess, so a bad status can no longer partially apply
  the other fields of the same `UpdateInput`. Well-formed statuses outside the
  six normalized constants still pass through, because `bd` supports
  user-configured statuses (`bd config set status.custom`) and `br` stores
  status strings verbatim. This is a deliberate tightening: `br-sqlite`
  previously handed multi-word statuses such as `"in progress"` straight to
  `br update -s`, which stored them verbatim.
- **`bd` failure classification moved to `mapBDError`:** a status `bd` refuses
  (an `invalid status` rejection) now maps to `ErrUnsupported` with bd's
  message preserved, so callers can branch on it and still read bd's list of
  built-in statuses. `lost_race`, `not_found`, and `not_owner` keep precedence.
- `Update` with `Status: open` on a task the board still shows as `claimed`
  with an expired lease evicts the stale local claim and returns an error
  matching `ErrLostRace` instead of silently reporting success.
- **The `.beads` lookup that `Revisioner` fingerprinting reads is anchored to
  the repository and bounded by `Config.MaxParentWalk` (`max_parent_walk` in
  YAML/JSON):** with the default `0`, the repository root is the nearest
  directory from `Path` upward holding a `.git` entry (a directory, or a file,
  so a linked git worktree counts), every directory from `Path` up to and
  including that root is searched and nothing above it, and when no `.git` entry
  exists anywhere up to the filesystem root only `Path` itself is searched. A
  positive value searches `Path` plus at most that many parents, still stopping
  after a directory holding `.git`; a negative value restores the previous
  unbounded walk to the filesystem root. A `.beads/redirect` target resolving
  outside the searched directories is rejected, with containment compared
  lexically rather than by resolving symlinks, and `BEADS_DIR` / `BEADS_DB`
  still name a store explicitly and are never bounded. The default changes what
  an existing caller resolves: an ancestor `.beads` above the repository root —
  or any ancestor at all when no repository boundary exists — is no longer
  fingerprinted, so `Revision()` reports `ErrUnsupported` there. Set
  `max_parent_walk: -1` to restore the previous behaviour. The bound is wired
  through `NewBRSQLite` and `NewBDDolt`.
- **`br-sqlite` and `bd-dolt` reject values the CLIs would misread:** labels
  containing a comma and task IDs starting with `-` return `ErrInvalidConfig`.
  Claiming a blocked `br` task returns `ErrLostRace`.
- **`Release` on a closed `br` or `bd` task returns `ErrNotOwner`** instead of
  reopening the task.
- **`Release` on a `br` or `bd` task nobody has claimed returns `ErrNotOwner`**
  instead of moving a blocked or deferred task back to open.
- **`br-sqlite` and `bd-dolt` task IDs must match exactly:** a partial ID
  returns `ErrNotFound`. The CLIs expand `bd-a1` to `bd-a1f`, so a stale or
  mistyped ID could read, edit, or close another task. Calls that did not read
  the task before now run one extra `show` per ID.
- **`tk` `AddComment` rejects a blank body with `ErrInvalidConfig`;** it used to
  report success for a comment that never read back.
- **The `command` adapter sends `Unlimited: true` for a negative
  `ListQuery.Limit`,** which means no cap, as it does for zero.
- **`tk` task IDs must match exactly:** partial IDs, globs, and paths return
  `ErrNotFound`. `Create` rejects values a ticket file cannot store with
  `ErrInvalidConfig`, and an unstorable status returns `ErrUnsupported`.
- **`Revision` returns `ErrUnsupported`** when `.beads/redirect` points outside
  the searched directories.
- **`gh-projects` maps GitHub's `FORBIDDEN` errors to `ErrNotOwner`,** and
  `Release` removes only the actor, leaving other assignees in place.
- **`board` label and metadata values are limited to 256 characters,** not
  bytes, and invalid UTF-8 is rejected with `ErrInvalidConfig`.

### Fixed

- **Blank comment bodies and labels are rejected by every adapter.** `br-sqlite`,
  `bd-dolt` and command adapters used to forward a blank `AddComment` body, and
  a blank `AddLabel`/`RemoveLabel` label, to the CLI or subprocess; they now
  fail with `ErrInvalidConfig` first, like `tk`, `board`, `gh-projects` and
  `omnigent`.
- **`tk` rejects flag-like IDs and no longer re-notes closed tickets.** An ID
  starting with `-` fails with `ErrInvalidConfig` before `tk show` runs, and
  `Close` on an already closed ticket is a no-op, as with `br` and `bd`,
  instead of appending another "Close reason" note.

- **`LoadConfig` accepts duration strings in JSON files:** `"timeout": "30s"`,
  `"br_lock_timeout": "2s"`, and `"board": {"lease": "5m"}` now load as they do
  from YAML instead of failing with `ErrInvalidConfig`; integer nanoseconds still
  work.
- **Board HTTP errors stay valid UTF-8:** a long non-JSON error body is cut on a
  rune boundary instead of mid-character.
- **`command` adapter guarded mutations use the task's current state:** guarded
  `rename_task` / `move_task` calls now read the task with `dispatchable` and
  send its current `status` and `assignee` as `if_status` / `if_assignee`
  instead of hardcoding `"open"` / `""`, so `Update` (title), `AddLabel`, and
  `RemoveLabel` work on claimed, in-progress, and assigned tasks. A state
  change between that read and the write still returns `ErrLostRace`, and a
  failed guard read (for example `ErrNotFound`) propagates without sending a
  mutation. Each guarded mutation costs one extra `dispatchable` call.
- **`command` adapter `Create` forwards the optional params:** `create_task`
  now receives `description`, `type`, `priority`, and `assignee` when the
  matching `CreateInput` field is set; previously they were dropped.
- **`command` adapter decodes `Type`:** `rpcIssue` reads the `Type` field, so
  protocol responses populate `Task.Type`.
- The `board` adapter honours `Config.MaxOutputBytes` for board responses
  (`BoardHTTPConfig.MaxOutputBytes`, default `DefaultMaxOutputBytes`); an
  oversized response fails with an error matching `ErrOutputLimit` while
  remaining a `board_api` `*AdapterError`.
- Setting an `Assignee` on a board whose `GET /me` reports no principal no
  longer fails: the validated raw assignee is passed through, and
  `matchesAssignee` reports a mismatch instead of an error.
- **`ErrOutputLimit` no longer names subprocesses in its message:** the sentinel
  text is now the path-neutral `output limit exceeded`, because the `board`
  adapter's HTTP backend reports the same sentinel when a board response
  exceeds its byte cap. Matching with `errors.Is` is unchanged.
- **`Sync`:**
  - Tombstoned tasks are treated as deleted, and a restored task resumes
    syncing.
  - Titles that differ only in surrounding space no longer create duplicates.
  - A create that failed halfway has its missing description and priority filled
    in on the next run.
  - One field a store rejects no longer blocks the task's other fields.
  - A retry under `SyncPreferNewer` keeps the side that originally won.
  - A run limited by `SyncOptions.Fields` no longer discards pending edits to the
    fields it leaves out.
  - A store error whose type is not comparable no longer panics.
- **`br-sqlite` and `bd-dolt`:**
  - Values starting with `-` are stored as text. A `br` comment such as `--help`
    was lost, and `-f<path>` posted that file's contents.
  - `br`: descriptions can be shortened or cleared, `Claim` and `Update` return
    the full task, a lost claim race is `ErrLostRace`, a deleted task is
    `ErrNotFound`, closing twice succeeds, and a missing workspace is no longer
    `ErrNotFound`.
  - `bd`: `Ready` is no longer capped at 100 tasks, non-string metadata no
    longer breaks reads, labels containing quotes work, and a "not claimable"
    refusal is `ErrLostRace`. A database missing from the Dolt server is an
    `*AdapterError` instead of `ErrNotFound` for the task.
- **`tk`:**
  - `List` returns every closed ticket instead of only those among the 100 most
    recent files.
  - Descriptions no longer include sections that `tk show` appends, and each
    note is its own comment with `CreatedAt`.
  - Removing a dependency no longer corrupts IDs that contain it. Empty
    `.tickets` directories, titles starting with `-`, and frontmatter that is
    not valid YAML are handled.
  - `Ready` no longer returns tickets that are already in progress, unless
    `ListQuery.Statuses` asks for them, and a ticket deleted while `List` or
    `Ready` runs is skipped instead of failing the call.
- **`command`:** a program that exits 0 but leaves a background process running
  counts as successful, and responses missing the task `id` or `result` are
  `tracker_response` errors. A missing shell tool is no longer `ErrNotFound`.
- **`gh-projects`:** forced-color and forced-TTY variables no longer corrupt
  `gh` output, draft edits send only changed fields, items repeated across pages
  are listed once, up to 100 fields are read, and status option IDs are
  refreshed when GitHub reports them as unknown.
- **`omnigent`:** `Close` works with a reason the server rejects as too short,
  claims match assignees returned as role names or IDs, and custom end stages
  read as closed.
- **`board`:**
  - Retrying `Close` after its response was lost returns nil when that claim
    completed the task, instead of `ErrLostRace`.
  - A `Heartbeat` racing `Release` or `Close` on the same `Board` no longer
    restores the finished claim.
  - Credentials and configured headers are no longer forwarded to another host,
    or from https to http, when a custom `HTTPClient` follows redirects.
  - Descriptions keep the indentation of their first line.

## [0.1.0] - 2026-12-20

Prepared as the first public release, but never tagged. `v0.2.0` is the first
published version and contains everything below.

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
    `PROTOCOL.md`, `SECURITY.md`, `CONTRIBUTING.md`, MIT `LICENSE`, adapter
    contract tests, and CI end-to-end suites for `br`, `tk`, and the local
    `board` backend only — CI installs `br` and `tk` (plus the local
    `@vercel/board` Node server) and runs `go test -race -v -run 'TestE2E(BRSQLite|TK|BoardLocalBackend)' ./...`,
    so the `bd` E2E tests never run there.

[Unreleased]: https://github.com/andrew-bierman/taskstore/releases
[0.1.0]: https://github.com/andrew-bierman/taskstore/releases/tag/v0.2.0
