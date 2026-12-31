# Built-in Adapters Guide

`taskstore` exposes one backend-neutral `TaskStore` interface over seven built-in
adapters. Pick the adapter that matches where your tasks already live; callers
can switch backends without changing worker code. This guide covers when to use
each adapter, configuration, capability differences, identifier and status
rules, error handling, and operational hardening.

## Adapter matrix

| Adapter kind | Go type | Transport | Best for |
| --- | --- | --- | --- |
| `br-sqlite` (default) | `*BRSQLite` | `br` CLI subprocess (SQLite-backed) | Local beads_rust repositories, offline development, single-host workers |
| `bd-dolt` | `*BDDolt` | `bd` CLI subprocess (Dolt-backed) | Classic Beads workspaces, versioned Dolt task databases |
| `tk` | `*TK` | `tk` CLI subprocess | Existing `wedow/ticket` markdown repositories |
| `command` | `*Command` | Executable speaking command protocol v1 over JSON stdio | Any custom or proprietary tracker, language-agnostic integrations |
| `board` | `*Board` | `@vercel/board` HTTP API or injected `BoardBackend` | Shared team boards, hosted Vercel Board / Boardwalk / board-beads |
| `omnigent` | `*Omnigent` | Omnigent Factory HTTP tickets API | Omnigent projects and HTTP ticket workflows |
| `gh-projects` | `*GHProjects` | `gh` CLI GraphQL/REST against GitHub Projects v2 | GitHub Projects planning boards and repository issues |

All adapters validate configuration in their constructors and return errors
matching `ErrInvalidConfig`. `Open(cfg)` dispatches on `Config.Adapter` after
applying defaults (`br-sqlite`, `Path="."`, `Timeout=30s`,
`MaxOutputBytes=16 MiB`). `LoadConfig(path)` reads the same settings from a YAML
or JSON file with a top-level `task_store` object.

## Common configuration

These `Config` fields apply across adapters where meaningful:

- `Adapter` — adapter kind; empty means `br-sqlite`.
- `Path` — workspace/repository directory (default `.`).
- `Binary` — override the executable for CLI adapters (`br`, `bd`, `tk`, `gh`).
- `Command` — executable plus argv for the `command` adapter.
- `CLIArgs` — extra argv passed verbatim to `br`, `bd`, or `tk` after the
  adapter's positional arguments and flags. Elements containing NUL bytes or
  duplicating adapter-owned flags (`--json`, `--actor`, `--lock-timeout`) are
  rejected. `CLIArgs` is rejected with `ErrInvalidConfig` when `ReadOnly` is
  true.
- `Actor` — worker identity used for attribution, claims, releases, and
  heartbeats where the backend supports them.
- `Timeout` — per-invocation subprocess or HTTP deadline.
- `ReadOnly` — blocks every mutating method with `ErrReadOnly` before touching
  the backend, and enables backend read-only modes (`--readonly` for `bd-dolt`,
  `--no-auto-import` for `br-sqlite`).
- `Env`, `EnvAllow`, `EnvScrub` — control the subprocess environment. `EnvAllow`
  and `EnvScrub` accept exact names or trailing-`*` prefixes.
- `MaxOutputBytes` — stdout/HTTP body cap; exceeding it fails with
  `ErrOutputLimit`.
- `MaxParentWalk` — bounds upward `.beads` discovery for revision
  fingerprinting.
- `BRLockTimeout` — SQLite busy timeout passed to `br` as
  `--lock-timeout <ms>` (default 5s). Positive values below 1ms are rejected.
- Adapter-specific blocks: `Board`, `Omnigent`, and `GHProjects`.

Secrets should come from the environment or a secret manager rather than being
committed in config files. Adapters never print tokens or credential-bearing
URLs in validation errors.

## `br-sqlite` (`BRSQLite`)

Shells out to the beads_rust `br` CLI and supports local SQLite task
repositories. It is the default adapter.

- **Capabilities**: atomic claims, cross-host claims, metadata, mutable labels,
  dependencies, comments, and revision fingerprinting. Tombstoned tasks are
  reported as `ErrNotFound` (`is deleted`).
- **Configuration**: `Path`, `Binary` (default `br`), `Actor`, `CLIArgs`,
  `BRLockTimeout`, `Env*`, `ReadOnly`.
- **Read-only mode**: appends `--no-auto-import`; mutation guard rejects writes
  with `ErrReadOnly`. Bulk dependency/comment hydration reads the JSONL export
  reported by `br` without opening SQLite itself.
- **Hardening**:
  - Transient SQLite locks (`SQLITE_BUSY`, `SQLITE_LOCKED: database table is
    locked`, `database is locked`, lock files, temporary unavailability) are
    retried with bounded attempts and jittered backoff, honoring context
    cancellation.
  - Non-transient database failures such as `SQLITE_READONLY`, malformed/corrupt
    databases, WAL failures, and missing workspace/database files are not
    retried and are never misclassified as `ErrNotFound` merely because the
    message lacks a structured code.
  - Malformed JSONL lines from bulk export are skipped rather than failing the
    entire hydration pass.
  - Task IDs are strict single argv elements: surrounding whitespace,
    embedded whitespace/control characters, leading `-`, and empty IDs are
    rejected before spawning `br`. Path/URL delimiters (`/ \ ? #`) are
    allowed, so `external:` dependency refs such as
    `external:github:owner/repo#123` pass validation.
  - Negative list limits are rejected with `ErrInvalidConfig`.
- **Auth / environment**: no environment fallback for the binary or workspace;
  set `Path` and `Binary` (default `br`) in config. The subprocess environment
  is controlled by `Env`/`EnvAllow`/`EnvScrub`. `BEADS_DIR` and `BEADS_DB`
  are consulted only when locating the store for revision fingerprinting
  (and only when the resolved environment policy exposes them).
- **Notes**: `Create` rejects non-empty metadata with `ErrUnsupported`.

## `bd-dolt` (`BDDolt`)

Shells out to the classic `bd` CLI for Dolt-backed Beads workspaces.

- **Capabilities**: mirrors the CLI's claim, dependency, comment, and label
  behavior; uses `--actor` when `Actor` is set and `--readonly` in read-only
  mode. Partial-ID resolution is followed by an exact-ID check so ambiguous or
  prefix-only references do not silently target the wrong task.
- **Configuration**: `Path`, `Binary` (default `bd`), `Actor`, `CLIArgs`,
  `Env*`, `ReadOnly`. No environment fallback for the binary or workspace;
  the subprocess environment is controlled by `Env`/`EnvAllow`/`EnvScrub`.
- **Notes**: Requires a working `bd` binary and initialized workspace. Missing
  binaries or workspace errors surface as `*AdapterError` without being
  rewritten as ownership or not-found errors. Read-only mode rejects all
  mutations with `ErrReadOnly`.

## `tk` (`TK`)

Shells out to the `wedow/ticket` (`tk`) CLI and reads `.tickets/*.md`
workspaces.

- **Capabilities**: status transitions, dependencies, comments, and labels
  supported by `tk`; capability discovery probes `tk help`.
- **Configuration**: `Path`, `Binary` (default `tk`), `Actor`, `CLIArgs`,
  `Env*`, `ReadOnly`. No environment fallback for the binary or workspace;
  the subprocess environment is controlled by `Env`/`EnvAllow`/`EnvScrub`.
- **Notes**: Tickets are markdown files; revision fingerprinting tracks file
  metadata/content. Output size limits and timeout handling match other CLI
  adapters. Malformed CLI output is reported as `*AdapterError` with
  category `tk_cli`.

## `command` (`Command`)

Runs an external adapter executable implementing taskstore command protocol v1
(JSON requests/responses over stdio). Use it for trackers without a built-in
adapter, or to wrap existing scripts.

- **Configuration**: `Command` (non-empty argv), `Path`, `Actor`, `Timeout`,
  `Env*`, `MaxOutputBytes`, `ReadOnly`. No environment fallback for the
  executable; the subprocess environment is controlled by
  `Env`/`EnvAllow`/`EnvScrub`.
- **Protocol**: See the repository README and `examples/custom-adapter` for a
  complete, dependency-free reference implementation in Go. Requests include
  `op` and arguments; responses report results or structured errors. Guarded
  mutations (`rename_task`, `move_task`) send the task's current status and
  assignee, and `Create` forwards optional description, type, priority, and
  assignee fields.
- **Process handling**: Subprocesses run in their own process group with
  timeout/cancellation cleanup, bounded output, and environment policy support.
  Non-zero exits, invalid JSON envelopes, and protocol errors become
  `*AdapterError` values; supported sentinel codes map to `ErrNotFound`,
  `ErrLostRace`, `ErrNotOwner`, `ErrUnsupported`, etc.
- **Example**: `examples/custom-adapter` is a JSON-file-backed adapter used by
  `examples/quickstart` and `examples/board-sync`.

## `board` (`Board`)

Talks to any `@vercel/board` (boardwalk-cf, board-beads, local servers, or
hosted Vercel Board) over HTTP, or directly to an injected `BoardBackend`.

### HTTP configuration (`BoardConfig`)

- `URL` — base mount URL, for example `https://board.example.com/api/board`.
  Query parameters (such as `?teamId=...`) are preserved.
- `Token` — Bearer token; environment fallback `BOARD_TOKEN`, then
  `VERCEL_AUTH_TOKEN` (never `VERCEL_TOKEN`). The token is not sent to other
  hosts on redirect.
- `Name` / `Team` / `API` — select the hosted Vercel Board mount when no
  explicit URL is configured (`API` defaults to `https://api.vercel.com`).
- `Channel` — default task channel path (default `tasks`).
- `LabelPrefix` / `MetadataPrefix` — owned label namespaces (defaults `label.`
  and `meta.`); validated to avoid collisions and the reserved `taskstore.`
  namespace.
- `Lease` — claim lease duration, either zero for the server default or between
  30s and 1h.
- `Headers`, `CFAccessClientID`, `CFAccessClientSecret`, `HTTPClient` — extra
  headers, Cloudflare Access credentials, or a custom client.
- `Backend` — inject a `BoardBackend` directly (useful for tests and in-process
  boards; see `examples/board-sync`).
- `ClaimStore` — optional persistent store for claim `{epoch, token}`
  credentials so `Heartbeat`, `Release`, and `Close` work across processes.
- **Environment fallbacks** (all subject to `EnvAllow`/`EnvScrub` when set):
  `BOARD_URL` for `URL`; `BOARD_TOKEN`, then `VERCEL_AUTH_TOKEN`, for `Token`
  (never `VERCEL_TOKEN`); `BOARD_NAME` for `Name`; `BOARD_TEAM`, then
  `VERCEL_ORG_ID`, for `Team`; `CF_ACCESS_CLIENT_ID` and
  `CF_ACCESS_CLIENT_SECRET` for the Cloudflare Access credentials. `API` has
  no environment fallback.

### Capabilities and behavior

Supports rename, atomic and cross-host claims, metadata, mutable labels,
dependencies, comments, and multiple channels. Board messages encode task
fields in text plus namespaced labels; the adapter preserves labels outside its
namespaces as plain labels. Claim conflicts map to `ErrLostRace` (often
`*LostRaceError` with current owner), ownership mismatches to `ErrNotOwner`,
missing tasks to `ErrNotFound`, read-only denials to `ErrReadOnly`, and API or
transport failures to `*AdapterError` (category `board_api`). Redirects are not
followed across origins with credentials. Pagination is bounded against cursor
cycles.

## `omnigent` (`Omnigent`)

Talks to the Omnigent Factory HTTP tickets API
(`/v1/projects/{project_id}/tickets`).

### Configuration (`OmnigentConfig`)

- `URL` — server origin (fallback `OMNIGENT_URL`, default
  `http://127.0.0.1:6767`); must be HTTP(S), have a host, and carry no
  credentials, query, or fragment.
- `ProjectID` — required project ID (fallback `OMNIGENT_PROJECT_ID`).
- `Token` — optional Bearer token (fallback `OMNIGENT_TOKEN`). Extra `Headers`
  cannot override `Content-Type`, `Accept`, or `Authorization` when a token is
  set.
- `Headers`, `HTTPClient` — static headers and optional client. The adapter
  copies the client without following redirects and applies `Config.Timeout`
  when the client has no timeout of its own.

### Hardening and semantics

- Decoders require strict, complete JSON objects/arrays: malformed JSON,
  trailing garbage, truncated bodies, `null` envelopes, and non-object list
  items return `*AdapterError` (category `omnigent_response`) rather than panicking
  or producing partial tasks.
- Response bodies are capped by `MaxOutputBytes`; oversized bodies fail with
  `ErrOutputLimit`.
- HTTP status mapping preserves sentinels while consistently wrapping errors in
  `*AdapterError`: 404 and API `not_found` map to `ErrNotFound`, 409 to
  `ErrLostRace`, 403 to `ErrNotOwner`; redirects and other statuses remain
  `AdapterError`.
- IDs are exact single path segments: surrounding/embedded whitespace, control
  characters, NULs, `.`/`..`, and path/URL delimiters are rejected.
- Status inputs tolerate and normalize surrounding whitespace and case
  variants (for example ` IN_PROGRESS ` and `NEEDS-HUMAN`), then reject
  empty/unsupported values, control characters, and values over 64 bytes.
- Labels and dependencies are strict: empty/whitespace/control-containing
  keys or values, NULs, duplicate keys (case-insensitive), reserved keys
  (`kind`, `assignee`, `priority`, `deferred`, `blocked`, `needs-human`), and
  invalid/self edges are rejected with `ErrInvalidConfig`. Incoming label and
  stage comparisons are whitespace-trimmed and case-insensitive.
- Event/comment pagination is bounded against repeated or cyclic cursors.

## `gh-projects` (`GHProjects`)

Manages a GitHub Projects v2 board through the `gh` CLI's GraphQL and REST
APIs.

### Configuration (`GHProjectsConfig`)

- `Owner` — required GitHub user or organization login (fallback
  `GH_PROJECT_OWNER`); path/query/whitespace characters are rejected.
- `ProjectNumber` — required positive Projects v2 number.
- `Repo` — optional default `owner/repo` slug. When set, `Create` opens
  repository issues; when empty, it creates DraftIssues on the project.
- `StatusField` / `PriorityField` — override single-select field names
  (defaults `Status` and `Priority`).
- `StatusMap` — optional case-insensitive overrides/extensions from project
  option names to normalized `Status` values.
- `Runner` — test-only override for `gh` execution.
- **Auth / environment**: authentication is delegated entirely to the `gh` CLI
  (keyring or `GH_TOKEN` in the subprocess environment, which is controlled by
  `Env`/`EnvAllow`/`EnvScrub`); the adapter stores no token. `Owner` falls
  back to `GH_PROJECT_OWNER`.

### Capabilities and limitations

Supports list/ready/get/create/update/claim/release/heartbeat/close, labels,
comments, and dependencies as exposed by project fields. Metadata, defer
timestamps, and dependency mutation are unsupported (`ErrUnsupported`) on
Projects v2 boards. Draft items (no `Repo`) cannot carry labels, assignees, or
comments.

### Hardening

- GraphQL primary rate limits, secondary rate limits, and abuse-detection
  responses (including HTTP 403/429 text) map to `*AdapterError` wrapping the
  internal rate-limit sentinel — never `ErrNotOwner` and never retried as a
  stale cached field.
- HTTP forbidden/forbidden-style GraphQL errors without rate-limit markers map
  to `ErrNotOwner`; missing items map to `ErrNotFound`.
- Cached project/field metadata is invalidated on mutation errors and refreshed
  cleanly when options change.
- Item/comment pagination detects repeated or cyclic cursors and enforces a
  maximum page cap.
- Nullable GraphQL nodes (`fields`, `items`, `fieldValues`, `assignees`,
  `labels`, `comments`) are decoded nil-safely.
- Context cancellation is checked eagerly between operations.

## Concurrency and claim semantics

Claims are not a single atomic operation in every adapter; what is
atomic depends on the backend:

- `br-sqlite` and `bd-dolt`: `Claim` first reads the task, rejects a closed
  task or one already assigned to a different actor with `ErrLostRace`
  (`*LostRaceError`), then issues the CLI's `--claim` update. A race between
  the read and the update is surfaced by the CLI result (for `br`, a
  "cannot claim" failure becomes `ErrLostRace`).
- `tk`: `Claim` reads the ticket, rejects anything not `open` with
  `ErrLostRace`, then runs `tk start` and re-reads.
- `omnigent` and `gh-projects`: `Claim` requires `Actor` (missing actor is
  `ErrInvalidConfig`), reads the task, rejects closed tasks or tasks owned by
  another actor with `ErrLostRace`, and then assigns and moves the task to
  `in_progress` through `Update`. Re-claiming a task already in progress and
  owned by the same actor is a no-op success.
- `board`: the claim is taken server-side (`ClaimTask`) with a random token
  and the configured lease; a lost-race API code becomes `ErrLostRace` with
  the current owner looked up. The `{epoch, token}` claim is stored in the
  configured `ClaimStore` (in-memory by default), and `Heartbeat`, `Release`,
  and `Close` present that epoch/token. If storing the claim fails, `Claim`
  releases it again rather than returning a claim nobody can release.
- `command`: claim/release/heartbeat are delegated to the external
  executable's `claim`, `release`, and `heartbeat` operations; semantics are
  whatever the implementation reports.

`Heartbeat` verifies the task is still `in_progress` and (where the adapter
tracks an owner) still owned by the configured actor, returning `ErrNotOwner`
otherwise. `Release` returns the task to `open` only when the caller owns the
claim; unclaimed or closed tasks fail with `ErrNotOwner`. `Close` with
`IfAssignee` re-checks the assignee and returns `ErrLostRace` on mismatch.

## Troubleshooting

- **`ErrInvalidConfig` on construction**: check the adapter-specific
  requirements first — `br`/`bd`/`tk`/`gh` on `PATH` or `Binary` set, a
  workspace at `Path`, `Omnigent.ProjectID` (or `OMNIGENT_PROJECT_ID`), a
  board URL or hosted `Name`/`Team`, and `GHProjects.Owner` /
  `GHProjects.ProjectNumber`. Then check `EnvAllow`/`EnvScrub`: an
  over-aggressive allow list can hide a fallback variable the adapter reads.
- **`ErrInvalidConfig` on a call**: the ID, status, label, or query is
  malformed for that adapter (empty, whitespace/control characters, leading
  `-`, or an unsupported status). `br-sqlite` IDs may contain `/`, `\`, `?`,
  and `#` (needed for `external:` refs); `omnigent` and `board` IDs may not.
- **`ErrNotFound`**: the ID does not exist, or (for `br`/`bd`) the CLI
  expanded a partial ID to a different task. Use the exact ID from `List`.
- **`ErrLostRace`**: another worker claimed or changed the task first. This
  is expected under concurrency; re-read with `Get` before retrying.
- **`ErrNotOwner`**: `Heartbeat`/`Release`/`Close` was called for a task
  owned by someone else, or the task is not in progress. Check `Actor`.
- **`ErrReadOnly`**: the store was opened with `ReadOnly: true`; mutations are
  rejected before any backend call.
- **`ErrOutputLimit`**: the CLI/HTTP response exceeded `MaxOutputBytes`.
  Raise the limit or narrow the query.
- **`*AdapterError`**: inspect `Category` (`br_cli`, `bd_cli`, `tk_cli`,
  `gh_cli`, `board_api`, `omnigent_api`, `omnigent_response`,
  `gh_projects_api`, `gh_projects_response`, `tracker_request`,
  `tracker_response`) and `Cause`; sentinels survive via `errors.Is`.
  `br` lock errors (`SQLITE_BUSY`, `database is locked`) are retried
  internally; `SQLITE_READONLY` and corrupt-database errors are not.
- **Stale reads after a write**: `br`/`bd`/`tk` writes go through the CLI,
  so a second process may not see a change until its next read; there is
  no client-side cache to invalidate.

## Errors and diagnostics

All adapters normalize failures into sentinels testable with `errors.Is`:

- `ErrNotFound` — task/message does not exist
- `ErrLostRace` — claim/update lost to another worker (may be `*LostRaceError`)
- `ErrNotOwner` — caller does not own the task/claim
- `ErrFrozen` — task is frozen or otherwise immutable
- `ErrUnsupported` — backend cannot perform the operation
- `ErrInvalidConfig` — invalid config, ID, label, status, or query input
- `ErrReadOnly` — mutation attempted on a read-only store
- `ErrOutputLimit` — subprocess/HTTP output exceeded `MaxOutputBytes`

Transport, CLI, protocol, and decoding failures carry details in
`*AdapterError{Category, Cause}` and can be inspected with `errors.As`.
Categories identify the layer (`br_cli`, `bd_cli`, `tk_cli`, `command`,
`board_api`, `omnigent_api`, `gh_projects_api`, etc.). Hidden causes remain
available via `errors.Unwrap`/`errors.Is`, so sentinels survive wrapping.

## Syncing between adapters

`taskstore.Sync(ctx, a, b, opts)` reconciles tasks across any two
`TaskStore` instances, including different adapter kinds. Use
`SyncOptions.Fields` to select title, description, status, and priority;
`Direction` to make a sync one-way; `Conflict` (`prefer_a`, `prefer_b`,
`prefer_newer`, `skip`) to choose how simultaneous edits resolve; and
`Match`/`Select`/`MaxCreates`/`DryRun` for controlled adoption and previews.
Persist the returned `SyncState` between runs to link tasks and avoid
duplicate creates. See `examples/board-sync` for a runnable multi-adapter walk
through.

## Security and operations checklist

- Keep tracker binaries (`br`, `bd`, `tk`, `gh`) on `PATH` or set `Binary`;
  use `EnvAllow`/`EnvScrub` for hermetic subprocess environments.
- Set explicit `Timeout` and `MaxOutputBytes` in long-running workers.
- Prefer `ReadOnly: true` for read-only dashboards/audits; mutations fail
  before any backend call.
- Treat tokens, cookies, Cloudflare Access secrets, and headers as secrets; pass
  them via environment or config files with restricted permissions.
- Do not retry `ErrInvalidConfig`, `ErrReadOnly`, `ErrUnsupported`,
  `ErrNotFound`, or `ErrNotOwner`; retry contended/transient operations only
  according to the backend's documented semantics.
- Run `go test ./...` (some E2E tests require the real `br`/`bd` binaries) and
  test adapter construction, read-only enforcement, and sync flows in your own
  integration environment before rollout.
