# taskstore

[![CI](https://github.com/andrew-bierman/taskstore/actions/workflows/ci.yml/badge.svg)](https://github.com/andrew-bierman/taskstore/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/andrew-bierman/taskstore.svg)](https://pkg.go.dev/github.com/andrew-bierman/taskstore)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A pluggable Go `TaskStore` library and adapter kit for local task trackers.

`taskstore` gives worker pools, CLIs, and automation tools a single Go interface
over multiple task backends—[beads_rust](https://github.com/Dicklesworthstone/beads_rust)
(`br`), classic [Beads](https://github.com/steveyegge/beads) (`bd`) on Dolt,
[ticket](https://github.com/wedow/ticket) (`tk`),
[@vercel/board](https://www.npmjs.com/package/@vercel/board) (Vercel Board,
Boardwalk / `boardwalk-cf`, and `board-beads`), Omnigent Factory (`omnigent`),
GitHub Projects v2 (`gh-projects`), a one-JSON-file-per-task directory
store (`files`), and any custom executable
speaking a small JSON protocol over stdio—so your application can switch
trackers through configuration instead of rewriting CLI or HTTP wrappers.

It requires Go 1.23+, is pure Go (`CGO_ENABLED=0`), and never opens a tracker's
database engine or acquires backend write locks directly.

> **Status:** pre-1.0. Pin a version and expect breaking changes between minor
> releases.

## Architecture

```text
  Your Go App / Worker
          │
          ▼
   TaskStore interface        (Capabilities, List, Ready, Get, Create, Update,
          │                    Claim, Release, Heartbeat, Close, Dependencies,
          │                    Labels, Comments, Metadata)
          ▼
  ┌─────────────┬─────────────┬───────────┬────────────────────┬───────────────────────┐
  │  br-sqlite  │   bd-dolt   │    tk     │       board        │        command        │
  │  (default)  │             │           │ (@vercel/board API)│ (protocol v1 JSON-RPC)│
  └──────┬──────┴──────┬──────┴─────┬─────┴─────────┬──────────┴───────────┬───────────┘
         │             │            │               │                      │
         ▼             ▼            ▼               ▼                      ▼
     Subprocess transport (os/exec, no shell,    HTTP / direct        Subprocess stdio
     timeouts, bounded stdio, Unix Setpgid)      BoardBackend         (JSON request/resp)
         │             │            │               │                      │
         ▼             ▼            ▼               ▼                      ▼
   br ... --json bd ... --json    tk ...     Vercel Board /         custom executable
   (SQLite+lock) (Dolt server) (Markdown)    Boardwalk /            (any language/store)
                                             board-beads / local()
```

Two core invariants keep adapters predictable:

1. **Each backend owns its locks and storage.** Built-in CLI adapters delegate
   mutations and queries to the tracker's own CLI, while `board` communicates
   over `@vercel/board`'s HTTP API or an injected `BoardBackend`. CLI adapters
   still read tracker files directly and read-only: `Revisioner` fingerprints
   local metadata and headers, and `br-sqlite` reads and parses the
   verified-fresh JSONL export to hydrate dependencies and comments in bulk, and
   `tk` reads `.tickets/*.md` to list closed tickets. No adapter opens a database engine or takes a backend write lock, so each
   backend retains full control over write locks, schema migrations, and crash
   recovery.
2. **Runtime capability discovery.** Trackers differ in what they support
   (atomic claims, cross-host coordination, metadata, mutable labels, bulk
   comment hydration via `ListQuery.IncludeComments`, cheap store-level change
   detection via `Revisioner`, etc.). Call `Capabilities(ctx)` to inspect
   feature flags (`RenameTask`, `MoveTask`, `DeleteTask`, `AtomicClaim`,
   `CrossHostClaim`, `Metadata`, `MutableLabels`, `Dependencies`,
   `ListComments`, `BulkComments`, `Revision`) and handle `ErrUnsupported` when
   an optional operation is unavailable. `DeleteTask` is currently inert:
   protocol v1 defines no delete RPC and `TaskStore` has no delete method.

## Adapter Matrix

| Adapter | Backend | Transport | `AtomicClaim` | `CrossHostClaim` | `RenameTask` | `Metadata` | `MutableLabels` | `Dependencies` | `ListComments` | `BulkComments` | `Revision` |
| --- | --- | --- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `br-sqlite` *(default)* | `beads_rust` (`br`), SQLite | `br ... --json` | Yes | No | Yes | No | Yes | Yes | Yes | Yes\* | Local DB\* |
| `bd-dolt` | classic Beads (`bd`), Dolt | `bd ... --json` | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes\* | Local Dolt\* |
| `tk` | `wedow/ticket` (`tk`), Markdown+YAML | `tk ...` | No | No | No | No | No | Yes | Yes | Yes\* | Yes |
| `board` | `@vercel/board` (`0.87.1`): Vercel Board, Boardwalk (`boardwalk-cf`), `board-beads`, `local()` | HTTP (`net/http`) or direct `BoardBackend` | Yes | Yes | Yes | Yes | Yes | Yes | Yes | No\* | No |
| `omnigent` | Omnigent Factory (`/v1/projects/{id}/tickets`) | HTTP (`net/http`) | No | No | Yes | No | Yes | Yes | Yes | No\* | No |
| `gh-projects` | GitHub Projects v2 (`gh` GraphQL + repo issues) | `gh api` | No | No | Yes | No | Yes | No | Yes | No\* | No |
| `command` | Any executable (protocol v1) | JSON over stdin/stdout | Dynamic\* | Dynamic\* | Dynamic\* | Dynamic\* | Dynamic\* | No\* | No\* | No\* | Dynamic\* |
| `files` | One JSON file per task | Direct file I/O | Yes | No | Yes | Yes | Yes | Yes | Yes | Yes | Yes |

\* `BulkComments` indicates whether `List(ctx, ListQuery{IncludeComments: true})`
hydrates `Task.Comments` without issuing one call per task: `br-sqlite` reads
the JSONL export path reported by `br where` (`jsonl_path`) once more than
three tasks need hydration and `br sync --status` reports that export present
and in sync with the database, otherwise falling back to batched `br show`
(100 IDs per call) and then to per-task `br dep list` / `br comments list`;
`bd-dolt` runs a single read-only `bd --readonly export`, and `tk` reuses the
notes already parsed during `List`; `board` still honors `IncludeComments: true`
by fetching replies per task with `Replies > 0`, while `command` returns
`ErrUnsupported`. `br-sqlite`, `bd-dolt`, and `tk` also implement the optional
`Revisioner` interface by fingerprinting local backend metadata directly
(SQLite header/WAL/SHM sidecars, Dolt `noms/manifest` + chunk-journal sizes, or
`.tickets/*.md` stats) with zero subprocesses; `bd-dolt` reports
`Revision: false` (and returns `ErrUnsupported`) when configured against a
remote or shared Dolt server.

`Revisioner` is best-effort: it depends on the tracker's on-disk layout and
environment — `BEADS_DIR`, `BEADS_DB`, `BEADS_DOLT_*`, `TICKETS_DIR`, the
`.tickets` directory, and the `.beads/metadata.json` keys `backend`, `database`,
`jsonl_export`, `dolt_mode`, `dolt_database`, `dolt_data_dir`, and
`dolt_server_host` — so a differently configured repository can report
`Revision: false` or return `ErrUnsupported`. By default (`Config.MaxParentWalk == 0`),
`.beads` discovery is repository-anchored: it walks upward from `Config.Path`
only to the nearest `.git` entry (or checks `Config.Path` alone when no `.git`
entry exists), unless `BEADS_DIR` / `BEADS_DB` overrides it or
`MaxParentWalk` is set (`> 0` for N parents, `< 0` for an unbounded walk); `.tickets`
discovery for `tk` still walks upward to the filesystem root unless `TICKETS_DIR`
is set. `br-sqlite`'s bulk hydration likewise reads whatever JSONL path `br where`
reports, which can lie outside `Config.Path`. Point `Config.Path` at the
repository root and treat revision tokens as a hint.

The `command` adapter reports `rename_task`, `move_task`, `delete_task`,
`atomic_claim`, `cross_host_claim`, and `revision` verbatim from the adapter's
`capabilities` RPC (one subprocess per `Capabilities` call); `metadata` defaults
to `true` when the adapter omits it, and `mutable_labels` defaults to
`move_task` and is always clamped to `mutable_labels && move_task`. `br-sqlite`,
`bd-dolt`, `tk`, and `board` report `MoveTask` as `false`, `omnigent` and
`gh-projects` report it as `true`, and `command` reports what its executable
says. Only `command` can report `DeleteTask`, and `DeleteTask` is currently inert (protocol v1 defines no
delete RPC and `TaskStore` has no delete method). Protocol v1 clamps
`Capabilities.Dependencies`, `ListComments`, and `BulkComments` to `false`:
`Dependencies(ctx, id)` still returns blockers read-only from `Task.BlockedBy`,
while `AddDependency`/`RemoveDependency` and comment listing (`Comments`,
`ListQuery.IncludeComments`) return `ErrUnsupported`.

`ListQuery.Limit` is applied in process after filtering and is never passed to
the backend: `br-sqlite` and `bd-dolt` fetch with `list --limit 0`, `tk` lists
IDs and then runs `tk show` per ID, `board` pages server-side (500 tasks per
page) before filtering, and `command` sends no limit value on the wire, so a
small `Limit` does not bound backend work or response size.

## Quickstart

### Install

```sh
go get github.com/andrew-bierman/taskstore
```

CLI adapters (`br-sqlite`, `bd-dolt`, `tk`) expect their binary (`br`, `bd`, or
`tk`) on `PATH` or configured explicitly via `Config.Binary`. The `board`
adapter talks to any `@vercel/board` HTTP endpoint or an injected
`BoardBackend` with no CLI required.

### Worker Example

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/andrew-bierman/taskstore"
)

func main() {
	store, err := taskstore.Open(taskstore.Config{
		Adapter: taskstore.AdapterBRSQLite, // default when empty
		Path:    ".",                       // repository holding the tracker
		Actor:   "worker-1",
	})
	if err != nil {
		log.Fatal(err)
	}

	ctx := context.Background()

	created, err := store.Create(ctx, taskstore.CreateInput{
		Title:  "Ship release notes",
		Labels: []string{"release"},
	})
	if err != nil {
		log.Fatal(err)
	}

	ready, err := store.Ready(ctx, taskstore.ListQuery{Labels: []string{"release"}})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("created %s (%d ready)\n", created.ID, len(ready))

	claimed, err := store.Claim(ctx, created.ID)
	if err != nil {
		if errors.Is(err, taskstore.ErrLostRace) {
			var lost *taskstore.LostRaceError
			if errors.As(err, &lost) && lost.Owner != "" {
				log.Fatalf("claim lost on %s to %q", lost.ID, lost.Owner)
			}
			log.Fatalf("claim lost on %s: %v", created.ID, err)
		}
		log.Fatal(err)
	}

	if err := store.Heartbeat(ctx, claimed.ID); err != nil {
		log.Fatal(err)
	}

	if err := store.Close(ctx, claimed.ID, taskstore.CloseInput{
		Reason:     "published",
		IfAssignee: "worker-1",
	}); err != nil {
		log.Fatal(err)
	}
}
```

### Configuration File (`LoadConfig`)

Load backend configuration from a YAML or JSON file containing a `task_store`
block (an omitted `adapter` defaults to `br-sqlite`, and `timeout` defaults to
`30s`):

```yaml
task_store:
  adapter: br-sqlite # br-sqlite (default) | bd-dolt | tk | board | omnigent | gh-projects | command | files
  path: /path/to/repo
  actor: worker-1
  timeout: 30s
  # read_only: true                           # block all mutations (ErrReadOnly) + pass --readonly / --no-auto-import
  # env_allow: [PATH, HOME]                   # restrict inherited env vars (exact names or trailing "*" prefixes)
  # env_scrub: [BEADS_*, BD_*]                # strip matching env vars from subprocesses and Revision()
  # max_output_bytes: 16777216                # stdout cap in bytes (default: 16 MiB; ErrOutputLimit on overflow)
  # br_lock_timeout: 12s                      # br-sqlite only: br --lock-timeout <ms> (default 5s; values <= 0 keep it, >= 1ms)
  # max_parent_walk: 0                        # .beads lookup bound: 0 = repository-anchored (default), N = N parents, -1 = unbounded
  # binary: /usr/local/bin/br
  # cli_args: [--no-auto-import]              # extra args passed verbatim to br / bd / tk (rejected when read_only: true)
  # command: [./custom-adapter, -file, .taskstore-custom.json]
  # board:
  #   url: https://board.example.com/api/board # omit to read BOARD_URL from env
  #   channel: tasks                           # default: tasks
  #   lease: 5m                                # 30s..1h (omit for server default)
  #   label_prefix: label.                     # namespace bare task tags are stored under (default: label.)
  #   metadata_prefix: meta.                   # namespace task metadata keys are stored under (default: meta.)
  #   # Omit token / cf_access_* here and supply BOARD_TOKEN, CF_ACCESS_CLIENT_ID,
  #   # and CF_ACCESS_CLIENT_SECRET via environment variables (LoadConfig does not
  #   # expand ${VAR} placeholders).
  # omnigent:
  #   url: http://127.0.0.1:6767               # or OMNIGENT_URL; no query or fragment
  #   project_id: proj-1                       # or OMNIGENT_PROJECT_ID (supply OMNIGENT_TOKEN via env)
  # gh_projects:
  #   owner: my-org                            # or GH_PROJECT_OWNER; auth comes from gh
  #   project_number: 5
  #   repo: my-org/my-repo                     # omit to create draft items
  #   # status_field: Status
  #   # priority_field: Priority
  #   # status_map: {shipped: closed}          # extra status option names
```

JSON files take the same duration strings (`"timeout": "30s"`) as YAML, or
integer nanoseconds.

```json
{
  "task_store": {
    "adapter": "bd-dolt",
    "path": "/path/to/repo",
    "actor": "worker-1"
  }
}
```

```go
cfg, err := taskstore.LoadConfig("taskstore.yaml")
if err != nil {
	log.Fatal(err)
}
store, err := taskstore.Open(cfg)
```

`cli_args` (`Config.CLIArgs`) passes extra arguments to the `br`, `bd`, and `tk`
CLIs verbatim, one argv element each: immediately before the adapter's trailing
`--json` on the `br` and `bd` JSON invocations, and at the very end of argv for
`bd --readonly export` and every `tk` invocation; empty and nil values change
nothing. The capability probes (`br --version`, `bd --version`, `tk help`) never
receive them, and the caller owns their safety — `--readonly` and
`--no-auto-import` are accepted, because the adapters add them only in read-only
mode, where `cli_args` is rejected anyway — but adapter construction fails with
an error matching `ErrInvalidConfig` on:

- any element containing a NUL byte;
- `--json`, `--actor`, or `--lock-timeout` (including `--lock-timeout=VALUE`),
  which the adapters append themselves;
- any non-empty value when `read_only: true`.

`br_lock_timeout` (`Config.BRLockTimeout`) sets the SQLite busy/write-lock
timeout `br-sqlite` passes to `br` as `--lock-timeout <milliseconds>`, truncated
to whole milliseconds; it defaults to 5 seconds, every other adapter ignores it,
`cli_args` cannot override it, and a positive value below 1ms fails
`NewBRSQLite` with `ErrInvalidConfig` before any subprocess runs.
`max_parent_walk` (`Config.MaxParentWalk`) bounds the upward search for the
`.beads` directory that `Revision()` fingerprints on `br-sqlite` and `bd-dolt`,
and its default changes what an existing caller resolves: an ancestor `.beads`
above the repository root — or any ancestor at all when no repository boundary
exists — is no longer fingerprinted, so `Revision()` reports `ErrUnsupported`
there; set `max_parent_walk: -1` to restore the previous behaviour.

- `0` (default): repository-anchored — every directory from `path` up to and
  including the nearest one holding a `.git` entry (a directory, or a file for a
  linked git worktree) is searched and nothing above it; when no `.git` entry
  exists anywhere up to the filesystem root, only `path` itself is searched.
- `> 0`: `path` plus at most that many parents, still stopping after a
  directory holding `.git`; `< 0`: the previous unbounded walk to the
  filesystem root.

### Error Handling

Adapters normalize backend failures into standard sentinel and typed errors:

- `ErrNotFound` — task does not exist.
- `ErrLostRace` / `*LostRaceError{ID, Owner}` — concurrent claim or guarded
  mutation lost a race (`*LostRaceError` matches `ErrLostRace` via `errors.Is`).
- `ErrNotOwner` — caller's `Actor` does not hold the active claim.
- `ErrFrozen` — backing store is temporarily frozen (for example, during
  migration); no built-in adapter produces it, so it only surfaces when a
  `command` adapter answers `error.code: "frozen"`.
- `ErrUnsupported` — operation is not supported by the active adapter.
- `ErrInvalidConfig` — invalid config, missing binary, or NUL bytes in command.
- `ErrReadOnly` — mutating operation attempted on a store opened with `Config.ReadOnly: true`.
- `ErrOutputLimit` — subprocess `stdout` exceeded `Config.MaxOutputBytes` (default `DefaultMaxOutputBytes`, 16 MiB), subprocess `stderr` exceeded 1 MiB, or a board HTTP response exceeded its cap.
- `*AdapterError{Category, Cause}` — CLI exit, transport, or protocol decoding
  failure.

**`omnigent` limits.** Ticket and project IDs that would change the request
path, the label keys the adapter stores task fields in (`kind`, `assignee`,
`priority`, `deferred`, `blocked`, `needs-human`), and the `Content-Type` and
`Accept` entries of `omnigent.headers` (plus `Authorization` when a token is
set) fail with `ErrInvalidConfig`. Redirects are never followed, and a 2xx
`Get` or `Create` response without a ticket `id` is an `*AdapterError`.

**`gh-projects` limits.** Defer timestamps, priorities without a matching
project option, and labels or assignees on draft items fail with
`ErrUnsupported` instead of being dropped. A status with no option that reads
back as that status fails with `ErrInvalidConfig` before anything is written.

**Status writes.** `br-sqlite`, `bd-dolt`, and `tk` validate
`UpdateInput.Status` before spawning a tracker CLI and fail with
`ErrInvalidConfig` on values that are empty or whitespace-only, contain
whitespace or a control character, start with `-`, or are longer than 64 bytes
— without applying any other field of the same update. Well-formed statuses
outside the six normalized constants still pass through, because `bd` supports
`bd config set status.custom` and `br` stores status strings verbatim. A
well-formed status that `bd` refuses surfaces from `bd-dolt` as an error
matching `ErrUnsupported` that keeps bd's message.

## Migrating from Beads (`bd` / `br`)

If your Go tool currently shells out directly to `bd` or `br`, you can adopt
`taskstore` incrementally without migrating your repository's storage.

### CLI to `TaskStore` Mapping

| Direct `bd` / `br` CLI | `TaskStore` method |
| --- | --- |
| `bd list --json` / `br list --json` | `List(ctx, ListQuery{...})` |
| `bd ready --json` / `br ready --json` | `Ready(ctx, ListQuery{...})` |
| `bd show <id> --json` / `br show <id> --json` | `Get(ctx, id)` |
| `bd create ... --json` / `br create ... --json` | `Create(ctx, CreateInput{...})` |
| `bd update <id> ...` / `br update <id> ...` | `Update(ctx, id, UpdateInput{...})` |
| `bd update <id> --claim` / `br update <id> --claim` | `Claim(ctx, id)` |
| `bd update <id> --status open --assignee "" --force` / `br update <id> --status open --assignee ""` / `tk reopen <id>` / `POST /tasks/:id/release` | `Release(ctx, id)` — each adapter first re-reads the task and checks ownership or status |
| Ownership / liveness check on `in_progress` claim | `Heartbeat(ctx, id)` — `br`/`bd`/`tk` only re-read the task with `show <id>` and return `ErrNotOwner`; `board` renews the lease via `POST /tasks/:id/renew` |
| `bd close <id> --reason ...` / `br close <id> --reason ...` | `Close(ctx, id, CloseInput{Reason, IfAssignee, Force})` |
| `bd dep add\|remove\|list` / `br dep add\|remove\|list` | `AddDependency`, `RemoveDependency`, `Dependencies` |
| `bd label add\|remove` / `br label add\|remove` | `AddLabel`, `RemoveLabel` |
| `bd comments add` / `bd comments <id>` (`br comments list`) | `AddComment`, `Comments` |
| `bd update <id> --set-metadata k=v` / `bd show` metadata | `SetMetadata`, `GetMetadata` (`bd-dolt`; returns `ErrUnsupported` on `br-sqlite`) |

### Step-by-Step Migration Path

1. **Keep your existing `.beads/` repository as-is.** Point `taskstore.Open` at
   it with `AdapterBDDolt` (if you run `bd` on Dolt) or `AdapterBRSQLite` (if
   you run `br` on SQLite). Zero data migration is required.
2. **Swap CLI wrappers for `TaskStore`.** Accept `taskstore.TaskStore` in your
   worker and service packages instead of passing `exec.Command("bd", ...)`
   helpers around.
3. **Use typed errors and `Capabilities`.** Replace stderr string matching with
   `errors.Is(err, taskstore.ErrLostRace)` (checking `var lost *taskstore.LostRaceError; errors.As(err, &lost) && lost.Owner != ""`
   when you want the winning owner if known, since atomic CLI races and
   `command` `lost_race` responses may return a wrapped `ErrLostRace`),
   `errors.Is(err, taskstore.ErrNotFound)`, and
   `errors.Is(err, taskstore.ErrNotOwner)`. Check
   `caps, err := store.Capabilities(ctx)` (handling `err`) or
   `errors.Is(err, taskstore.ErrUnsupported)` around optional features such as
   `Metadata` or `MutableLabels`.
4. **Switch backends via config.** Once your code depends only on `TaskStore`,
   changing `task_store.adapter` in YAML/JSON moves between `br-sqlite`,
   `bd-dolt`, `tk`, `board`, or a `command` adapter with no Go code changes.

See [`examples/beads-migration/main.go`](examples/beads-migration/main.go) for a
complete runnable worker loop.

## `@vercel/board` Adapter (Vercel Board, Boardwalk, `board-beads`)

`AdapterBoard` (`adapter: board`) speaks the `@vercel/board` (`0.87.1`) task and
thread protocol in two modes:

- **HTTP mode** (`Board.URL` / `BOARD_URL` + `Board.Token` / `BOARD_TOKEN`, plus
  optional Cloudflare Access `CF-Access-Client-Id` / `CF-Access-Client-Secret`
  or arbitrary static `Headers`): works out of the box with Vercel Board,
  Boardwalk (`boardwalk-cf`), `board-beads`, and `vb serve` / `local()`.
- **Direct `BoardBackend` injection** (`BoardConfig.Backend` or
  `NewBoardWithBackend`): plug in any Go implementation of `BoardBackend`
  directly without opening HTTP sockets.

```go
store, err := taskstore.Open(taskstore.Config{
	Adapter: taskstore.AdapterBoard,
	Actor:   "worker-1", // sent as x-board-profile
	Board: &taskstore.BoardConfig{
		URL:                  os.Getenv("BOARD_URL"),
		Token:                os.Getenv("BOARD_TOKEN"),
		Channel:              "work",
		CFAccessClientID:     os.Getenv("CF_ACCESS_CLIENT_ID"),
		CFAccessClientSecret: os.Getenv("CF_ACCESS_CLIENT_SECRET"),
	},
})
```

Claims track the server-issued `{epoch, token}` fencing credentials so
`Heartbeat`, `Release`, and `Close` renew, release, or complete the leased task
safely across concurrent workers. Labels formatted as `key=value` are stored as
native `@vercel/board` labels (`step=fix`), bare tags are stored under `label.*`,
and metadata keys are stored under `meta.*`. Board responses are capped by
`Config.MaxOutputBytes` (default `DefaultMaxOutputBytes`, 16 MiB); exceeding the
cap fails the call with an error matching `ErrOutputLimit`.

### Label Namespaces

Bare task tags are stored under `BoardConfig.LabelPrefix` (`board.label_prefix`,
`label.` by default) and task metadata keys under `BoardConfig.MetadataPrefix`
(`board.metadata_prefix`, `meta.` by default), while the adapter's own
`taskstore.priority`, `taskstore.type`, and `taskstore.defer_until` keys stay
reserved. Configure the prefixes when a deployment already uses the default
namespaces for its own labels: `NewBoard` (and therefore `NewBoardWithBackend`)
validates both with `ErrInvalidConfig` before any backend or HTTP client is
built, rejecting a whitespace-only prefix (an empty string still means
"default"), any whitespace, control character, or `=`, a prefix starting with
`taskstore.`, a prefix that breaks the `@vercel/board` label-key rules, a prefix
longer than 52 characters (prefix+slug must still fit the 64-character label-key
limit), and two prefixes that resolve to the same string. Labels in namespaces
the adapter does not own are left untouched and surface as plain board labels.

### Claim Credentials (`BoardConfig.ClaimStore`)

Claim credentials live in this process's memory by default, so a restart, a
second process, or a second `Board` instance against the same board cannot renew
or release a lease it holds. Set `BoardConfig.ClaimStore` to keep them where
every process can read them:

```go
store, err := taskstore.Open(taskstore.Config{
	Adapter: taskstore.AdapterBoard,
	Actor:   "worker-1",
	Board: &taskstore.BoardConfig{
		URL:        os.Getenv("BOARD_URL"),
		Token:      os.Getenv("BOARD_TOKEN"),
		ClaimStore: myClaimStore, // any taskstore.BoardClaimStore
	},
})
```

`BoardClaimStore` has three context-aware methods — `GetClaim`, `SetClaim`, and
`DeleteClaim` — and implementations must be safe for concurrent use, including
across processes. The highest `Epoch` wins: a `SetClaim` carrying a lower epoch
than the stored claim must not replace it, and `DeleteClaim` must only remove a
claim whose epoch still matches. Claim store errors are returned to the caller
of `Claim`, `Heartbeat`, `Release`, and `Close`. A nil `ClaimStore` keeps the
default in-memory behaviour. `NewFileBoardClaimStore(path)` returns a durable
file-backed store with cross-process locking, atomic `0o600` writes, highest-epoch
CAS, and automatic expired-lease pruning.

### Closing a Task

`Close` completes the task so dependents waiting on it become ready, claiming it
first when this adapter holds no claim for it. An active local claim is
completed directly; if that claim was lost, `Close` returns an error matching
`ErrLostRace` unless `CloseInput.Force` is set, in which case it cancels the
task instead. With no local claim, `Close` claims the task and then completes
it, persisting nothing in the claim store on success: a claim rejected with
`task_finished` returns nil, so closing an already-finished task is idempotent;
`task_waiting` and `task_blocked` fall back to cancel; and `task_claimed` /
`task_assigned` return an error matching `ErrLostRace` unless `Force` is set, in
which case the task is canceled. A `CloseInput.IfAssignee` mismatch returns an
error matching `ErrLostRace`, and a store opened with `Config.ReadOnly` returns
`ErrReadOnly` before any board request.

### Assignees and Principals

A bare assignee (for example `worker-1`) is validated against the board profile
rules and qualified as `<principal>+<lowercase-profile>` from `GET /me`; an
assignee containing `:` is passed through as a full actor ID. A board whose
`GET /me` reports no principal has no principal+profile concept, so the
validated raw assignee is sent unchanged and `Close` with a bare `IfAssignee`
reports `ErrLostRace` instead of failing on configuration.

### Reopening a Task Whose Lease Expired

`Update` with `Status: open` on a task the board still shows as `claimed` with
an expired lease evicts the stale local claim and returns an error matching
`ErrLostRace` that names the task and the expired lease. The board never
reopened the task, so the call no longer reports success.

### Hosted Vercel Board

The same adapter also reaches the board that lives in Vercel's API. Its mount
base URL is `https://api.vercel.com/v1/messageboard/boards/<board>`, where
`<board>` is the board's name or ID (URL-escaped). A team may have several
boards; the default board is named `General` and names match
case-insensitively. A name starting with `brd_` is read by the API as a board ID
and is passed through unchanged; `.` and `..` are rejected because the API reads
them as path steps.

Team scoping is a query parameter on the board URL that is preserved on **every**
request: `?teamId=<id>` when the team value starts with `team_`, otherwise
`?slug=<slug>`. The board protocol routes are identical to a mounted board
(`GET /`, `GET /me`, `GET /tasks`, `POST /tasks`, `GET /messages/:id`,
`POST /messages`, `POST /messages/:id/edit`, `POST /messages/:id/labels`, and
`POST /tasks/:id/claim|renew|release|complete|block|unblock|reopen|assign|needs|cancel`).

```go
store, err := taskstore.Open(taskstore.Config{
	Adapter: taskstore.AdapterBoard,
	Actor:   "worker-1", // sent as x-board-profile
	Board: &taskstore.BoardConfig{
		Name:  "General",       // omit for the default board; BOARD_NAME also works
		Team:  "team_abc123",   // or a slug; BOARD_TEAM / VERCEL_ORG_ID also work
		Token: os.Getenv("BOARD_TOKEN"),
	},
})
```

```yaml
task_store:
  adapter: board
  actor: worker-1
  board:
    name: General
    team: team_abc123
    # api: https://api.vercel.com # hosted API origin (default)
```

Resolution and environment:

- The base URL resolves in order: `Board.URL`, then `BOARD_URL`, then the hosted
  mount built from `Board.API` (default `https://api.vercel.com`). The hosted
  mount is only used when the caller opted in by configuring `Board.Name` or
  `Board.Team` (or `BOARD_NAME`, `BOARD_TEAM`, or `VERCEL_ORG_ID`); with none of
  those set and no URL, `Open` still fails with `ErrInvalidConfig`.
- Every environment lookup goes through the normal env policy, so `Config.Env`,
  `Config.EnvAllow`, and `Config.EnvScrub` still apply (for example
  `EnvScrub: ["BOARD_*"]` disables the `BOARD_*` fallbacks).
- The token resolves as `Board.Token`, then `BOARD_TOKEN`, then
  `VERCEL_AUTH_TOKEN`. `VERCEL_TOKEN` is never read or sent.
- `Authorization: Bearer <token>` is sent on every route except `GET /`
  discovery, and the token's audience must equal the board URL that discovery
  advertises.

Hosted caveats (the adapter does not retry on its own):

- Vercel rate-limits per caller and answers `429` with `Retry-After`; a
  `*BoardAPIError` carries the parsed delay in `RetryAfter` (delta-seconds or
  HTTP-date), leaving all retries to the caller.
- Some reads answer `501 not_supported`.
- A hosted board may omit channel message/thread counts.

## Files Adapter (`files`)

`AdapterFiles` (`adapter: files`) is a dependency-free option for a
single-machine store: one JSON file per task (`<id>.json`) in a directory,
with the `Task` model itself as the on-disk record and no extra fields.
It needs no binary, daemon, or database. Mutations are read-modify-write
under an exclusive `.lock` file in the directory (flock on Unix), written
atomically via a temporary file in the same directory followed by rename,
so concurrent claimers — in-process or across processes — see exactly one
winner. `Revision` hashes the task files, so it changes on any write.

```go
store, err := taskstore.Open(taskstore.Config{
	Adapter: taskstore.AdapterFiles,
	Path:    ".", // tasks live in ./.tasks unless Files.Dir is set
	Actor:   "worker-1",
	Files:   &taskstore.FilesConfig{Dir: "/path/to/tasks"}, // optional
})
```

```yaml
task_store:
  adapter: files
  path: .
  actor: worker-1
  files:
    dir: /path/to/tasks # omit for <path>/.tasks
```

`files` supports every `TaskStore` operation except delete (there is no
delete in `TaskStore` or protocol v1). It is local-only: `CrossHostClaim`
is `false`, so two machines sharing a directory over NFS do not get atomic
claims.

### Protocol gaps: `stop`, `retry`, and hooks

Neither `TaskStore` nor protocol v1 has a `stop` or `retry` verb, and
there are no lifecycle hooks, so `files` does not invent private paths for
them. Proposed additive, versioned shape (protocol v2, optional, default
`false`):

- `stop_task` / `retry_task` RPCs, advertised as `stop_task` / `retry_task`
  capability flags, with `TaskStore.Stop` / `TaskStore.Retry` methods;
  `stop` returns a claimed task to `open`, `retry` reopens a closed or
  deferred task as `open`. Existing v1 adapters ignore the new methods.
- A `hooks` capability flag plus an `on_event` RPC (`created`, `claimed`,
  `closed`, …) for adapters that want lifecycle notifications, rather than
  polling `Revision`.

Until those land, use `Release` for stop-like behaviour and `Update` with
`Status: open` for retry-like behaviour.

## Syncing Two Stores (`Sync`)

`Sync` reconciles the tasks of any two `TaskStore` values, for example a GitHub
Projects board and an Omnigent project:

```go
var state taskstore.SyncState // load the state saved by the previous run

res, err := taskstore.Sync(ctx, board, omnigent, taskstore.SyncOptions{State: state})
if err != nil {
	return err // nothing could be synced; res.State is still safe to save
}
save(res.State)      // plain JSON-serializable data
if err := res.Err(); err != nil {
	log.Print(err)   // per-task failures; they are retried on the next run
}
```

- **Pairing lives in `SyncState`, not in the stores,** so neither adapter needs
  metadata support. Save `SyncResult.State` after every run. If it is lost, pass
  `SyncOptions.Match` (for example `SyncMatchTitle`) on the next run so existing
  pairs are adopted instead of duplicated; `MaxCreates` caps the damage either
  way.
- **Fields.** Title, description, and status are synced by default; add
  `SyncPriority` through `SyncOptions.Fields` when both stores can hold the same
  priorities. An edit to a field that a run leaves out stays pending until a run
  that includes it. Assignees, claims, labels, comments, and dependencies are
  not synced.
- **Merging.** Each field is compared with the value that side held after the
  previous run. A change on one side is written to the other. A field changed on
  both sides to different values is a conflict, resolved by
  `SyncOptions.Conflict`: `SyncPreferA` (default), `SyncPreferB`,
  `SyncPreferNewer` (by `UpdatedAt`), or `SyncSkipConflicts`.
- **Lossy backends do not flap.** The state records what each store reported
  after a write, so a status one board cannot represent is not copied back. A
  status a store rejects outright (`ErrUnsupported` or `ErrInvalidConfig`) is
  reported once and does not hold back the other fields.
- **New and deleted tasks.** An unlinked task that is not closed is created in
  the other store (override with `SyncOptions.Select`). A task deleted on one
  side leaves its counterpart alone and is not created again.
- `SyncOptions.Direction` (`SyncAToB`, `SyncBToA`) makes the sync one-way, and
  `DryRun` reports the planned `SyncResult.Actions` without writing.
- `SyncOptions.PrepareCreate` transforms every mirror create (including
  retries), `SyncOptions.Checkpoint` persists state after each successful
  create/adopt, `SyncOptions.ReportDrift` reports non-source edits in
  one-way mode, and `SyncFailOnConflict` plans dry first and writes nothing
  when a conflict exists. Actions carry `Changes` (from -> to for updates,
  A/B values for conflicts and drift) and `Title` for creates.

The `taskstore sync` command (`cmd/taskstore`) wraps `Sync` with a YAML
config, a held-assignee safety model, a fingerprinted state file, and
`--apply` / `--watch` / `--json` modes. See [`docs/sync.md`](docs/sync.md).

Sync is not transactional: it lists both stores, then issues ordinary
`Create`, `Update`, and `Close` calls. Run one sync per pair of stores at a
time.

## Custom Adapters

To connect a tracker that is not built in (Linear, GitHub Issues, Jira, a custom
service, etc.) without modifying this library, use `AdapterCommand`
(`adapter: command`). `taskstore` executes your program once per call, writes a
single JSON request to `stdin`, and reads a single JSON response from `stdout`.
Your adapter can be written in any language.

- Full wire specification: [`PROTOCOL.md`](PROTOCOL.md)
- Copyable Go starter kit (stdlib only): [`examples/custom-adapter/`](examples/custom-adapter/)
- Guarded mutations (`rename_task`, `move_task`) are sent with the task's
  current `status` and `assignee`, so a guarded write fails with `ErrLostRace`
  only when the task changed between taskstore's read and the write.
- `create_task` accepts the optional `description`, `type`, `priority`, and
  `assignee` params (see [`PROTOCOL.md`](PROTOCOL.md)).

## Testing, Security, and License

- Release notes and changelog: [`CHANGELOG.md`](CHANGELOG.md); release process: [`RELEASING.md`](RELEASING.md)
- Running unit, contract, and E2E tests and contributing: [`CONTRIBUTING.md`](CONTRIBUTING.md)
- Vulnerability reporting and subprocess trust model: [`SECURITY.md`](SECURITY.md)
- License: [MIT](LICENSE)
