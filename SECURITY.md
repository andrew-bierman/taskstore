# Security Policy

## Reporting a Vulnerability

Please report security issues privately through
[GitHub Security Advisories](https://github.com/andrew-bierman/taskstore/security/advisories/new)
on this repository rather than opening a public issue.

Include a clear description of the issue, reproduction steps or a minimal proof
of concept, and the affected commit or version. You can expect an initial
response within 7 days.

## Supported Versions

`taskstore` is pre-1.0. Security fixes are applied to `main` and the latest
tagged release.

## Security Model and Boundaries

`taskstore` executes local tracker CLIs and custom adapter binaries on behalf
of the calling process. Understanding the trust boundaries helps you deploy it
safely:

### Trusted Operator Configuration

- **`Config.Binary` and `Config.Command`** are treated as trusted operator
  configuration, not untrusted end-user input. Do not populate these fields
  from unvalidated external requests or untrusted repository files.
- **`Config.Path`** sets the subprocess working directory and is used to
  resolve relative `Config.Command[0]` paths that contain a path separator.
- **No shell interpolation:** All subprocesses are launched directly through
  `os/exec.CommandContext` with explicit argument slices, never via `sh -c`.
- **NUL byte rejection:** `NewCommand` rejects any `Config.Command` element
  containing a NUL byte (`\x00`) with `ErrInvalidConfig`.

### CLI Argument Boundary (CWE-88)

- Although built-in CLI adapters (`br-sqlite`, `bd-dolt`, `tk`) execute
  binaries directly via `os/exec` without shell interpolation, they pass task
  fields (IDs, titles, descriptions, labels, and comment bodies) as CLI
  arguments without an end-of-flags `--` separator.
- A value starting with `-` may be interpreted as a flag by the underlying
  tracker CLI (argument injection, CWE-88). Callers accepting untrusted input
  should reject or sanitize leading `-` values before passing them to built-in
  CLI adapters, or use the `command` adapter (which transports all task fields
  as JSON over `stdin`).

### Subprocess Resource Bounds, Isolation, and Cleanup

- **Read-only mode (`Config.ReadOnly`):** Blocks all mutating `TaskStore`
  methods fail-closed with `ErrReadOnly` before spawning subprocesses or
  issuing HTTP writes, enforces internal read-only subcommand/RPC allow-lists,
  and passes read-only CLI flags where supported (`--readonly` for `bd-dolt`,
  `--no-auto-import` for `br-sqlite`).
- **Environment isolation (`Config.Env`, `Config.EnvAllow`, `Config.EnvScrub`):**
  Callers embedding `taskstore` can replace, allow-list, or scrub ambient
  environment variables (exact names or trailing `*` prefixes). The resolved
  policy applies consistently to subprocess execution, bare-binary `PATH`
  lookup, zero-subprocess `Revision()` discovery, and `Board` env fallbacks.
- **Output caps:** Subprocess `stdout` is bounded to `Config.MaxOutputBytes`
  (defaults to **16 MiB**) and `stderr` to **1 MiB** in memory; exceeding
  either limit aborts the call with an error matching `ErrOutputLimit`.
  `Config.MaxOutputBytes` applies to subprocess `stdout` only; `board` HTTP
  responses are always capped at 16 MiB.
- **Per-call timeouts:** Every subprocess runs under a `context.WithTimeout`
  deadline (`Config.Timeout`, defaulting to `30s`) in addition to the caller's
  context.
- **Process-group cleanup:** On Unix platforms, child processes run in their
  own process group (`Setpgid: true`). On context cancellation, timeout, or
  exit, the entire process group receives `SIGKILL` (with a `1s` wait delay) so
  orphaned helper processes are not left behind. On non-Unix platforms, the
  child process itself is killed.

### Storage Isolation

- Built-in CLI adapters never open a tracker database engine or take a backend
  write lock; reads and mutations go through the tracker's own CLI so lock
  files, schema migrations, and write serialization remain owned by the tracker.
  They do open tracker files read-only and never write them: `Revisioner` reads
  the SQLite database header plus its `-wal` / `-shm` / `-wal-cert` sidecars,
  the Dolt `noms/manifest` contents and chunk-journal sizes, `.beads/metadata.json`,
  and `.tickets/*.md` stats, and `br-sqlite` reads and parses the JSONL export
  reported by `br where` for bulk dependency and comment hydration.

### HTTP Adapter (`board`) Boundaries

- **`BoardConfig.URL`, `Token`, `CFAccessClientID`, `CFAccessClientSecret`, and `Headers`**
  are trusted operator configuration. Keep credentials in environment variables
  (`BOARD_TOKEN`, `CF_ACCESS_CLIENT_ID`, `CF_ACCESS_CLIENT_SECRET`) rather than
  committed config files.
- **No CLI argument surface:** `AdapterBoard` communicates over JSON HTTP APIs
  with `url.PathEscape` applied to task IDs, avoiding CLI argument injection.
- **Bounded responses & timeouts:** HTTP responses are capped at **16 MiB**
  (`Config.MaxOutputBytes` applies to subprocess `stdout` only and does not
  change this cap) and every request honors `Config.Timeout` (default `30s`)
  and the caller's `context.Context`.
- **Auth header scoping & redirect blocking:** `Authorization: Bearer` and
  `x-board-profile` are omitted on unauthenticated `GET /` discovery calls (and
  rejected in `BoardConfig.Headers`), while Cloudflare Access and static proxy
  headers are sent on all requests so edge access gates pass. HTTP redirects
  are disabled by default (`http.ErrUseLastResponse`) so credentials and proxy
  headers cannot leak across redirect hops and redirected mutations cannot
  succeed silently.
