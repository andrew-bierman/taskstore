// Package taskstore provides a backend-neutral Go interface for managing tasks
// across issue trackers and custom subprocess adapters.
//
// # Interface and Built-in Adapters
//
// Callers interact with tasks through the [TaskStore] interface, opened from a
// [Config] via [Open] (or loaded from YAML/JSON via [LoadConfig]). Eight
// adapters are built in:
//
//   - [AdapterBRSQLite] ([BRSQLite], default): shells out to the beads_rust (br) CLI.
//   - [AdapterBDDolt] ([BDDolt]): shells out to the classic bd CLI backed by Dolt.
//   - [AdapterTK] ([TK]): shells out to the wedow/ticket (tk) CLI.
//   - [AdapterCommand] ([Command]): speaks taskstore command protocol v1 (JSON
//     over stdio) with any external adapter executable. Guarded mutations
//     (rename_task, move_task) send the task's current status and assignee, and
//     Create forwards the optional description, type, priority, and assignee
//     params.
//   - [AdapterBoard] ([Board]): talks to any @vercel/board (0.87.1) backend
//     (Vercel Board, Boardwalk / boardwalk-cf, board-beads, or local servers)
//     over HTTP or via direct [BoardBackend] injection. It also reaches the
//     hosted Vercel Board mount (BoardConfig.Name / Team / API) when no board
//     URL is configured.
//   - [AdapterOmnigent] ([Omnigent]): talks to the Omnigent Factory HTTP
//     tickets API.
//   - [AdapterGHProjects] ([GHProjects]): manages a GitHub Projects v2 board
//     through the gh CLI. It has no dependencies, metadata, or defer
//     timestamps, and draft items (no GHProjectsConfig.Repo) have no labels,
//     assignees, or comments.
//   - [AdapterFiles] ([Files]): one JSON file per task in a directory
//     (`<path>/.tasks` by default, or [FilesConfig.Dir]), with no binary,
//     daemon, or dependencies. Mutations are read-modify-write under an
//     exclusive directory lock and written atomically via temp file + rename.
//
// # Pure-Go CLI, Stdio, and HTTP Model
//
// This package is pure Go with no CGo dependencies. Rather than opening
// backend database engines or mutating storage files directly, CLI and command
// adapters delegate reads and mutations to subprocesses with bounded timeouts
// and process-group cleanup, while [Board] communicates over HTTP or an
// injected [BoardBackend] ([Omnigent] also uses HTTP, and [GHProjects] runs
// gh). Built-in tracker CLI adapters still read tracker files
// directly and read-only, and never write them: [Revisioner] fingerprints the
// SQLite database header plus its -wal / -shm / -wal-cert sidecars, the Dolt
// noms/manifest contents and chunk-journal sizes, .beads/metadata.json, and
// .tickets/*.md stats, and br-sqlite reads and parses the JSONL export reported
// by br where for bulk dependency and comment hydration. No adapter opens a
// database engine or takes a backend write lock, so backends remain the sole
// owners of their storage formats, write locks, and concurrency invariants.
// Config.CLIArgs passes extra arguments to the br, bd, and tk CLIs, and is
// rejected in read-only mode.
//
// # Capability Discovery
//
// Optional features vary across backends. Call Capabilities on a [TaskStore] to
// inspect a [Capabilities] value at runtime before relying on operations such
// as atomic claims, cross-host claims, key-value metadata, post-create label
// mutation, dependency editing, comment listing, or store-level change
// detection via the optional [Revisioner] interface. Unsupported operations
// fail with an error matching [ErrUnsupported].
//
// # Error Semantics
//
// Adapters normalize backend and protocol errors into sentinel errors testable
// with [errors.Is]: [ErrNotFound], [ErrLostRace], [ErrNotOwner], [ErrFrozen],
// [ErrUnsupported], [ErrInvalidConfig], [ErrReadOnly], and [ErrOutputLimit].
// Contended claims may return a [*LostRaceError] (matching [ErrLostRace])
// carrying the task ID and current owner, while transport or backend CLI
// failures wrap details in an [*AdapterError] inspectable with [errors.As].
package taskstore
