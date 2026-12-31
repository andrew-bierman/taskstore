# Board Sync Example

A self-contained, runnable multi-adapter sync demo. It pairs the bundled
command-protocol adapter (`examples/custom-adapter`, a local JSON-backed CLI
adapter) with the built-in `board` adapter backed by an in-memory
`BoardBackend`, then reconciles tasks through `taskstore.Sync`.

Run it from the repository root:

```sh
go run ./examples/board-sync
go test ./examples/board-sync
```

No tracker binaries, network access, or credentials are required. The example
builds `examples/custom-adapter` into a temporary directory, uses an in-memory
board backend, and removes the temporary directory when it exits.

## What it demonstrates

1. **Initial mirror** — a task created in the local command store is created in
   the board store and linked in `SyncState`.
2. **Local edit propagation** — renaming the local task updates the linked board
   task on the next sync.
3. **Conflict resolution** — both sides edit the title after the last sync;
   `SyncOptions{Conflict: SyncPreferB}` chooses the board value and writes it
   back to the local store.
4. **Convergence check** — the example verifies both stores report the same
   winning title.

## Wiring a real board

Replace `newMemoryBoard(...)` with `taskstore.NewBoard` (HTTP backend) or inject
your own `taskstore.BoardBackend` via `taskstore.NewBoardWithBackend`:

```go
board, err := taskstore.NewBoard(taskstore.Config{
    Adapter: taskstore.AdapterBoard,
    Actor:   "sync-bot",
    Board: &taskstore.BoardConfig{
        URL:     "https://board.example.com/api/board",
        Token:   os.Getenv("BOARD_TOKEN"),
        Channel: "tasks",
    },
})
```

The example persists `SyncState` as `sync-state.json` in its work directory and
reloads it before every `Sync` call. In your own program, persist the returned
`SyncState` the same way (JSON, database, or object store).
Reusing the previous state prevents duplicate tasks and lets `Sync` distinguish
one-sided edits from genuine conflicts. See `taskstore.SyncOptions` for
`Fields`, `Direction`, `Conflict`, `Match`, `Select`, `MaxCreates`, and
`DryRun`.
