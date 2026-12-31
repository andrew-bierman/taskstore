# Custom Adapter Example

A minimal, zero-dependency implementation of [taskstore command protocol v1](../../PROTOCOL.md) written with only the Go standard library. It stores tasks in a local JSON file (`.taskstore-custom.json` by default), serializes concurrent subprocesses with an exclusive `flock(2)` sidecar lock (`.lock`) on Unix, and implements all 14 protocol v1 methods:

`capabilities`, `dispatchable`, `create_task`, `rename_task`, `defer`, `claim`, `release`, `heartbeat`, `close`, `move_task`, `comment`, `get_metadata`, `put_metadata`, and `revision`.

The `revision` method returns a deterministic SHA-256 token of the JSON store file contents (empty bytes when the file does not yet exist), so `Capabilities.Revision` is `true`. On non-Unix platforms `lockStateFile` is a no-op and `capabilities` reports `atomic_claim: false`; replace it with platform file locking (for example, `LockFileEx`) or delegate concurrency control to your backend.

## Build

```sh
CGO_ENABLED=0 go build -o ./custom-adapter ./examples/custom-adapter
```

## Configure `taskstore`

Point `task_store.adapter` at `command` and pass the binary in `command`:

```yaml
task_store:
  adapter: command
  path: /path/to/workspace
  actor: worker-1
  command:
    - ./custom-adapter
    - -file
    - .taskstore-custom.json
```

Or in Go:

```go
store, err := taskstore.Open(taskstore.Config{
	Adapter: taskstore.AdapterCommand,
	Path:    "/path/to/workspace",
	Actor:   "worker-1",
	Command: []string{"./custom-adapter", "-file", ".taskstore-custom.json"},
})
```

## Test Manually Over `stdin` / `stdout`

```sh
echo '{"version":1,"method":"capabilities","actor":"worker-1","params":{}}' | ./custom-adapter
echo '{"version":1,"method":"create_task","actor":"worker-1","params":{"title":"Ship adapter","labels":["ops"]}}' | ./custom-adapter
echo '{"version":1,"method":"dispatchable","actor":"worker-1","params":{"query":{"Statuses":["open"],"Unlimited":true}}}' | ./custom-adapter
```

## Adapting to Your Own Backend

1. Replace `loadState` / `saveState` with calls to your tracker API, database, or CLI.
2. Update the `capabilities` response to reflect what your backend guarantees (for example, set `atomic_claim: true` only when `claim` uses an atomic compare-and-swap or lock so concurrent claimers cannot both win).
3. Return structured protocol errors (`not_found`, `lost_race`, `not_owner`, `frozen`, `unsupported`) with exit code `0` so `taskstore` maps them to its sentinel errors.
