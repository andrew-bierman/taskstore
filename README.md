# taskstore

Pluggable Go `TaskStore` interface and CLI/JSON-RPC adapters for `br-sqlite` (default), `bd-dolt`, `tk`, and custom `command` adapters (Lambe protocol v1).

## Design

- **Pure Go (`CGO_ENABLED=0`)**: Cross-compiles cleanly for `darwin/arm64` and `linux/amd64`.
- **CLI / stdio interop**: Calls `br`, `bd`, and `tk` via `os/exec` with timeouts and process-group cleanup. Never opens `.beads/beads.db` directly, so `br` owns `.write.lock` and all writes.
- **Default backend**: An unset `adapter` resolves to `br-sqlite`.

## Configuration

```yaml
task_store:
  adapter: br-sqlite # br-sqlite (default) | bd-dolt | tk | command
  path: /path/to/repo
  actor: worker-1
  # command: [./my-adapter, --flag] # used when adapter == command
```

```go
cfg, err := taskstore.LoadConfig("taskstore.yaml")
store, err := taskstore.Open(cfg)
```

## Adapters

| Adapter | Backend | Transport |
| --- | --- | --- |
| `br-sqlite` (default) | `beads_rust` (`br`) SQLite | `os/exec` (`br ... --json`) |
| `bd-dolt` | Classic `bd` on Dolt | `os/exec` (`bd ... --json`) |
| `tk` | `wedow/ticket` (`tk`) | `os/exec` (`tk ...`) |
| `command` | Any executable | Lambe protocol v1 JSON-RPC on stdio |
