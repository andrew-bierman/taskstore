# taskstore

A Go interface over local task trackers, so tools that read and update tasks
are not locked to one tracker.

`taskstore` defines a backend-neutral `TaskStore` interface (list, ready,
create, update, claim, close, dependencies, labels, comments, metadata) and
ships adapters for:

- [beads_rust](https://github.com/Dicklesworthstone/beads_rust) (`br`)
- classic beads (`bd`) on Dolt
- [ticket](https://github.com/wedow/ticket) (`tk`)
- any executable that speaks a small JSON protocol on stdin/stdout

Adapters shell out to each tracker's CLI with timeouts. They never open a
tracker's database directly, so the tracker keeps ownership of its own locks
and writes. The library is pure Go and builds with `CGO_ENABLED=0`.

> **Status:** pre-1.0. The interface is changing; a slimmer core interface is
> in progress. Pin a version and expect breaking changes between minor
> releases.

## Install

```sh
go get github.com/andrew-bierman/taskstore
```

The adapter you pick needs its tracker CLI on `PATH` (`br`, `bd`, or `tk`).

## Usage

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/andrew-bierman/taskstore"
)

func main() {
	store, err := taskstore.Open(taskstore.Config{
		Adapter: taskstore.AdapterBRSQLite, // the default when empty
		Path:    ".",                       // repository that holds the tracker
		Actor:   "worker-1",
	})
	if err != nil {
		log.Fatal(err)
	}

	ctx := context.Background()
	task, err := store.Create(ctx, taskstore.CreateInput{Title: "Write docs"})
	if err != nil {
		log.Fatal(err)
	}

	ready, err := store.Ready(ctx, taskstore.ListQuery{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(task.ID, len(ready))
}
```

You can also load the config from a YAML or JSON file with a `task_store`
block:

```yaml
task_store:
  adapter: br-sqlite # br-sqlite (default) | bd-dolt | tk | command
  path: /path/to/repo
  actor: worker-1
  # command: [./my-adapter, --flag] # used when adapter is command
```

```go
cfg, err := taskstore.LoadConfig("taskstore.yaml")
store, err := taskstore.Open(cfg)
```

## Adapters

| Adapter | Tracker | Transport |
| --- | --- | --- |
| `br-sqlite` (default) | beads_rust (`br`), SQLite | `br ... --json` |
| `bd-dolt` | classic beads (`bd`), Dolt | `bd ... --json` |
| `tk` | ticket (`tk`) | `tk ...` |
| `command` | any executable | JSON request/response on stdio |

Not every tracker supports every operation. Call `Capabilities` to check
optional features at runtime.

## Writing your own adapter

To support another tracker without changing this library, use the `command`
adapter. Set `adapter: command` and point `command` at your executable. For
each operation, taskstore runs the executable, writes one JSON request to its
stdin (`version`, `method`, `actor`, `params`), and reads one JSON response
from its stdout (`version`, `result` or `error`). Your program can be written
in any language.

See [`command.go`](command.go) for the method names and payload shapes. The
protocol will change along with the core interface before 1.0.

## License

[MIT](LICENSE)
