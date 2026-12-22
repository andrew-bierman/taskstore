# Quickstart Example

A zero-dependency walkthrough of the whole taskstore lifecycle. It builds the
bundled [custom adapter](../custom-adapter) (pure Go standard library, JSON file
storage) into a temporary directory, so no `br`, `bd`, `tk`, or Node install is
needed.

## Run

From the repository root:

```sh
go run ./examples/quickstart
```

## What it prints

Each step is one or two lines:

| Step | Call | Output |
| --- | --- | --- |
| 1 | `Capabilities` | adapter kind plus a few capability flags |
| 2 | `Create` ×2 | two task IDs, the first with a label |
| 3 | `Ready` | how many tasks are ready |
| 4 | `Claim` | the task moves to `in_progress` with an assignee |
| 5 | second `Claim` by another actor | `errors.Is(err, taskstore.ErrLostRace)` is true; skipped with a one-line note when the adapter does not report `atomic_claim` |
| 6 | `Heartbeat`, `AddComment` | both succeed for the claim holder |
| 7 | `Close` | the task is closed with a reason |
| 8 | `List` | every task, including the closed one |

Everything happens in a temporary directory that is removed on exit, so nothing
is written inside the repository. The command exits 0 on success and non-zero
with a one-line message on failure.

## Use your own adapter

```sh
go run ./examples/quickstart -adapter /path/to/your/adapter
```

`-adapter` skips the build and points the command adapter at a binary that
speaks [taskstore command protocol v1](../../PROTOCOL.md). The binary is invoked
as `<binary> -file <tmpdir>/tasks.json` with the temporary directory as its
working directory.
