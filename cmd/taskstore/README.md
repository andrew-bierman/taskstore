# `taskstore` command

`taskstore` runs one `TaskStore` method per invocation against any adapter, so
shell scripts, cron jobs, agents, and programs in other languages can use the
same trackers and the same config file as Go callers.

```sh
go install github.com/andrew-bierman/taskstore/cmd/taskstore@latest
```

## Configuration

`-config` takes the YAML or JSON `task_store` file described in the
[root README](../../README.md#configuration-file-loadconfig):

```yaml
task_store:
  adapter: br-sqlite
  path: /path/to/repo
  actor: worker-1
```

```sh
taskstore -config taskstore.yaml ready
```

Global flags go before the command and override the file. Without `-config`,
they are the whole configuration.

| Flag | Meaning |
| --- | --- |
| `-config <file>` | YAML or JSON file with a `task_store` block |
| `-adapter <kind>` | `br-sqlite` (default), `bd-dolt`, `tk`, `board`, `omnigent`, `gh-projects`, or `command` |
| `-path <directory>` | Directory holding the tracker (default `.`) |
| `-actor <name>` | Actor recorded on claims and comments |
| `-timeout <duration>` | Limit for each tracker call (default `30s`) |
| `-read-only` | Refuse every mutating command; `-read-only=false` overrides the file |
| `-json` | JSON output; also accepted after the command |

Settings without a flag, such as `command`, `board`, or `gh_projects`, need a
config file or the environment variables the adapter reads.

## Commands

| Command | Does |
| --- | --- |
| `caps` | Show which optional features the adapter supports |
| `list [flags]` | List tasks |
| `ready [flags]` | List unblocked, actionable tasks |
| `get <id>` | Show one task |
| `create -title <title> [flags]` | Create a task: `-description`, `-type`, `-priority`, `-assignee`, `-label`, `-meta k=v` |
| `update <id> [flags]` | Change only the fields passed: `-title`, `-description`, `-status`, `-priority`, `-assignee`, `-defer-until <RFC 3339>`, `-clear-defer` |
| `claim <id>` | Claim a task for the actor |
| `release <id>` | Give up the actor's claim |
| `heartbeat <id>` | Verify or renew the actor's claim |
| `close <id> [flags]` | Close a task: `-reason`, `-if-assignee <name>`, `-force` |
| `comment <id> <body>` | Add a comment; a body of `-` reads stdin and drops trailing newlines |
| `comments <id>` | List comments |
| `label add\|rm <id> <label>` | Add or remove a label |
| `dep add\|rm <id> <dep>` | Add or remove a task that `<id>` depends on |
| `dep list <id>` | List the tasks `<id>` depends on |
| `meta get <id> <key>` | Print a metadata value (empty when unset) |
| `meta set <id> <key> <value>` | Set a metadata value |
| `revision` | Print the store revision token |

`list` and `ready` filter with `-status`, `-id`, `-label`, and `-meta k=v` (all
repeatable), plus `-all` to include closed tasks, `-comments` to load comments
into the JSON output, and `-limit <n>`.

Command flags may come before or after the arguments. Put `--` before an
argument that starts with `-`: `taskstore comment T-1 -- "-1 from me"`. Run
`taskstore help <command>` for one command's flags.

## Output

Results go to stdout and errors to stderr. With `-json`, tasks, comments,
dependencies, and capabilities use the library's JSON field names, an empty
list is `[]`, and a write that returns no value prints
`{"ok":true,"id":"T-1"}`. Errors look like this, with `owner` present when a
claim was lost to a known holder and `category` when an adapter reported one:

```json
{"error":{"code":"lost_race","message":"lost race: task T-1 held by \"worker-2\"","owner":"worker-2"}}
```

The table output is for people and may change; scripts should use `-json` and
the exit code.

| Exit code | JSON `code` | Meaning |
| --- | --- | --- |
| 0 | | Success |
| 1 | `adapter_error`, `error` | Tracker, transport, or any other failure |
| 2 | `usage`, `invalid_config` | Bad arguments, input, or config |
| 3 | `not_found` | The task does not exist |
| 4 | `lost_race` | Another worker holds or changed the task |
| 5 | `not_owner` | The actor does not hold the claim |
| 6 | `unsupported` | The adapter does not support the operation |
| 7 | `read_only` | A write was attempted in read-only mode |
| 8 | `frozen` | The store is frozen for migration |
| 9 | `output_limit` | The tracker returned more output than the configured cap |

## Recipes

Claim and close ready tasks until none are left, moving on when another worker
wins the claim (needs `jq`):

```sh
ts() { taskstore -config taskstore.yaml -actor worker-1 "$@"; }

while true; do
  ready=$(ts ready -json -limit 1) || exit
  id=$(printf '%s' "$ready" | jq -r '.[0].id // empty')
  [ -n "$id" ] || break

  ts claim "$id" || {
    code=$?
    [ "$code" -eq 4 ] || exit "$code"
    sleep 1
    continue
  }
  ./do-work "$id" || { ts release "$id"; exit 1; }
  ts close "$id" -reason "done by worker-1" || exit
done
```

Check an adapter config without any chance of writing to the tracker:

```sh
taskstore -config taskstore.yaml -read-only caps
```

## Limits

Each invocation is its own process. The `board` adapter keeps claim credentials
in memory, so a claim made by one `taskstore` run cannot be renewed or released
by the next: `heartbeat` and `release` exit 5, and `close` can exit 4 while the
lease is live. Use the Go API with a `BoardConfig.ClaimStore` for board workers.
