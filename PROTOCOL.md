# taskstore Command Protocol v1

The `command` adapter (`taskstore.AdapterCommand`) lets any executable act as a `TaskStore` backend over `stdin` and `stdout`, regardless of implementation language.

> **Status:** pre-1.0. Protocol v1 may evolve alongside the core Go interface before v1.0.

## Transport and Process Lifecycle

Each `TaskStore` call spawns one subprocess invocation:

- **Invocation:** `taskstore` executes `Config.Command[0]` with `Config.Command[1:]` directly via `os/exec` (no shell). Relative executable paths containing a path separator are resolved against `Config.Path`; bare executable names are resolved against the effective `PATH` after `Config.Env`, `Config.EnvAllow`, and `Config.EnvScrub` (failing closed with `ErrInvalidConfig` if `PATH` is empty or scrubbed). Any element containing a NUL byte (`\x00`) is rejected with `ErrInvalidConfig`.
- **Working directory:** Set to `Config.Path` (defaults to `.`).
- **Request framing:** `taskstore` writes one UTF-8 JSON object followed by a newline (`\n`) to the child's `stdin` and closes `stdin`.
- **Response framing:** The child writes one UTF-8 JSON object to `stdout` (leading and trailing whitespace is ignored) and exits.
- **Diagnostics:** Write logs or diagnostics to `stderr`, never `stdout`. `stderr` is ignored on exit code `0` and included in the returned error if the process exits non-zero.
- **Output limits:** `stdout` is capped at `Config.MaxOutputBytes` (defaults to **16 MiB**) and `stderr` at **1 MiB**. Exceeding either limit fails the call with an error matching `ErrOutputLimit`.
- **Read-only mode:** When `Config.ReadOnly` is `true`, all mutating `TaskStore` methods fail closed with `ErrReadOnly` without spawning the subprocess; only `capabilities`, `dispatchable`, `get_metadata`, and `revision` may be invoked.
- **Environment isolation:** `Config.Env`, `Config.EnvAllow`, and `Config.EnvScrub` control the child process environment (and bare-binary `PATH` lookup).
- **Exit status:** Exit `0` for both successful results and structured protocol errors (when `"error"` is populated in the JSON response). A non-zero exit code is treated as a transport failure (`*AdapterError{Category: "tracker_request"}`).
- **Timeouts and cleanup:** Each call is bounded by `Config.Timeout` (default `30s`) and the caller's `context.Context`. On Unix, the subprocess runs in its own process group (`Setpgid: true`) and the entire process group receives `SIGKILL` on timeout, cancellation, or after exit (`WaitDelay: 1s`).

## Message Envelopes

### Request

```json
{
  "version": 1,
  "method": "claim",
  "actor": "worker-1",
  "params": {
    "id": "task-1"
  }
}
```

| Field | Type | Description |
| --- | --- | --- |
| `version` | `int` | Always `1`. |
| `method` | `string` | RPC method name. |
| `actor` | `string` | Value of `Config.Actor` (may be `""`). |
| `params` | `object` | Method-specific parameters (`{}` when a method takes no arguments). |

### Response

Success:

```json
{
  "version": 1,
  "result": {}
}
```

Error:

```json
{
  "version": 1,
  "error": {
    "code": "not_found",
    "message": "task task-99 does not exist"
  }
}
```

| Field | Type | Description |
| --- | --- | --- |
| `version` | `int` | Must be `1`. Any other value returns `*AdapterError{Category: "tracker_response"}`. |
| `result` | `any` | Method-specific JSON payload. Ignored when `error` is non-null. May be omitted or `{}` for methods with no return value. |
| `error` | `object \| null` | Optional structured error with string fields `code` and `message`. |

## Error Codes

When `error` is non-null, `taskstore` maps `error.code` to Go errors as follows:

| `error.code` | Go Error | When to return |
| --- | --- | --- |
| `not_found` | wraps `ErrNotFound` | Task ID does not exist. |
| `lost_race` | wraps `ErrLostRace` | Claim failed because the task is already claimed/closed, or a guarded mutation (`if_status`, `if_assignee`) did not match. |
| `not_owner` | wraps `ErrNotOwner` | Caller's `actor` does not own the active claim (`release`, `heartbeat`, `close`). |
| `frozen` | wraps `ErrFrozen` | Backing store is temporarily frozen (for example, during migration). |
| `unsupported` | wraps `ErrUnsupported` | Adapter does not implement this operation. |
| Any other non-empty string | `*AdapterError{Category: code, Cause: ...}` | Backend-specific failure category. |
| Empty or whitespace | `*AdapterError{Category: "tracker_response", Cause: ...}` | Uncategorized adapter error. |

## Data Types

Pay attention to field casing: `Capabilities` uses `snake_case`, while `Issue` and `Query` use `PascalCase`.

### `Capabilities`

Returned by `capabilities`. All fields are booleans. For backward compatibility with legacy 5-key v1 adapters, omitted fields default to `false` **except** `metadata` (defaults to `true` when omitted; return `"metadata": false` explicitly if unsupported) and `mutable_labels` (defaults to `move_task` when omitted, and is always clamped to `mutable_labels && move_task`). Because protocol v1 does not define dependency mutation, comment listing, or bulk comment RPCs, `dependencies`, `list_comments`, and `bulk_comments` are ignored on the wire and always clamped to `false`.

```json
{
  "rename_task": true,
  "move_task": true,
  "delete_task": false,
  "atomic_claim": true,
  "cross_host_claim": false,
  "metadata": true,
  "mutable_labels": true,
  "revision": true
}
```

| Field | Description |
| --- | --- |
| `rename_task` | Adapter supports updating a task's title via `rename_task` (default `false`). |
| `move_task` | Adapter supports label/lane moves via `move_task` (default `false`). |
| `delete_task` | Reserved in v1 (default `false`): protocol v1 defines no `delete_task` method, the `TaskStore` interface has no delete operation, and no client call consumes the flag. |
| `atomic_claim` | `claim` is decided atomically by the backend in one step, preventing two concurrent callers from both winning (default `false`). |
| `cross_host_claim` | `atomic_claim` holds across claimers on different machines, not just processes sharing one local workspace (default `false`). |
| `metadata` | Adapter supports `get_metadata` and `put_metadata` (defaults to `true` when omitted; set to `false` explicitly if unsupported). |
| `mutable_labels` | Adapter supports post-create label mutations via `move_task` (defaults to `move_task` when omitted; clamped to `mutable_labels && move_task`). |
| `revision` | Adapter supports cheap store-level revision tokens via `revision` (`Revisioner`; default `false`). |

*(In protocol v1, `Capabilities.Dependencies`, `Capabilities.ListComments`, and `Capabilities.BulkComments` are always clamped to `false` regardless of JSON fields sent by the adapter; read-only blockers are still exposed via `Issue.BlockedBy`.)*

### `Issue`

Returned by `create_task`, `claim`, and as elements of `dispatchable`.

```json
{
  "ID": "task-1",
  "Title": "Ship v0.2 docs",
  "Description": "Write protocol reference and examples",
  "Status": "open",
  "State": "open",
  "Priority": 1,
  "Assignee": "",
  "Labels": ["docs"],
  "Metadata": {"milestone": "v0.2"},
  "Revision": "3",
  "CreatedAt": "2026-01-15T10:00:00Z",
  "UpdatedAt": "2026-01-15T10:05:00Z",
  "BlockedBy": [
    {
      "ID": "task-0",
      "Title": "Finalize API"
    }
  ]
}
```

| Field | Type | Notes |
| --- | --- | --- |
| `ID` | `string` | Unique task identifier. |
| `Title` | `string` | Task title. |
| `Description` | `string` | Optional body text. |
| `Design` | `string` | Optional design notes or architectural plan. |
| `Notes` | `string` | Optional supplemental working notes. |
| `AcceptanceCriteria` | `string` | Optional acceptance criteria or checklist. |
| `Status` | `string` | Normalized by `taskstore`: `open`/`ready` → `open`, `in_progress`/`in-progress` → `in_progress`, `blocked` → `blocked`, `deferred` → `deferred`, `closed` → `closed`, `needs-human`/`needs_human` → `needs-human`. |
| `State` | `string` | Optional raw tracker state preserved alongside normalized `Status`. |
| `Type` | `string` | Optional work item category (for example, "task", "bug", or "feature"). |
| `Priority` | `int` | Integer priority (lower numbers are typically higher priority). |
| `Assignee` | `string` | Current owner/assignee, or `""` if unassigned. |
| `Labels` | `[]string` | Trimmed and deduplicated by `taskstore`. |
| `Metadata` | `map[string]string` | Optional key-value metadata map. |
| `Revision` | `string` | Optional backend revision/etag token. |
| `CreatedAt` | `string` | Timestamp (prefer RFC 3339 UTC; `taskstore` also accepts `RFC3339Nano`, `2006-01-02 15:04:05`, `2006-01-02T15:04:05`, and `2006-01-02`). |
| `UpdatedAt` | `string` | Same timestamp formats as `CreatedAt`. |
| `BlockedBy` | `[]object` | Optional blocker list; each object has `ID` (`string`) and `Title` (`string`). Entries with non-empty `ID` become `DependencyRef{ID, Title, Type: "blocks"}`. |

### `Query`

Passed inside `params.query` to `dispatchable`. Empty fields are omitted on the wire.

```json
{
  "Statuses": ["open"],
  "IDs": ["task-1"],
  "Metadata": {"env": "prod"},
  "Labels": ["backend"],
  "Unlimited": true,
  "IncludeClosed": false
}
```

| Field | Type | Notes |
| --- | --- | --- |
| `Statuses` | `[]string` | Match tasks whose status is in this set. |
| `IDs` | `[]string` | Match tasks whose ID is in this set. |
| `Metadata` | `map[string]string` | Match tasks containing all listed key-value pairs. |
| `Labels` | `[]string` | Match tasks containing all listed labels. |
| `Unlimited` | `bool` | `true` when `ListQuery.Limit == 0`. |
| `IncludeClosed` | `bool` | When `false` or omitted, exclude closed tasks. |

`taskstore` also applies `ListQuery` filtering (including `Limit`) client-side on the returned slice, so adapters may either filter natively or return a superset.

## Method Reference

### `TaskStore` to Protocol v1 Mapping

| `TaskStore` method | Protocol v1 RPC method(s) |
| --- | --- |
| `Capabilities` | `capabilities` |
| `List` | `dispatchable` |
| `Ready` | `dispatchable` (defaults `Statuses` to `["open"]` when empty) |
| `Get` | `dispatchable` (`IDs: [id]`, `IncludeClosed: true`, `Unlimited: true`) |
| `Create` | `create_task`, then `put_metadata` per `CreateInput.Metadata` entry |
| `Update` | `dispatchable` (guard read, only when `Title != nil`), `rename_task` (if `Title != nil`), `defer` (if `DeferUntil != nil`), then `Get` |
| `Claim` | `claim` |
| `Release` | `release` |
| `Heartbeat` | `heartbeat` |
| `Close` | `close` |
| `AddDependency` | Not in v1 (returns `ErrUnsupported` client-side) |
| `RemoveDependency` | Not in v1 (returns `ErrUnsupported` client-side) |
| `Dependencies` | `dispatchable` via `Get` (returns `Task.BlockedBy`) |
| `AddLabel` | `dispatchable` (guard read), `move_task` |
| `RemoveLabel` | `dispatchable` (guard read), `move_task` |
| `AddComment` | `comment` |
| `Comments` | Not in v1 (returns `ErrUnsupported` client-side) |
| `GetMetadata` | `get_metadata` |
| `SetMetadata` | `put_metadata` |
| `Revision` (`Revisioner`) | `revision` *(optional)* |

---

### `capabilities`

Returns the adapter's runtime feature flags.

**Request:**
```json
{"version": 1, "method": "capabilities", "actor": "worker-1", "params": {}}
```

**Response:**
```json
{
  "version": 1,
  "result": {
    "rename_task": true,
    "move_task": true,
    "delete_task": false,
    "atomic_claim": true,
    "cross_host_claim": false,
    "metadata": true,
    "mutable_labels": true,
    "revision": true
  }
}
```

---

### `dispatchable`

Lists tasks matching `params.query`. Used by `List`, `Ready`, `Get`, and `Dependencies`.

**Request (`List` / `Ready`):**
```json
{
  "version": 1,
  "method": "dispatchable",
  "actor": "worker-1",
  "params": {
    "query": {
      "Statuses": ["open"],
      "Labels": ["backend"],
      "Unlimited": true
    }
  }
}
```

**Request (`Get`):**
```json
{
  "version": 1,
  "method": "dispatchable",
  "actor": "worker-1",
  "params": {
    "query": {
      "IDs": ["task-1"],
      "Unlimited": true,
      "IncludeClosed": true
    }
  }
}
```

**Response:** JSON array of `Issue` objects (`[]` when no tasks match).
```json
{
  "version": 1,
  "result": [
    {
      "ID": "task-1",
      "Title": "Ship v0.2 docs",
      "Status": "open",
      "Labels": ["backend"]
    }
  ]
}
```

---

### `create_task`

Creates a new open task. `labels` may be `null` or an array of strings. `description`, `type`, `priority`, and `assignee` are optional: `taskstore` sends each one only when the matching `CreateInput` field is set (non-empty string, or non-nil `Priority`). A param that is absent means the caller set nothing, so the adapter should leave the field at its default (empty string, or backend-chosen priority). Adapters that ignore unknown params keep working unchanged.

**Request:**
```json
{
  "version": 1,
  "method": "create_task",
  "actor": "worker-1",
  "params": {
    "title": "Ship v0.2 docs",
    "labels": ["docs"],
    "description": "Write protocol reference and examples",
    "type": "task",
    "priority": 1,
    "assignee": "worker-1"
  }
}
```

**Response:** The created `Issue` object.
```json
{
  "version": 1,
  "result": {
    "ID": "task-1",
    "Title": "Ship v0.2 docs",
    "Status": "open",
    "Labels": ["docs"]
  }
}
```

If `CreateInput.Metadata` is non-empty, `taskstore` follows `create_task` with one `put_metadata` call per entry. Protocol v1 `Create` forwards `title`, `labels`, `description`, `type`, `priority`, `assignee`, and `metadata`; other `CreateInput` fields do not exist. Adapters that persist the optional params should echo them on the created `Issue` so `Create` and `Get` return the stored values.

---

### `rename_task`

Updates a task's title, guarded by `if_status` and `if_assignee`. The guards are the caller's expected **current** state, not a fixed invariant: before a guarded write, `taskstore` reads the task with `dispatchable` and sends its current `status` (normalized by `taskstore`) and `assignee`. A guarded write therefore fails with `lost_race` only when the task's state changed between that read and the write. If the guard read fails (for example `not_found`), `taskstore` returns that error and sends no `rename_task` request.

**Request:**
```json
{
  "version": 1,
  "method": "rename_task",
  "actor": "worker-1",
  "params": {
    "id": "task-1",
    "title": "Ship v0.2 documentation",
    "if_status": "in_progress",
    "if_assignee": "worker-1"
  }
}
```

An open, unassigned task sends `"if_status": "open"` and `"if_assignee": ""`.

**Response:**
```json
{"version": 1, "result": {}}
```

Return `lost_race` if the guard does not match, or `not_found` if `id` does not exist. After `rename_task` succeeds, `taskstore` fetches the updated task via `dispatchable`.

---

### `defer`

Defers a task until an RFC 3339 UTC timestamp.

**Request:**
```json
{
  "version": 1,
  "method": "defer",
  "actor": "worker-1",
  "params": {
    "id": "task-1",
    "until": "2026-02-01T00:00:00Z",
    "reason": "deferred"
  }
}
```

**Response:**
```json
{"version": 1, "result": {}}
```

---

### `claim`

Claims a task for `request.actor`, transitioning it to `in_progress` and setting `Assignee` to `request.actor`.

**Request:**
```json
{
  "version": 1,
  "method": "claim",
  "actor": "worker-1",
  "params": {
    "id": "task-1"
  }
}
```

**Response:** The updated `Issue` object.
```json
{
  "version": 1,
  "result": {
    "ID": "task-1",
    "Title": "Ship v0.2 docs",
    "Status": "in_progress",
    "Assignee": "worker-1"
  }
}
```

Return `lost_race` if the task is already closed or claimed by another actor, or `not_found` if `id` does not exist.

---

### `release`

Releases a claimed task back to `open` and clears its assignee.

**Request:**
```json
{
  "version": 1,
  "method": "release",
  "actor": "worker-1",
  "params": {
    "id": "task-1"
  }
}
```

**Response:**
```json
{"version": 1, "result": {}}
```

Return `not_owner` if `request.actor` does not own the claim, or `not_found` if `id` does not exist.

---

### `heartbeat`

Verifies or renews an active claim lease for `request.actor`.

**Request:**
```json
{
  "version": 1,
  "method": "heartbeat",
  "actor": "worker-1",
  "params": {
    "id": "task-1"
  }
}
```

**Response:**
```json
{"version": 1, "result": {}}
```

Return `not_owner` if the task is not `in_progress` or is held by a different actor.

---

### `close`

Closes a task. If `if_assignee` is non-empty, the adapter should reject the close with `lost_race` when the task's current assignee differs.

**Request:**
```json
{
  "version": 1,
  "method": "close",
  "actor": "worker-1",
  "params": {
    "id": "task-1",
    "if_assignee": "worker-1",
    "reason": "completed"
  }
}
```

**Response:**
```json
{"version": 1, "result": {}}
```

---

### `move_task`

Adds and/or removes labels on a task, guarded by `if_status` and `if_assignee`. Used by both `AddLabel` and `RemoveLabel`. As with `rename_task`, the guards are the caller's expected **current** state: `taskstore` reads the task with `dispatchable` first and sends its current `status` and `assignee`, so a guarded write fails with `lost_race` only when the task changed between that read and the write. A failed guard read returns that error and sends no `move_task` request.

**Request (`AddLabel`):**
```json
{
  "version": 1,
  "method": "move_task",
  "actor": "worker-1",
  "params": {
    "id": "task-1",
    "label": "urgent",
    "remove_labels": [],
    "if_status": "in_progress",
    "if_assignee": "worker-1"
  }
}
```

**Request (`RemoveLabel`):**
```json
{
  "version": 1,
  "method": "move_task",
  "actor": "worker-1",
  "params": {
    "id": "task-1",
    "label": "",
    "remove_labels": ["urgent"],
    "if_status": "open",
    "if_assignee": ""
  }
}
```

**Response:**
```json
{"version": 1, "result": {}}
```

---

### `comment`

Appends a comment or note to a task.

**Request:**
```json
{
  "version": 1,
  "method": "comment",
  "actor": "worker-1",
  "params": {
    "id": "task-1",
    "body": "PR opened and waiting for CI"
  }
}
```

**Response:**
```json
{"version": 1, "result": {}}
```

---

### `get_metadata`

Reads a single string metadata value for `key` on task `id`.

**Request:**
```json
{
  "version": 1,
  "method": "get_metadata",
  "actor": "worker-1",
  "params": {
    "id": "task-1",
    "key": "pr_url"
  }
}
```

**Response:** Note that `result` is a JSON **string** (not an object). Return `""` when the key is unset on an existing task, or `not_found` when `id` does not exist.
```json
{
  "version": 1,
  "result": "https://github.com/org/repo/pull/42"
}
```

---

### `put_metadata`

Writes a string metadata key-value pair on task `id`.

**Request:**
```json
{
  "version": 1,
  "method": "put_metadata",
  "actor": "worker-1",
  "params": {
    "id": "task-1",
    "key": "pr_url",
    "value": "https://github.com/org/repo/pull/42"
  }
}
```

**Response:**
```json
{"version": 1, "result": {}}
```

---

### `revision` *(optional)*

Returns an opaque non-empty store-level revision token that changes whenever any task changes. Advertise `"revision": true` in `capabilities` when implemented; adapters that do not implement `revision` should return `"error": {"code": "unsupported", ...}`.

**Request:**
```json
{
  "version": 1,
  "method": "revision",
  "actor": "worker-1",
  "params": {}
}
```

**Response:** `result` may be a non-empty JSON string (preferred) or `{"revision": "..."}`.
```json
{
  "version": 1,
  "result": "rev-42"
}
```

## Operations Not Defined in Protocol v1

The `Command` adapter returns `ErrUnsupported` without spawning the subprocess for:

- `AddDependency` and `RemoveDependency`
- `Comments` (listing comments) and `List` with `ListQuery.IncludeComments: true`
- `Update` calls that set `ClearDefer`, `Description`, `Status`, `Priority`, or `Assignee` (only `Title` and `DeferUntil` are supported in v1)

## Reference Implementation

See [`examples/custom-adapter/`](examples/custom-adapter/) for a complete, standalone protocol v1 adapter written using only the Go standard library.
