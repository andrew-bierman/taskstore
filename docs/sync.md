# Syncing Two Stores with `taskstore sync`

`taskstore sync` reconciles two task stores using the library `Sync`
function. It is the only place that knows which side is the owner, which
assignee holds mirror tasks, and where the pairing state lives.

```sh
taskstore sync --config sync.yaml [--apply] [--watch] [--interval 60s] [--json]
```

Dry run is the default: nothing is written to either store or to the state
file. `--apply` writes. `--watch` repeats every `--interval` (minimum
10s), logs run errors to stderr and continues, and exits cleanly on
SIGINT/SIGTERM. Exit codes: `0` ok, `1` action errors / runtime failure,
`2` usage / config, `3` conflicts present.

## Config

```yaml
sync:
  owner: a            # REQUIRED, a|b: the only side where work is dispatched
                      # and where new tasks are picked up
  hold: {a: "", b: ""} # hold[non-owner] REQUIRED: assignee put on every
                      # mirror so dispatchers never pick it up. Omnigent
                      # accepts only a project role name or a person's email.
  two_way: false      # false: owner -> mirror only (with drift reporting).
                      # true: field edits on mirrors also flow back;
                      # creation is still owner -> mirror only
  conflict: skip       # two_way only: skip (default)|owner|mirror|newer|error
  fields: [title, description, status]
  max_creates: 20
  adopt_by_title: false
  state: sync.state.json   # default <config>.state.json; relative paths are
                           # relative to the config directory
  a: {adapter: ..., ...}  # exactly the existing task_store Config YAML
  b: {adapter: ..., ...}
```

Unknown YAML keys are rejected. An omnigent store must name `project_id`
explicitly in the file (no `OMNIGENT_PROJECT_ID` fallback); a board store
must name its `url` or `name` explicitly. Tokens are never printed.

## Safety model

- **Hold, not deletion.** Every mirror create sets `Assignee` to the hold
  value in the same `Create` call, so a dispatcher that lists unassigned
  work never sees a mirror. After each apply, a hold check over linked,
  not-closed mirror tasks sets the hold where the assignee is empty
  (covering adopted pairs) and reports `DOUBLE DISPATCH` where the mirror
  is assigned to someone else, without overriding it. Assignees are
  compared tolerantly of adapter qualification: a board may report a bare
  profile name as `<principal>+<profile>`.
- **Status on a held mirror.** Board `in_progress` goes through a claim,
  which assigns the task to the caller; the hold check restores the hold
  after such a write. Omnigent status writes preserve the assignee label.
  A status a store cannot hold is reported once and settled, not retried
  forever; the hold is never dropped to make a status write succeed.
- **Kill safety.** The state file is written after each successful mirror
  create/adopt (via `Checkpoint`) and again after each run, atomically
  (temp file + rename, mode `0600`), under a lock file so two runs cannot
  overlap. A killed process therefore does not duplicate tasks.
- **Fingerprint.** The state file records a fingerprint of both stores
  (adapter plus url/project/path, no secrets). A state file whose
  fingerprint differs, or that is corrupt, is refused instead of merged.

## Releasing a task to a worker

```yaml
sync:
  hold: {b: hq-mirror}
  release: {label: factory, claimant: "lambe@"}
```

An owner task carrying `label` gets that label on its mirror and the hold is
lifted, so a worker that claims by label can take it. A claim by an assignee
starting with `claimant` is not reported as a double dispatch. Removing the
label from the owner removes it from the mirror and holds the mirror again.
Both keys are required together.

Once the worker holds the mirror, its status is the worker's: a status change
on the owner side is reported once and not written, so it cannot wake a
deferred task or undo a parked one. Closing and reopening still pass.

When the owner task closes, its mirror closes too if the hold owns it or the
worker has stopped (any status but `in_progress`). While the worker runs, the
mirror stays open, the run says so without failing, and the next run tries
again. A mirror held by anyone else is never forced.

## What is not synced

Not synced: claims, assignees, comments, labels, dependencies. Only the
configured `fields` (title, description, status, priority) move. In
one-way mode, when the non-source side changed a selected field, a
`drift` action is reported and nothing is written for it; if the source
also changed it, the source wins and the drift is still reported.

## State file

JSON: `{version, fingerprint, links}`. It is plain data; keep it next to
the config, back it up with the stores, and do not hand-edit it. A
fingerprint mismatch means the config changed (different store, url,
project, or path) — re-sync from scratch rather than editing the file.

## Scheduling (documentation only)

Run it on a timer; a dry run is a cheap health check:

```sh
# systemd user timer (install nothing; create the units yourself)
# ~/.config/systemd/user/taskstore-sync.service
# [Unit]
# Description=Sync task stores
# [Service]
# ExecStart=/path/to/taskstore sync --config /path/to/sync.yaml --apply
#
# ~/.config/systemd/user/taskstore-sync.timer
# [Unit]
# Description=Sync task stores every 5 minutes
# [Timer]
# OnBootSec=2min
# OnUnitActiveSec=5min
# Persistent=true
#
# systemctl --user enable --now taskstore-sync.timer
```

Or a cron line: `*/5 * * * * taskstore sync --config /path/to/sync.yaml --apply >> /path/to/sync.log 2>&1`.

## GitHub Projects as the owner

`gh_projects.query` reads one slice of a project over REST instead of the whole
board over GraphQL. It needs `read_only: true`, so keep `two_way: false`. An
item that leaves the filter (archived or removed) is reported as an orphan and
its mirror is left alone.

```yaml
a:
  adapter: gh-projects
  read_only: true
  gh_projects: {owner: me, project_number: 5, query: "repo:me/app is:issue"}
```

## Board mirrors

When the non-owner side is a board:

- The hold reserves each mirror, so a claim is refused. The board still lists
  reserved tasks as ready, so a dispatcher sees them and loses the claim.
- `in_progress` is not shown: on a board that is a claim. It is reported once.
- Closing on the owner side cancels the mirror. A canceled board task is final,
  so reopening the owner task is reported once and the mirror stays closed.

On Omnigent the hold must be a project role or a person's email, and tickets
exist only in Factory projects. Use a project whose Factory settings cannot
start work for that assignee, and consider `reliability: {enabled: false}` in
its config so reminders do not wake agents about mirrors.
