package taskstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// SyncField names a task field that [Sync] reconciles.
type SyncField string

const (
	// SyncTitle reconciles Task.Title.
	SyncTitle SyncField = "title"
	// SyncDescription reconciles Task.Description.
	SyncDescription SyncField = "description"
	// SyncStatus reconciles the normalized Task.Status.
	SyncStatus SyncField = "status"
	// SyncPriority reconciles Task.Priority. It is not synced by default
	// because many backends cannot store every priority.
	SyncPriority SyncField = "priority"
)

// SyncSide identifies one of the two stores passed to [Sync].
type SyncSide string

const (
	// SyncSideA is the first store passed to [Sync].
	SyncSideA SyncSide = "a"
	// SyncSideB is the second store passed to [Sync].
	SyncSideB SyncSide = "b"
)

// SyncDirection selects which way changes flow.
type SyncDirection string

const (
	// SyncBoth propagates changes and new tasks both ways (the default).
	SyncBoth SyncDirection = ""
	// SyncAToB treats store A as the source: only A's changes and new tasks
	// are written to B, and B's own edits are never copied back.
	SyncAToB SyncDirection = "a_to_b"
	// SyncBToA treats store B as the source.
	SyncBToA SyncDirection = "b_to_a"
)

// SyncConflictPolicy decides which side wins when both sides changed the same
// field to different values since the last sync.
type SyncConflictPolicy string

const (
	// SyncPreferA overwrites B with A's value (the default).
	SyncPreferA SyncConflictPolicy = ""
	// SyncPreferB overwrites A with B's value.
	SyncPreferB SyncConflictPolicy = "prefer_b"
	// SyncPreferNewer keeps the value from the task with the later UpdatedAt,
	// falling back to A when either timestamp is missing or they are equal.
	SyncPreferNewer SyncConflictPolicy = "prefer_newer"
	// SyncSkipConflicts leaves both sides untouched and reports the conflict
	// again on every run until the two values agree.
	SyncSkipConflicts SyncConflictPolicy = "skip"
	// SyncFailOnConflict plans the run dry first and, if any field conflicts,
	// writes nothing and returns an error matching ErrSyncConflict.
	SyncFailOnConflict SyncConflictPolicy = "fail"
)

// ErrSyncConflict is returned when SyncOptions.Conflict is
// SyncFailOnConflict and the dry planning pass found a conflict. The
// returned SyncResult carries the conflict actions and the unchanged State.
var ErrSyncConflict = errors.New("sync conflict")

// SyncSnapshot records the synced field values one side held after a sync.
type SyncSnapshot struct {
	// Title is the task title.
	Title string `json:"title,omitempty"`
	// Description is the task description.
	Description string `json:"description,omitempty"`
	// Status is the normalized task status.
	Status Status `json:"status,omitempty"`
	// Priority is the task priority.
	Priority int `json:"priority"`
}

// SyncLink pairs a task in store A with its counterpart in store B.
type SyncLink struct {
	// A is the task ID in store A.
	A string `json:"a"`
	// B is the task ID in store B.
	B string `json:"b"`
	// BaseA holds the values store A reported when the pair was last synced.
	BaseA SyncSnapshot `json:"base_a"`
	// BaseB holds the values store B reported when the pair was last synced.
	// It can differ from BaseA when a backend normalizes what it stores.
	BaseB SyncSnapshot `json:"base_b"`
	// Missing names the side whose task has been deleted. The link is kept
	// so the surviving task is not mirrored again.
	Missing SyncSide `json:"missing,omitempty"`
}

// SyncState is the link table [Sync] needs between runs. It is plain data:
// marshal [SyncResult.State] after each run and pass it back next time.
type SyncState struct {
	// Links lists every known pair.
	Links []SyncLink `json:"links,omitempty"`
}

// SyncOptions configures [Sync]. The zero value syncs titles, descriptions,
// and statuses both ways, with store A winning conflicts.
type SyncOptions struct {
	// State is the [SyncResult.State] of the previous run. An empty state
	// treats every task as unlinked.
	State SyncState
	// Fields selects the fields to reconcile; nil means SyncTitle,
	// SyncDescription, and SyncStatus. Edits to a linked pair's other fields
	// stay pending until a run that selects them.
	Fields []SyncField
	// Direction restricts the flow of changes; the zero value is SyncBoth.
	Direction SyncDirection
	// Conflict picks the winner when both sides changed a field; the zero
	// value is SyncPreferA. It is ignored for one-way directions, where the
	// source always wins.
	Conflict SyncConflictPolicy
	// Match optionally pairs an unlinked task in A with an unlinked task in
	// B instead of mirroring both, for example [SyncMatchTitle]. Fields
	// that differ on an adopted pair are resolved as conflicts. Use it to
	// recover when the state was lost, otherwise every task is duplicated.
	Match func(a, b Task) bool
	// Select reports whether an unlinked task on side should be mirrored to
	// the other store. Nil mirrors every task that is not closed.
	Select func(side SyncSide, task Task) bool
	// MaxCreates caps the tasks created in one run when greater than zero,
	// as a guard against mass duplication.
	MaxCreates int
	// DryRun reports the planned actions without writing to either store
	// and returns State unchanged.
	DryRun bool
	// PrepareCreate, when non-nil, transforms every mirror CreateInput
	// (including retries) before it is sent to the target store.
	PrepareCreate func(target SyncSide, in CreateInput) CreateInput
	// Checkpoint, when non-nil, is called after each successful mirror
	// create or adopt with a state safe to persist (all links processed so
	// far plus every not-yet-processed link from the previous state). A
	// checkpoint error aborts further creates. Not called in DryRun.
	Checkpoint func(SyncState) error
	// ReportDrift, in a one-way direction, records a SyncActionDrift for
	// each selected field the non-source side changed since the last sync,
	// without writing it. If the source also changed the field, the source
	// still wins and the drift is reported alongside the update.
	ReportDrift bool
}

// SyncActionKind classifies a [SyncAction].
type SyncActionKind string

const (
	// SyncActionCreate mirrors an unlinked task into the target store.
	SyncActionCreate SyncActionKind = "create"
	// SyncActionUpdate writes changed fields to the target store.
	SyncActionUpdate SyncActionKind = "update"
	// SyncActionAdopt links two existing tasks through SyncOptions.Match.
	SyncActionAdopt SyncActionKind = "adopt"
	// SyncActionConflict reports fields both sides changed. Target is the
	// side that was overwritten, or empty when the conflict was skipped.
	SyncActionConflict SyncActionKind = "conflict"
	// SyncActionOrphan reports that the task on side Target was deleted.
	SyncActionOrphan SyncActionKind = "orphan"
	// SyncActionDrift reports that the non-source side changed a field in a
	// one-way sync (ReportDrift). Nothing is written for it.
	SyncActionDrift SyncActionKind = "drift"
)

// SyncChange describes one field value before and after a sync action.
type SyncChange struct {
	// Field is the reconciled field.
	Field SyncField `json:"field"`
	// From is the current target value for update actions, empty for conflicts.
	From string `json:"from,omitempty"`
	// To is the written value for update actions, empty for conflicts.
	To string `json:"to,omitempty"`
	// A is the value held by store A for conflict and drift actions.
	A string `json:"a,omitempty"`
	// B is the value held by store B for conflict and drift actions.
	B string `json:"b,omitempty"`
}

// SyncAction describes one step [Sync] took, planned, or failed.
type SyncAction struct {
	// Kind classifies the action.
	Kind SyncActionKind `json:"kind"`
	// Target is the side the action wrote to or concerns.
	Target SyncSide `json:"target,omitempty"`
	// A is the task ID in store A, when known.
	A string `json:"a,omitempty"`
	// B is the task ID in store B, when known.
	B string `json:"b,omitempty"`
	// Fields lists the affected fields for update and conflict actions.
	Fields []SyncField `json:"fields,omitempty"`
	// Title is the source task title for create actions.
	Title string `json:"title,omitempty"`
	// Changes carries per-field detail: for updates, From is the current
	// target value and To is the written value; for conflicts and drift,
	// A and B are the two sides' values. Present in dry runs too.
	Changes []SyncChange `json:"changes,omitempty"`
	// Err is the failure for this action, or nil when it succeeded.
	Err error `json:"-"`
}

// SyncResult reports what a [Sync] run did.
type SyncResult struct {
	// State is the link table to persist and pass to the next run.
	State SyncState `json:"state"`
	// Actions lists every action in the order it was attempted.
	Actions []SyncAction `json:"actions,omitempty"`
}

// Err joins the errors of every failed action, or returns nil when all
// actions succeeded.
func (r SyncResult) Err() error {
	var errs []error
	for _, act := range r.Actions {
		if act.Err != nil {
			errs = append(errs, fmt.Errorf("sync %s (a=%q b=%q): %w", act.Kind, act.A, act.B, act.Err))
		}
	}
	return errors.Join(errs...)
}

// SyncMatchTitle is a [SyncOptions.Match] function pairing tasks whose
// non-blank titles are equal after trimming space and ignoring case.
func SyncMatchTitle(a, b Task) bool {
	title := strings.TrimSpace(a.Title)
	return title != "" && strings.EqualFold(title, strings.TrimSpace(b.Title))
}

// Sync reconciles the tasks of two stores, for example a GitHub Projects
// board and an Omnigent project.
//
// Neither store has to support metadata: the pairing lives in
// [SyncOptions.State], which the caller persists between runs. For every
// linked pair Sync compares each field with the value that side held after
// the previous run. A field changed on one side is written to the other; a
// field changed on both sides to different values is a conflict resolved by
// [SyncOptions.Conflict]. Unlinked tasks are mirrored into the other store.
// A task deleted on one side orphans its link and leaves the survivor alone.
// Assignees, claims, labels, comments, and dependencies are not synced.
//
// A failure on one task does not stop the run: it is recorded on its
// [SyncAction] (see [SyncResult.Err]) and retried next time. Sync itself
// returns an error only when it cannot proceed (invalid options, a failed
// List, or a done context), and then still returns a State that is safe to
// persist.
func Sync(ctx context.Context, a, b TaskStore, opts SyncOptions) (SyncResult, error) {
	res := SyncResult{State: SyncState{Links: slices.Clone(opts.State.Links)}}
	if a == nil || b == nil {
		return res, fmt.Errorf("%w: sync requires two stores", ErrInvalidConfig)
	}
	fields, err := resolveSyncOptions(opts)
	if err != nil {
		return res, err
	}
	if opts.Conflict == SyncFailOnConflict {
		planOpts := opts
		planOpts.DryRun = true
		planOpts.Conflict = SyncPreferA
		plan, planErr := Sync(ctx, a, b, planOpts)
		if planErr != nil {
			return plan, planErr
		}
		conflicts := 0
		for _, act := range plan.Actions {
			if act.Kind == SyncActionConflict {
				conflicts++
			}
		}
		if conflicts > 0 {
			return SyncResult{State: opts.State, Actions: plan.Actions}, fmt.Errorf("%w: %d conflict(s)", ErrSyncConflict, conflicts)
		}
	}

	var tasks [2]map[string]Task
	var order [2][]Task
	for i, store := range [2]TaskStore{a, b} {
		listed, err := store.List(ctx, ListQuery{IncludeClosed: true})
		if err != nil {
			return res, fmt.Errorf("sync: list store %s: %w", syncSide(i), err)
		}
		tasks[i] = make(map[string]Task, len(listed))
		for _, t := range listed {
			if _, dup := tasks[i][t.ID]; dup || t.ID == "" || t.Status == syncTombstone {
				continue
			}
			tasks[i][t.ID] = t
			order[i] = append(order[i], t)
		}
	}

	run := &syncRun{ctx: ctx, stores: [2]TaskStore{a, b}, opts: opts, fields: fields}
	for i := range tasks {
		run.known[i] = make(map[string]bool, len(tasks[i]))
		for id := range tasks[i] {
			run.known[i][id] = true
		}
	}
	linked := [2]map[string]bool{{}, {}}
	links := make([]SyncLink, 0, len(opts.State.Links))
	for n, link := range opts.State.Links {
		if err := ctx.Err(); err != nil {
			if !opts.DryRun {
				res.State.Links = append(links, opts.State.Links[n:]...)
			}
			res.Actions = run.actions
			return res, err
		}
		linked[0][link.A], linked[1][link.B] = true, true
		if kept, ok := run.syncLink(link, tasks); ok {
			links = append(links, kept)
		}
	}

	var unlinked [2][]Task
	for i := range order {
		for _, t := range order[i] {
			if !linked[i][t.ID] {
				unlinked[i] = append(unlinked[i], t)
			}
		}
	}
	var abort error
	if opts.Match != nil {
		taken := make(map[string]bool)
		rest := unlinked[0][:0:0]
		for _, ta := range unlinked[0] {
			if ctx.Err() != nil {
				rest = append(rest, ta)
				continue
			}
			idx := slices.IndexFunc(unlinked[1], func(tb Task) bool { return !taken[tb.ID] && opts.Match(ta, tb) })
			if idx < 0 {
				rest = append(rest, ta)
				continue
			}
			tb := unlinked[1][idx]
			taken[tb.ID] = true
			run.record(SyncAction{Kind: SyncActionAdopt, A: ta.ID, B: tb.ID})
			adopted := run.reconcile(SyncLink{A: ta.ID, B: tb.ID}, ta, tb, true)
			if !opts.DryRun {
				links = append(links, adopted)
				if err := run.checkpoint(SyncState{Links: slices.Clone(links)}); err != nil {
					abort = err
					break
				}
			}
		}
		unlinked[0] = rest
		unlinked[1] = slices.DeleteFunc(slices.Clone(unlinked[1]), func(tb Task) bool { return taken[tb.ID] })
	}

	for src := range unlinked {
		if abort != nil {
			break
		}
		if (src == 0 && opts.Direction == SyncBToA) || (src == 1 && opts.Direction == SyncAToB) {
			continue
		}
		for _, t := range unlinked[src] {
			if abort = ctx.Err(); abort != nil {
				break
			}
			if !run.selected(syncSide(src), t) {
				continue
			}
			if link, ok := run.mirror(src, t); ok {
				links = append(links, link)
				if err := run.checkpoint(SyncState{Links: slices.Clone(links)}); err != nil {
					abort = err
					break
				}
			}
		}
	}
	if !opts.DryRun {
		res.State.Links = links
	}
	res.Actions = run.actions
	return res, abort
}

// syncLeftoverTimeout bounds the lookup after a failed Create, which does not
// stop with the caller's context.
const syncLeftoverTimeout = 30 * time.Second

// syncTombstone is the raw status beads trackers give a deleted task. br still
// serves such a task from Get, so Sync has to read it as not found.
const syncTombstone Status = "tombstone"

type syncRun struct {
	ctx     context.Context
	stores  [2]TaskStore
	opts    SyncOptions
	fields  []SyncField
	actions []SyncAction
	creates int
	// known holds every task ID seen or created per store, so a task that a
	// failed Create left behind can be told apart from an existing one.
	known [2]map[string]bool
}

func (r *syncRun) record(act SyncAction) { r.actions = append(r.actions, act) }

func (r *syncRun) checkpoint(state SyncState) error {
	if r.opts.Checkpoint == nil || r.opts.DryRun {
		return nil
	}
	return r.opts.Checkpoint(state)
}

func (r *syncRun) selected(side SyncSide, t Task) bool {
	if r.opts.Select != nil {
		return r.opts.Select(side, t)
	}
	return t.Status != StatusClosed
}

// get reads one task from store i, reporting a deleted one as ErrNotFound.
func (r *syncRun) get(i int, id string) (Task, error) {
	t, err := r.stores[i].Get(r.ctx, id)
	if err == nil && t.Status == syncTombstone {
		return Task{}, fmt.Errorf("%w: %s is deleted", ErrNotFound, id)
	}
	return t, err
}

// syncLink brings one known pair up to date. It reports false when the link
// should be dropped because both tasks are gone.
func (r *syncRun) syncLink(link SyncLink, tasks [2]map[string]Task) (SyncLink, bool) {
	ids := [2]string{link.A, link.B}
	survivor := 0
	if link.Missing == SyncSideA {
		survivor = 1
	}
	if _, restored := tasks[1-survivor][ids[1-survivor]]; restored {
		// The deleted task is back (undeleted, unarchived): sync it again.
		link.Missing = ""
	}
	if link.Missing != "" {
		// Keep the tombstone only while the surviving task still exists.
		if _, listed := tasks[survivor][ids[survivor]]; listed {
			return link, true
		}
		// As below, only a NotFound proves the survivor is gone; dropping
		// the tombstone early would mirror it again.
		_, err := r.get(survivor, ids[survivor])
		return link, !errors.Is(err, ErrNotFound)
	}
	var pair [2]Task
	var gone [2]bool
	for i := range pair {
		t, ok := tasks[i][ids[i]]
		if !ok {
			// List may lag or page; only a NotFound from Get proves deletion.
			var err error
			t, err = r.get(i, ids[i])
			if errors.Is(err, ErrNotFound) {
				gone[i] = true
				continue
			}
			if err == nil && strings.TrimSpace(t.Title) == "" {
				// Hidden from List and blank: content the caller cannot
				// see (a redacted board item) must not be synced as empty.
				err = fmt.Errorf("%w: task %s is not readable", ErrUnsupported, ids[i])
			}
			if err != nil {
				r.record(SyncAction{Kind: SyncActionUpdate, Target: syncSide(i), A: link.A, B: link.B, Err: err})
				return link, true
			}
		}
		pair[i] = t
	}
	switch {
	case gone[0] && gone[1]:
		return link, false
	case gone[0] || gone[1]:
		missing := SyncSideA
		if gone[1] {
			missing = SyncSideB
		}
		r.record(SyncAction{Kind: SyncActionOrphan, Target: missing, A: link.A, B: link.B})
		if !r.opts.DryRun {
			link.Missing = missing
		}
		return link, true
	}
	return r.reconcile(link, pair[0], pair[1], false), true
}

// reconcile merges one pair field by field and returns the link with the
// bases advanced for every field that is now settled. A fresh link has no
// history, so every differing field counts as a conflict.
func (r *syncRun) reconcile(link SyncLink, ta, tb Task, fresh bool) SyncLink {
	cur := [2]SyncSnapshot{snapshotTask(ta), snapshotTask(tb)}
	base := [2]SyncSnapshot{link.BaseA, link.BaseB}
	for i, t := range [2]Task{ta, tb} {
		// A leased claim that ran out reads as open while the backend still
		// calls it claimed. Nobody reopened the task, so do not reopen the
		// other side; if that side is open too, they already agree.
		if !fresh && t.State == "claimed" && t.Status == StatusOpen &&
			base[i].Status == StatusInProgress && cur[1-i].Status != StatusOpen {
			cur[i].Status = StatusInProgress
		}
	}
	next := cur
	// A field this run does not sync is not settled by it: keep its bases on
	// an established link so a pending edit is not lost, and cross them on a
	// fresh adoption so a differing value still reads as a conflict next time.
	for _, f := range []SyncField{SyncTitle, SyncDescription, SyncStatus, SyncPriority} {
		if slices.Contains(r.fields, f) {
			continue
		}
		for i := range next {
			if fresh {
				next[i].set(f, cur[1-i].get(f))
			} else {
				next[i].set(f, base[i].get(f))
			}
		}
	}
	var want [2]map[SyncField]string
	var conflicts []SyncField
	var drift []SyncField
	nonSource := -1
	if r.opts.ReportDrift && !fresh {
		switch r.opts.Direction {
		case SyncAToB:
			nonSource = 1
		case SyncBToA:
			nonSource = 0
		}
	}
	// retry leaves field f unsettled after a failed write to side loser, so
	// the next run sees the winner as changed and writes again. A fresh link
	// has no bases to keep: both become the loser's current value. So do those
	// of a conflict, which is decided already: deciding it again could pick the
	// other side, since this run's own writes make the loser look newer.
	retry := func(f SyncField, loser int) {
		for i := range next {
			if fresh || slices.Contains(conflicts, f) {
				next[i].set(f, cur[loser].get(f))
			} else {
				next[i].set(f, base[i].get(f))
			}
		}
	}
	// skip leaves a conflict on f in place so it is reported again. On a
	// fresh link the bases are crossed, which makes both sides read as changed.
	skip := func(f SyncField) {
		for i := range next {
			if fresh {
				next[i].set(f, cur[1-i].get(f))
			} else {
				next[i].set(f, base[i].get(f))
			}
		}
	}

	for _, f := range r.fields {
		av, bv := cur[0].get(f), cur[1].get(f)
		if av == bv {
			continue
		}
		if nonSource >= 0 && cur[nonSource].get(f) != base[nonSource].get(f) {
			drift = append(drift, f)
		}
		aChanged := fresh || av != base[0].get(f)
		bChanged := fresh || bv != base[1].get(f)
		winner := -1
		switch {
		case r.opts.Direction == SyncAToB:
			if aChanged {
				winner = 0
			}
		case r.opts.Direction == SyncBToA:
			if bChanged {
				winner = 1
			}
		case aChanged && bChanged:
			conflicts = append(conflicts, f)
			winner = r.conflictWinner(ta, tb)
			if winner < 0 {
				skip(f)
			}
		case aChanged:
			winner = 0
		case bChanged:
			winner = 1
		}
		if winner >= 0 {
			loser := 1 - winner
			if want[loser] == nil {
				want[loser] = make(map[SyncField]string)
			}
			want[loser][f] = cur[winner].get(f)
		} else if nonSource >= 0 && cur[nonSource].get(f) != base[nonSource].get(f) {
			// Drift only: keep the base so the drift is reported again
			// until the source changes the field.
			skip(f)
		}
	}

	if len(conflicts) > 0 {
		act := SyncAction{Kind: SyncActionConflict, A: link.A, B: link.B, Fields: conflicts}
		for _, f := range conflicts {
			act.Changes = append(act.Changes, SyncChange{Field: f, A: cur[0].get(f), B: cur[1].get(f)})
		}
		if w := r.conflictWinner(ta, tb); w >= 0 {
			act.Target = syncSide(1 - w)
		}
		r.record(act)
	}
	if len(drift) > 0 {
		act := SyncAction{Kind: SyncActionDrift, A: link.A, B: link.B, Fields: drift}
		for _, f := range drift {
			act.Changes = append(act.Changes, SyncChange{Field: f, A: cur[0].get(f), B: cur[1].get(f)})
		}
		r.record(act)
	}
	ids := [2]string{link.A, link.B}
	for i := range want {
		if len(want[i]) == 0 {
			continue
		}
		act := SyncAction{Kind: SyncActionUpdate, Target: syncSide(i), A: link.A, B: link.B}
		for _, f := range r.fields {
			if v, ok := want[i][f]; ok {
				act.Fields = append(act.Fields, f)
				act.Changes = append(act.Changes, SyncChange{Field: f, From: cur[i].get(f), To: v})
			}
		}
		if !r.opts.DryRun {
			updated, applied, failed := applySyncFields(r.ctx, r.stores[i], ids[i], want[i])
			act.Err = failed.err()
			readBack := snapshotTask(updated)
			for _, f := range act.Fields {
				switch {
				case slices.Contains(applied, f):
					// Record what the store kept, which may be normalized.
					next[i].set(f, readBack.get(f))
				case syncUnwritable(failed[f]):
					// The store cannot hold this value. Settle on the two
					// current values: report it once, do not fail forever.
				default:
					retry(f, i)
				}
			}
		}
		r.record(act)
	}
	if r.opts.DryRun {
		return link
	}
	link.BaseA, link.BaseB = next[0], next[1]
	return link
}

// conflictWinner returns the index of the winning side, or -1 to skip.
func (r *syncRun) conflictWinner(ta, tb Task) int {
	switch r.opts.Conflict {
	case SyncPreferB:
		return 1
	case SyncSkipConflicts:
		return -1
	case SyncPreferNewer:
		if ta.UpdatedAt != nil && tb.UpdatedAt != nil && tb.UpdatedAt.After(*ta.UpdatedAt) {
			return 1
		}
	}
	return 0
}

// mirror creates a copy of t, which lives on side src, in the other store.
func (r *syncRun) mirror(src int, t Task) (SyncLink, bool) {
	dst := 1 - src
	ids := [2]string{}
	ids[src] = t.ID
	act := SyncAction{Kind: SyncActionCreate, Target: syncSide(dst), A: ids[0], B: ids[1], Title: t.Title}
	if r.opts.MaxCreates > 0 && r.creates >= r.opts.MaxCreates {
		act.Err = fmt.Errorf("%w: sync create limit (%d) reached", ErrUnsupported, r.opts.MaxCreates)
		r.record(act)
		return SyncLink{}, false
	}
	r.creates++
	if r.opts.DryRun {
		r.record(act)
		return SyncLink{}, false
	}

	input := CreateInput{Title: t.Title}
	if slices.Contains(r.fields, SyncDescription) {
		input.Description = t.Description
	}
	if slices.Contains(r.fields, SyncPriority) {
		priority := t.Priority
		input.Priority = &priority
	}
	created, found, err := r.create(dst, input)
	if err != nil && !found && input.Priority != nil && syncUnwritable(err) {
		// The store may only lack a place for the priority. Report that, but
		// do not keep the task from being mirrored because of it.
		input.Priority = nil
		var retryErr error
		if created, found, retryErr = r.create(dst, input); retryErr == nil {
			act.Err = fmt.Errorf("created %s but could not set priority %d: %w", created.ID, t.Priority, err)
			err = nil
		}
	}
	if err != nil && !found {
		act.Err = err
		r.record(act)
		return SyncLink{}, false
	}
	r.known[dst][created.ID] = true
	ids[dst] = created.ID
	act.A, act.B = ids[0], ids[1]

	bases := [2]SyncSnapshot{}
	bases[src] = snapshotTask(t)
	if slices.Contains(r.fields, SyncStatus) && created.Status != t.Status {
		updated, _, failed := applySyncFields(r.ctx, r.stores[dst], created.ID, map[SyncField]string{SyncStatus: string(t.Status)})
		if err := failed.err(); err != nil {
			act.Err = errors.Join(act.Err, fmt.Errorf("created %s but could not set status %q: %w", created.ID, t.Status, err))
			if !syncUnwritable(err) {
				// Pretend the source still has to change so the status is retried.
				bases[src].Status = created.Status
			}
		} else {
			created = updated
		}
	}
	bases[dst] = snapshotTask(created)
	if err != nil {
		// Create failed halfway, so a value missing from the copy was never
		// written rather than normalized: have the next run write it.
		for _, f := range []SyncField{SyncDescription, SyncPriority} {
			got := bases[dst].get(f)
			if slices.Contains(r.fields, f) && strings.TrimSpace(got) != strings.TrimSpace(bases[src].get(f)) {
				bases[src].set(f, got)
			}
		}
	}
	// Fields this run did not select were never copied. Settle both bases on
	// what the copy holds so the source reads as changed and lands next time.
	for _, f := range []SyncField{SyncTitle, SyncDescription, SyncStatus, SyncPriority} {
		if !slices.Contains(r.fields, f) {
			got := bases[dst].get(f)
			for i := range bases {
				bases[i].set(f, got)
			}
		}
	}
	r.record(act)
	return SyncLink{A: ids[0], B: ids[1], BaseA: bases[0], BaseB: bases[1]}, true
}

// create calls Create on store dst. A multi-step Create can fail after the task
// exists; unlinked, that task would be mirrored back and created again, so
// create looks for it and reports whether there is a task to link.
func (r *syncRun) create(dst int, input CreateInput) (Task, bool, error) {
	if r.opts.PrepareCreate != nil {
		input = r.opts.PrepareCreate(syncSide(dst), input)
	}
	created, err := r.stores[dst].Create(r.ctx, input)
	if err == nil && created.ID == "" {
		err = &AdapterError{Category: "sync", Cause: errors.New("created task has no id")}
	}
	if err == nil {
		return created, true, nil
	}
	leftover, found := r.findLeftover(dst, input.Title)
	return leftover, found, err
}

// findLeftover looks in store dst for a task with the given title that
// appeared during this run without Sync having linked it. Surrounding space is
// ignored because some backends trim titles. It still runs when
// the caller's context is done, since that is a way for Create to fail halfway.
func (r *syncRun) findLeftover(dst int, title string) (Task, bool) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.ctx), syncLeftoverTimeout)
	defer cancel()
	listed, err := r.stores[dst].List(ctx, ListQuery{IncludeClosed: true})
	if err != nil {
		return Task{}, false
	}
	for _, t := range listed {
		if t.ID != "" && t.Status != syncTombstone && !r.known[dst][t.ID] &&
			strings.TrimSpace(t.Title) == strings.TrimSpace(title) {
			return t, true
		}
	}
	return Task{}, false
}

// syncUnwritable reports whether err means the store cannot hold the value
// at all, as opposed to a failure worth retrying.
func syncUnwritable(err error) bool {
	return errors.Is(err, ErrUnsupported) || errors.Is(err, ErrInvalidConfig)
}

// syncFailures holds the error that kept each field from being written.
type syncFailures map[SyncField]error

// err joins the distinct failures in field order. They are told apart by
// message: a store may return an error type that panics when compared with ==.
func (f syncFailures) err() error {
	var errs []error
	seen := make(map[string]bool)
	for _, field := range []SyncField{SyncTitle, SyncDescription, SyncPriority, SyncStatus} {
		if err := f[field]; err != nil && !seen[err.Error()] {
			seen[err.Error()] = true
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// applySyncFields writes the wanted field values to one task. It returns the
// task as the store reports it afterwards, the fields that were written, and
// the error for each field that was not. Priority and status are written on
// their own, and title and description are split when writing both fails, so a
// value the store rejects does not hold back the other fields. A done context,
// a timeout, or a missing task stops the writes; the remaining fields fail
// with it.
func applySyncFields(ctx context.Context, store TaskStore, id string, want map[SyncField]string) (Task, []SyncField, syncFailures) {
	var (
		out     Task
		applied []SyncField
		failed  = syncFailures{}
		stopped error
	)
	write := func(fields ...SyncField) bool {
		err := stopped
		if err == nil {
			var updated Task
			if updated, err = writeSyncFields(ctx, store, id, fields, want); err == nil {
				out = updated
				applied = append(applied, fields...)
				return true
			}
			if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrNotFound) {
				stopped = err
			}
		}
		for _, f := range fields {
			failed[f] = err
		}
		return false
	}
	for _, group := range [][]SyncField{{SyncTitle, SyncDescription}, {SyncPriority}, {SyncStatus}} {
		var fields []SyncField
		for _, f := range group {
			if _, ok := want[f]; ok {
				fields = append(fields, f)
			}
		}
		if len(fields) == 0 || write(fields...) || len(fields) == 1 {
			continue
		}
		for _, f := range fields {
			if write(f) {
				delete(failed, f)
			}
		}
	}
	return out, applied, failed
}

func writeSyncFields(ctx context.Context, store TaskStore, id string, fields []SyncField, want map[SyncField]string) (Task, error) {
	var input UpdateInput
	for _, f := range fields {
		value := want[f]
		switch f {
		case SyncTitle:
			input.Title = &value
		case SyncDescription:
			input.Description = &value
		case SyncPriority:
			priority, err := strconv.Atoi(value)
			if err != nil {
				return Task{}, fmt.Errorf("%w: sync priority %q", ErrInvalidConfig, value)
			}
			input.Priority = &priority
		case SyncStatus:
			status := Status(value)
			if status == StatusClosed {
				// Close is the portable way to close; Update reopens.
				if err := store.Close(ctx, id, CloseInput{}); err != nil {
					return Task{}, err
				}
				return store.Get(ctx, id)
			}
			input.Status = &status
		}
	}
	return store.Update(ctx, id, input)
}

func resolveSyncOptions(opts SyncOptions) ([]SyncField, error) {
	switch opts.Direction {
	case SyncBoth, SyncAToB, SyncBToA:
	default:
		return nil, fmt.Errorf("%w: unknown sync direction %q", ErrInvalidConfig, opts.Direction)
	}
	switch opts.Conflict {
	case SyncPreferA, SyncPreferB, SyncPreferNewer, SyncSkipConflicts, SyncFailOnConflict:
	default:
		return nil, fmt.Errorf("%w: unknown sync conflict policy %q", ErrInvalidConfig, opts.Conflict)
	}
	fields := opts.Fields
	if fields == nil {
		fields = []SyncField{SyncTitle, SyncDescription, SyncStatus}
	}
	var out []SyncField
	for _, f := range fields {
		switch f {
		case SyncTitle, SyncDescription, SyncStatus, SyncPriority:
		default:
			return nil, fmt.Errorf("%w: unknown sync field %q", ErrInvalidConfig, f)
		}
		if !slices.Contains(out, f) {
			out = append(out, f)
		}
	}
	seen := [2]map[string]bool{{}, {}}
	for _, link := range opts.State.Links {
		ids := [2]string{link.A, link.B}
		for i, id := range ids {
			if strings.TrimSpace(id) == "" {
				return nil, fmt.Errorf("%w: sync link has an empty task id for store %s", ErrInvalidConfig, syncSide(i))
			}
			if seen[i][id] {
				return nil, fmt.Errorf("%w: task %q in store %s appears in more than one sync link", ErrInvalidConfig, id, syncSide(i))
			}
			seen[i][id] = true
		}
		switch link.Missing {
		case "", SyncSideA, SyncSideB:
		default:
			return nil, fmt.Errorf("%w: unknown sync side %q", ErrInvalidConfig, link.Missing)
		}
	}
	return out, nil
}

func syncSide(i int) SyncSide {
	if i == 0 {
		return SyncSideA
	}
	return SyncSideB
}

func snapshotTask(t Task) SyncSnapshot {
	return SyncSnapshot{Title: t.Title, Description: t.Description, Status: t.Status, Priority: t.Priority}
}

func (s SyncSnapshot) get(f SyncField) string {
	switch f {
	case SyncTitle:
		return s.Title
	case SyncDescription:
		return s.Description
	case SyncStatus:
		return string(s.Status)
	case SyncPriority:
		return strconv.Itoa(s.Priority)
	}
	return ""
}

func (s *SyncSnapshot) set(f SyncField, v string) {
	switch f {
	case SyncTitle:
		s.Title = v
	case SyncDescription:
		s.Description = v
	case SyncStatus:
		s.Status = Status(v)
	case SyncPriority:
		s.Priority, _ = strconv.Atoi(v)
	}
}
