package taskstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// syncAuditStore injects one failure mode at a time into a memSyncStore.
type syncAuditStore struct {
	*memSyncStore
	// update, when set, runs before Update and can refuse it.
	update func(UpdateInput) error
	// create, when set, replaces Create.
	create func(context.Context, CreateInput) (Task, error)
	// touch stamps UpdatedAt on every successful Update.
	touch bool
}

func (s *syncAuditStore) Update(ctx context.Context, id string, input UpdateInput) (Task, error) {
	if s.update != nil {
		if err := s.update(input); err != nil {
			return Task{}, err
		}
	}
	if _, err := s.memSyncStore.Update(ctx, id, input); err != nil {
		return Task{}, err
	}
	if s.touch {
		now := time.Now()
		s.tasks[id].UpdatedAt = &now
	}
	return s.Get(ctx, id)
}

func (s *syncAuditStore) Create(ctx context.Context, input CreateInput) (Task, error) {
	if s.create != nil {
		return s.create(ctx, input)
	}
	return s.memSyncStore.Create(ctx, input)
}

// syncAuditRun runs Sync where some action is expected to fail.
func syncAuditRun(t *testing.T, a, b TaskStore, opts SyncOptions) SyncResult {
	t.Helper()
	res, err := Sync(context.Background(), a, b, opts)
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if res.Err() == nil {
		t.Fatalf("expected a failed action, got %q", syncKinds(res))
	}
	return res
}

func TestSyncAuditTombstoneStatusIsADeletion(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b")
	state := mustSync(t, a, b, SyncOptions{}).State

	// br keeps serving a deleted issue from show, but not from list.
	b.tasks["b-1"].Status = "tombstone"
	b.hidden = map[string]bool{"b-1": true}
	res := mustSync(t, a, b, SyncOptions{State: state})
	if got := syncKinds(res); got != "orphan>b" {
		t.Fatalf("actions = %q, want orphan>b", got)
	}
	if a.tasks["a-1"].Status != StatusOpen {
		t.Fatalf("deletion copied to the survivor: %+v", a.tasks["a-1"])
	}
	// A deleted survivor releases the link, and a listed tombstone is not new.
	a.tasks["a-1"].Status = "tombstone"
	res = mustSync(t, a, b, SyncOptions{State: res.State})
	if len(res.State.Links) != 0 || len(res.Actions) != 0 {
		t.Fatalf("after both deleted: %q %+v", syncKinds(res), res.State)
	}
	if res = mustSync(t, a, b, SyncOptions{State: res.State}); len(res.Actions) != 0 {
		t.Fatalf("deleted task mirrored: %q", syncKinds(res))
	}
}

func TestSyncAuditUnsupportedDescriptionDoesNotLoseTitle(t *testing.T) {
	// The command adapter renames tasks but cannot edit descriptions.
	a := newMemSyncStore("a", "Task")
	b := &syncAuditStore{memSyncStore: newMemSyncStore("b"), update: func(in UpdateInput) error {
		if in.Description != nil {
			return fmt.Errorf("%w: description", ErrUnsupported)
		}
		return nil
	}}
	state := mustSync(t, a, b, SyncOptions{}).State

	a.tasks["a-1"].Title, a.tasks["a-1"].Description = "Renamed", "new notes"
	res := syncAuditRun(t, a, b, SyncOptions{State: state})
	if !errors.Is(res.Err(), ErrUnsupported) {
		t.Fatalf("res.Err() = %v", res.Err())
	}
	if got := b.tasks["b-1"].Title; got != "Renamed" {
		t.Fatalf("title = %q, want the rename to land without the description", got)
	}
	if res = mustSync(t, a, b, SyncOptions{State: res.State}); len(res.Actions) != 0 {
		t.Fatalf("second run = %q", syncKinds(res))
	}
}

func TestSyncAuditPartialCreateFillsInMissingFields(t *testing.T) {
	a := newMemSyncStore("a", " Task ")
	a.tasks["a-1"].Description, a.tasks["a-1"].Priority = "notes", 3
	b := &syncAuditStore{memSyncStore: newMemSyncStore("b")}
	// The task lands with its title trimmed, then Create fails before the rest.
	b.create = func(ctx context.Context, in CreateInput) (Task, error) {
		_, _ = b.memSyncStore.Create(ctx, CreateInput{Title: strings.TrimSpace(in.Title)})
		return Task{}, &AdapterError{Category: "test", Cause: errors.New("502")}
	}
	opts := SyncOptions{Fields: []SyncField{SyncTitle, SyncDescription, SyncStatus, SyncPriority}}
	res, err := Sync(context.Background(), a, b, opts)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.State.Links) != 1 {
		t.Fatalf("leftover not linked: %+v (%v)", res.State, res.Err())
	}
	b.create = nil
	opts.State = res.State
	res = mustSync(t, a, b, opts)
	if got := b.tasks["b-1"]; got.Description != "notes" || got.Priority != 3 {
		t.Fatalf("fields lost by the partial create: %+v", got)
	}
	if len(a.tasks) != 1 || len(b.tasks) != 1 || a.tasks["a-1"].Description != "notes" {
		t.Fatalf("a=%+v b=%+v", a.tasks, b.tasks)
	}
	opts.State = res.State
	if res = mustSync(t, a, b, opts); len(res.Actions) != 0 {
		t.Fatalf("not settled: %q", syncKinds(res))
	}
}

func TestSyncAuditPreferNewerRetryKeepsTheWinner(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := &syncAuditStore{memSyncStore: newMemSyncStore("b"), touch: true}
	state := mustSync(t, a, b, SyncOptions{}).State

	older, newer := time.Now().Add(-2*time.Hour), time.Now().Add(-time.Hour)
	a.tasks["a-1"].Title, a.tasks["a-1"].Status, a.tasks["a-1"].UpdatedAt = "From a", StatusBlocked, &newer
	b.tasks["b-1"].Status, b.tasks["b-1"].UpdatedAt = StatusInProgress, &older
	// The title write lands and bumps b's UpdatedAt; the status write fails.
	b.update = func(in UpdateInput) error {
		if in.Status != nil {
			return &AdapterError{Category: "test", Cause: errors.New("timeout")}
		}
		return nil
	}
	opts := SyncOptions{State: state, Conflict: SyncPreferNewer}
	res := syncAuditRun(t, a, b, opts)
	b.update = nil
	opts.State = res.State
	mustSync(t, a, b, opts)
	if as, bs := a.tasks["a-1"].Status, b.tasks["b-1"].Status; as != StatusBlocked || bs != StatusBlocked {
		t.Fatalf("statuses a=%q b=%q: Sync's own write made the loser look newer", as, bs)
	}
}

func TestSyncAuditRestoredTaskSyncsAgain(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b")
	state := mustSync(t, a, b, SyncOptions{}).State
	saved := *b.tasks["b-1"]
	b.remove("b-1")
	state = mustSync(t, a, b, SyncOptions{State: state}).State

	b.tasks["b-1"], b.order = &saved, []string{"b-1"}
	a.tasks["a-1"].Title = "Renamed"
	res := mustSync(t, a, b, SyncOptions{State: state})
	if b.tasks["b-1"].Title != "Renamed" || res.State.Links[0].Missing != "" {
		t.Fatalf("restored task still frozen: b=%+v link=%+v", b.tasks["b-1"], res.State.Links[0])
	}
	if len(a.tasks) != 1 || len(b.tasks) != 1 {
		t.Fatalf("duplicates: a=%d b=%d", len(a.tasks), len(b.tasks))
	}
}

func TestSyncAuditCancelledRunResumesWithoutDuplicates(t *testing.T) {
	a := newMemSyncStore("a", "One", "Two", "Three")
	b := &syncAuditStore{memSyncStore: newMemSyncStore("b")}
	ctx, cancel := context.WithCancel(context.Background())
	b.create = func(c context.Context, in CreateInput) (Task, error) {
		created, err := b.memSyncStore.Create(c, in)
		if in.Title == "Two" {
			cancel()
			return Task{}, ctx.Err()
		}
		return created, err
	}
	res, err := Sync(ctx, a, b, SyncOptions{})
	if !errors.Is(err, context.Canceled) || len(res.State.Links) != 2 {
		t.Fatalf("err=%v state=%+v", err, res.State)
	}
	b.create = nil
	res = mustSync(t, a, b, SyncOptions{State: res.State})
	if len(a.tasks) != 3 || len(b.tasks) != 3 || len(res.State.Links) != 3 {
		t.Fatalf("a=%d b=%d links=%d", len(a.tasks), len(b.tasks), len(res.State.Links))
	}
}

func TestSyncAuditRejectedDescriptionDoesNotBlockOtherFields(t *testing.T) {
	// br refuses to shrink a description, with an error Sync cannot classify.
	a := newMemSyncStore("a", "Task")
	b := &syncAuditStore{memSyncStore: newMemSyncStore("b"), update: func(in UpdateInput) error {
		if in.Description != nil {
			return &AdapterError{Category: "test", Cause: errors.New("refusing to overwrite")}
		}
		return nil
	}}
	state := mustSync(t, a, b, SyncOptions{}).State
	a.tasks["a-1"].Title, a.tasks["a-1"].Description, a.tasks["a-1"].Status = "Renamed", "n", StatusBlocked
	res := syncAuditRun(t, a, b, SyncOptions{State: state})
	if got := b.tasks["b-1"]; got.Title != "Renamed" || got.Status != StatusBlocked {
		t.Fatalf("fields held back: %+v", got)
	}
	b.update = nil
	mustSync(t, a, b, SyncOptions{State: res.State})
	if got := b.tasks["b-1"].Description; got != "n" {
		t.Fatalf("description not retried: %q", got)
	}
}
