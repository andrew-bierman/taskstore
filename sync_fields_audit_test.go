package taskstore

import (
	"strings"
	"testing"
)

// A run limited to some fields must not mark the others as settled: an edit
// made before it has to reach the other store once the field is synced again.
func TestSyncAuditSkippedFieldKeepsItsPendingEdit(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b")
	state := mustSync(t, a, b, SyncOptions{}).State

	a.tasks["a-1"].Title = "Renamed"
	a.tasks["a-1"].Description = "edited in a"
	b.tasks["b-1"].Status = StatusInProgress
	res := mustSync(t, a, b, SyncOptions{State: state, Fields: []SyncField{SyncTitle}})
	if got := b.tasks["b-1"]; got.Title != "Renamed" || got.Description != "" {
		t.Fatalf("title-only run wrote %+v", got)
	}
	if got := a.tasks["a-1"].Status; got != StatusOpen {
		t.Fatalf("title-only run changed the status to %q", got)
	}

	res = mustSync(t, a, b, SyncOptions{State: res.State})
	if got := b.tasks["b-1"].Description; got != "edited in a" {
		t.Errorf("description edit lost: b has %q", got)
	}
	if got := a.tasks["a-1"].Status; got != StatusInProgress {
		t.Errorf("status change lost: a has %q", got)
	}
	if res = mustSync(t, a, b, SyncOptions{State: res.State}); len(res.Actions) != 0 {
		t.Errorf("settled pair synced again: %q", syncKinds(res))
	}
}

// Edits to a skipped field on both sides are a conflict, not a silent split.
func TestSyncAuditSkippedFieldStillConflicts(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b")
	state := mustSync(t, a, b, SyncOptions{}).State

	a.tasks["a-1"].Description = "from a"
	b.tasks["b-1"].Description = "from b"
	res := mustSync(t, a, b, SyncOptions{State: state, Fields: []SyncField{SyncStatus}})
	res = mustSync(t, a, b, SyncOptions{State: res.State})
	if got := syncKinds(res); got != "conflict>b update>b" {
		t.Errorf("actions = %q, want conflict>b update>b", got)
	}
	if got := b.tasks["b-1"].Description; got != "from a" {
		t.Errorf("b description = %q, want the preferred side's", got)
	}
}

// syncListError is an error whose type Go cannot compare with ==.
type syncListError []string

func (e syncListError) Error() string { return strings.Join(e, "; ") }

// A store may fail with any error type; joining two of them must not panic.
func TestSyncAuditUncomparableErrorsDoNotPanic(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := &syncAuditStore{memSyncStore: newMemSyncStore("b")}
	state := mustSync(t, a, b, SyncOptions{}).State

	b.update = func(UpdateInput) error { return syncListError{"backend", "refused"} }
	a.tasks["a-1"].Title, a.tasks["a-1"].Description = "Renamed", "notes"
	res := syncAuditRun(t, a, b, SyncOptions{State: state})
	if !strings.Contains(res.Err().Error(), "backend; refused") {
		t.Fatalf("res.Err() = %v", res.Err())
	}

	b.update = nil
	mustSync(t, a, b, SyncOptions{State: res.State})
	if got := b.tasks["b-1"]; got.Title != "Renamed" || got.Description != "notes" {
		t.Fatalf("retry did not land: %+v", got)
	}
}
