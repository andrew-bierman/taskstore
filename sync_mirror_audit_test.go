package taskstore

import "testing"

// A mirrored copy created by a run that selects only some fields must not
// record the omitted fields as settled: the source values still have to land
// once a later run selects them.
func TestSyncAuditMirrorKeepsSkippedFieldsPending(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	a.tasks["a-1"].Description = "notes"
	a.tasks["a-1"].Priority = 3
	a.tasks["a-1"].Status = StatusInProgress
	b := newMemSyncStore("b")

	res := mustSync(t, a, b, SyncOptions{Fields: []SyncField{SyncTitle}})
	if len(res.State.Links) != 1 {
		t.Fatalf("links = %+v, want the mirrored pair", res.State.Links)
	}
	if got := b.tasks["b-1"]; got.Description != "" || got.Priority != 0 || got.Status != StatusOpen {
		t.Fatalf("title-only mirror wrote %+v", got)
	}

	res = mustSync(t, a, b, SyncOptions{
		State:  res.State,
		Fields: []SyncField{SyncTitle, SyncDescription, SyncStatus, SyncPriority},
	})
	if got := b.tasks["b-1"]; got.Description != "notes" || got.Priority != 3 || got.Status != StatusInProgress {
		t.Fatalf("omitted fields never reached the copy: %+v", got)
	}
	if res = mustSync(t, a, b, SyncOptions{State: res.State}); len(res.Actions) != 0 {
		t.Fatalf("settled pair synced again: %q", syncKinds(res))
	}
}
