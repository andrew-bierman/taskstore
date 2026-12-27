package taskstore

import "testing"

// Adopting two existing tasks in a run that selects only some fields must not
// record their differing unselected fields as settled: the next run that
// selects them has to see the conflict.
func TestSyncAuditAdoptedPairKeepsSkippedFieldConflict(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b", "Task")
	a.tasks["a-1"].Description = "from a"
	b.tasks["b-1"].Description = "from b"

	opts := SyncOptions{Match: SyncMatchTitle, Fields: []SyncField{SyncStatus}}
	res := mustSync(t, a, b, opts)
	if len(res.State.Links) != 1 {
		t.Fatalf("links = %+v, want the adopted pair", res.State.Links)
	}

	res = mustSync(t, a, b, SyncOptions{State: res.State})
	if got := syncKinds(res); got != "conflict>b update>b" {
		t.Fatalf("actions = %q, want conflict>b update>b", got)
	}
	if got := b.tasks["b-1"].Description; got != "from a" {
		t.Fatalf("b description = %q, want the preferred side's", got)
	}
	if res = mustSync(t, a, b, SyncOptions{State: res.State}); len(res.Actions) != 0 {
		t.Fatalf("settled pair synced again: %q", syncKinds(res))
	}
}
