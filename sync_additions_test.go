package taskstore

import (
	"context"
	"errors"
	"testing"
)

func TestSyncUpdateChanges(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b")
	res := mustSync(t, a, b, SyncOptions{})
	a.tasks["a-1"].Title = "Renamed"
	res = mustSync(t, a, b, SyncOptions{State: res.State})
	if len(res.Actions) != 1 || res.Actions[0].Kind != SyncActionUpdate {
		t.Fatalf("actions = %+v", res.Actions)
	}
	ch := res.Actions[0].Changes
	if len(ch) != 1 || ch[0].Field != SyncTitle || ch[0].From != "Task" || ch[0].To != "Renamed" {
		t.Fatalf("changes = %+v", ch)
	}
	// Dry run carries the same Changes.
	a.tasks["a-1"].Title = "Again"
	res, err := Sync(context.Background(), a, b, SyncOptions{State: res.State, DryRun: true})
	if err != nil || len(res.Actions) != 1 || len(res.Actions[0].Changes) != 1 || res.Actions[0].Changes[0].To != "Again" {
		t.Fatalf("dry run = %+v err=%v", res.Actions, err)
	}
}

func TestSyncConflictChanges(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b")
	res := mustSync(t, a, b, SyncOptions{})
	a.tasks["a-1"].Title = "from a"
	b.tasks["b-1"].Title = "from b"
	res = mustSync(t, a, b, SyncOptions{State: res.State})
	for _, act := range res.Actions {
		if act.Kind == SyncActionConflict {
			ch := act.Changes
			if len(ch) != 1 || ch[0].A != "from a" || ch[0].B != "from b" {
				t.Fatalf("conflict changes = %+v", ch)
			}
			return
		}
	}
	t.Fatalf("no conflict action in %+v", res.Actions)
}

func TestSyncFailOnConflictWritesNothing(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b")
	res := mustSync(t, a, b, SyncOptions{})
	a.tasks["a-1"].Title = "from a"
	b.tasks["b-1"].Title = "from b"
	a.writes, b.writes = 0, 0
	res2, err := Sync(context.Background(), a, b, SyncOptions{State: res.State, Conflict: SyncFailOnConflict})
	if !errors.Is(err, ErrSyncConflict) {
		t.Fatalf("err = %v, want ErrSyncConflict", err)
	}
	if a.writes+b.writes != 0 || a.tasks["a-1"].Title != "from a" || b.tasks["b-1"].Title != "from b" {
		t.Fatalf("wrote despite conflict: a=%+v b=%+v writes=%d", a.tasks["a-1"], b.tasks["b-1"], a.writes+b.writes)
	}
	if len(res2.State.Links) != len(res.State.Links) || res2.State.Links[0].BaseA.Title != "Task" {
		t.Fatalf("state changed: %+v", res2.State)
	}
	found := false
	for _, act := range res2.Actions {
		if act.Kind == SyncActionConflict {
			found = true
		}
	}
	if !found {
		t.Fatalf("no conflict action in %+v", res2.Actions)
	}
}

func TestSyncPrepareCreateAndCheckpoint(t *testing.T) {
	a := newMemSyncStore("a", "One", "Two")
	b := newMemSyncStore("b")
	var checkpoints []SyncState
	res, err := Sync(context.Background(), a, b, SyncOptions{
		PrepareCreate: func(target SyncSide, in CreateInput) CreateInput {
			in.Assignee = "hold-x"
			return in
		},
		Checkpoint: func(s SyncState) error {
			checkpoints = append(checkpoints, s)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.State.Links) != 2 {
		t.Fatalf("links = %+v", res.State.Links)
	}
	for _, id := range []string{"b-1", "b-2"} {
		if b.tasks[id].Assignee != "hold-x" {
			t.Fatalf("%s assignee = %q", id, b.tasks[id].Assignee)
		}
	}
	if len(checkpoints) != 2 || len(checkpoints[0].Links) != 1 || len(checkpoints[1].Links) != 2 {
		t.Fatalf("checkpoints = %+v", checkpoints)
	}
	// A checkpoint error aborts further creates.
	a2 := newMemSyncStore("a", "One", "Two")
	b2 := newMemSyncStore("b")
	_, err = Sync(context.Background(), a2, b2, SyncOptions{
		Checkpoint: func(SyncState) error { return errors.New("disk full") },
	})
	if err == nil || len(b2.tasks) != 1 {
		t.Fatalf("checkpoint error: err=%v b tasks=%d", err, len(b2.tasks))
	}
}

func TestSyncReportDriftOneWay(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b")
	res := mustSync(t, a, b, SyncOptions{})
	b.tasks["b-1"].Title = "mirror edit"
	res = mustSync(t, a, b, SyncOptions{State: res.State, Direction: SyncAToB, ReportDrift: true})
	if len(res.Actions) != 1 || res.Actions[0].Kind != SyncActionDrift {
		t.Fatalf("actions = %+v", res.Actions)
	}
	if b.tasks["b-1"].Title != "mirror edit" || a.tasks["a-1"].Title != "Task" {
		t.Fatalf("drift was copied: a=%q b=%q", a.tasks["a-1"].Title, b.tasks["b-1"].Title)
	}
	// Source also changed: source wins, drift still reported.
	a.tasks["a-1"].Title = "source edit"
	res = mustSync(t, a, b, SyncOptions{State: res.State, Direction: SyncAToB, ReportDrift: true})
	if b.tasks["b-1"].Title != "source edit" {
		t.Fatalf("source did not win: b=%q", b.tasks["b-1"].Title)
	}
	found := false
	for _, act := range res.Actions {
		if act.Kind == SyncActionDrift {
			found = true
		}
	}
	if !found {
		t.Fatalf("no drift action in %+v", res.Actions)
	}
}

func BenchmarkSyncNoop1000(b *testing.B) {
	a := newMemSyncStore("a")
	for i := 0; i < 1000; i++ {
		_, _ = a.Create(context.Background(), CreateInput{Title: "task"})
	}
	bb := newMemSyncStore("b")
	res, err := Sync(context.Background(), a, bb, SyncOptions{})
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := Sync(context.Background(), a, bb, SyncOptions{State: res.State}); err != nil {
			b.Fatal(err)
		}
	}
}
