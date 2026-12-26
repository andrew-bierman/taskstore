package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// testBeadsAuditPartialID checks that a shortened ID never reaches the task the
// tracker CLI expands it to. br and bd both resolve "aud-x7" to "aud-x71", so a
// stale or mistyped ID used to read, edit, and close somebody else's task.
func testBeadsAuditPartialID(t *testing.T, adapter AdapterKind) {
	store, _ := beadsAuditStore(t, adapter, "w")
	ctx := context.Background()
	task := beadsAuditCreate(t, store, CreateInput{Title: "victim", Labels: []string{"keep"}})
	other := beadsAuditCreate(t, store, CreateInput{Title: "other"})
	if err := store.AddDependency(ctx, task.ID, other.ID); err != nil {
		t.Fatal(err)
	}
	snapshot := func() string {
		t.Helper()
		got, err := store.Get(ctx, task.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Comments, err = store.Comments(ctx, task.ID); err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(got)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	before := snapshot()

	partial := task.ID[:len(task.ID)-1]
	otherPartial := other.ID[:len(other.ID)-1]
	title := "hijacked"
	calls := map[string]func() error{
		"Get":              func() error { _, err := store.Get(ctx, partial); return err },
		"Get suffix":       func() error { _, err := store.Get(ctx, strings.TrimPrefix(task.ID, "aud-")); return err },
		"Update":           func() error { _, err := store.Update(ctx, partial, UpdateInput{Title: &title}); return err },
		"Claim":            func() error { _, err := store.Claim(ctx, partial); return err },
		"Close":            func() error { return store.Close(ctx, partial, CloseInput{Force: true}) },
		"AddComment":       func() error { return store.AddComment(ctx, partial, "hello") },
		"AddLabel":         func() error { return store.AddLabel(ctx, partial, "extra") },
		"RemoveLabel":      func() error { return store.RemoveLabel(ctx, partial, "keep") },
		"RemoveDependency": func() error { return store.RemoveDependency(ctx, partial, other.ID) },
		"RemoveDependency target": func() error {
			return store.RemoveDependency(ctx, task.ID, otherPartial)
		},
		"Dependencies": func() error { _, err := store.Dependencies(ctx, partial); return err },
		"Comments":     func() error { _, err := store.Comments(ctx, partial); return err },
	}
	if adapter == AdapterBDDolt {
		calls["SetMetadata"] = func() error { return store.SetMetadata(ctx, partial, "k", "v") }
	}
	for name, call := range calls {
		if err := call(); !errors.Is(err, ErrNotFound) {
			t.Errorf("%s with a partial ID: err = %v, want ErrNotFound", name, err)
		}
	}
	if after := snapshot(); after != before {
		t.Errorf("a partial ID changed %s:\nbefore %s\nafter  %s", task.ID, before, after)
	}
}

func TestE2EBRSQLitePartialID(t *testing.T) { testBeadsAuditPartialID(t, AdapterBRSQLite) }
func TestE2EBDDoltPartialID(t *testing.T)   { testBeadsAuditPartialID(t, AdapterBDDolt) }

// testBeadsAuditReleaseUnclaimed checks that Release of a task nobody claimed
// is refused. It used to report success and move a blocked task back to open.
func testBeadsAuditReleaseUnclaimed(t *testing.T, adapter AdapterKind) {
	store, _ := beadsAuditStore(t, adapter, "w")
	ctx := context.Background()
	task := beadsAuditCreate(t, store, CreateInput{Title: "held"})
	blocked := StatusBlocked
	if _, err := store.Update(ctx, task.ID, UpdateInput{Status: &blocked}); err != nil {
		t.Fatal(err)
	}
	if err := store.Release(ctx, task.ID); !errors.Is(err, ErrNotOwner) {
		t.Errorf("Release of an unclaimed task: err = %v, want ErrNotOwner", err)
	}
	if got, err := store.Get(ctx, task.ID); err != nil || got.Status != StatusBlocked {
		t.Errorf("after Release: status %q, %v; want blocked", got.Status, err)
	}
}

func TestE2EBRSQLiteReleaseUnclaimed(t *testing.T) {
	testBeadsAuditReleaseUnclaimed(t, AdapterBRSQLite)
}
func TestE2EBDDoltReleaseUnclaimed(t *testing.T) { testBeadsAuditReleaseUnclaimed(t, AdapterBDDolt) }

// tk stores a blank note as a bare timestamp, which reads back as no comment,
// so AddComment used to report success for a comment that does not exist.
func TestE2ETKBlankComment(t *testing.T) {
	clearTrackerEnv(t)
	bin := requireBinary(t, "tk")
	dir := t.TempDir()
	mustMkdirAll(t, dir+"/.tickets")
	store, err := NewTK(Config{Path: dir, Binary: bin})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	task, err := store.Create(ctx, CreateInput{Title: "note me"})
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{"", " \n\t"} {
		if err := store.AddComment(ctx, task.ID, body); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("AddComment(%q): err = %v, want ErrInvalidConfig", body, err)
		}
	}
}

// ListQuery.Limit caps results only when positive, so a negative one must not
// let a command adapter apply its own default page size.
func TestCommandQueryNegativeLimitIsUnlimited(t *testing.T) {
	for limit, want := range map[int]bool{-1: true, 0: true, 5: false} {
		if got := toRPCQuery(ListQuery{Limit: limit}).Unlimited; got != want {
			t.Errorf("Limit %d: Unlimited = %v, want %v", limit, got, want)
		}
	}
}
