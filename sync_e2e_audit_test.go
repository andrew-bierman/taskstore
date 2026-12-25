package taskstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// syncE2EIsolate keeps the trackers away from the user's real stores: HOME is
// a temp dir, and each workspace gets its own discovery boundary.
func syncE2EIsolate(t *testing.T) {
	t.Helper()
	clearTrackerEnv(t)
	t.Setenv("HOME", t.TempDir())
}

func syncE2EDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

func syncE2EOpen(t *testing.T, cfg Config) TaskStore {
	t.Helper()
	cfg.Actor, cfg.Timeout = "sync-e2e", 60*time.Second
	store, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open %s: %v", cfg.Adapter, err)
	}
	return store
}

func syncE2EBR(t *testing.T) (TaskStore, string) {
	t.Helper()
	bin := requireBinary(t, "br")
	dir := syncE2EDir(t)
	initTracker(t, dir, bin)
	if _, err := os.Stat(filepath.Join(dir, ".beads")); err != nil {
		t.Fatalf("br init left no workspace in %s: %v", dir, err)
	}
	return syncE2EOpen(t, Config{Adapter: AdapterBRSQLite, Path: dir}), dir
}

func syncE2EGet(t *testing.T, s TaskStore, id string) Task {
	t.Helper()
	task, err := s.Get(context.Background(), id)
	if err != nil {
		t.Fatalf("Get %s: %v", id, err)
	}
	return task
}

func syncE2ECount(t *testing.T, s TaskStore, want int) {
	t.Helper()
	tasks, err := s.List(context.Background(), ListQuery{IncludeClosed: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != want {
		t.Fatalf("store holds %d tasks, want %d: %+v", len(tasks), want, tasks)
	}
}

func syncE2EUpdate(t *testing.T, s TaskStore, id string, in UpdateInput) {
	t.Helper()
	if _, err := s.Update(context.Background(), id, in); err != nil {
		t.Fatalf("Update %s: %v", id, err)
	}
}

func syncE2EIdle(t *testing.T, a, b TaskStore, state SyncState) SyncState {
	t.Helper()
	res := mustSync(t, a, b, SyncOptions{State: state})
	if len(res.Actions) != 0 {
		t.Fatalf("idle run still acted: %q", syncKinds(res))
	}
	return res.State
}

// TestE2EBRSQLiteSyncWithTK syncs a real br workspace with a real tk one.
func TestE2EBRSQLiteSyncWithTK(t *testing.T) {
	syncE2EIsolate(t)
	tkBin := requireBinary(t, "tk")
	br, _ := syncE2EBR(t)
	tkDir := syncE2EDir(t)
	// Without its own .tickets, tk would use one in a parent directory.
	mustMkdirAll(t, filepath.Join(tkDir, ".tickets"))
	// A tk that fails the next "show" once, after the ticket was created.
	flag := filepath.Join(tkDir, "fail-show")
	wrapper := filepath.Join(tkDir, "tk-flaky")
	script := "#!/usr/bin/env bash\nif [[ $1 == show && -e '" + flag + "' ]]; then rm -f '" + flag + "'; echo boom >&2; exit 1; fi\nexec '" + tkBin + "' \"$@\"\n"
	if err := os.WriteFile(wrapper, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	tk := syncE2EOpen(t, Config{Adapter: AdapterTK, Path: tkDir, Binary: wrapper})
	ctx := context.Background()

	fromBR, err := br.Create(ctx, CreateInput{Title: "  From br ", Description: "br notes"})
	if err != nil {
		t.Fatal(err)
	}
	fromTK, err := tk.Create(ctx, CreateInput{Title: "From tk", Description: "tk notes"})
	if err != nil {
		t.Fatal(err)
	}

	// A dry run writes nothing.
	mustSync(t, br, tk, SyncOptions{DryRun: true})
	syncE2ECount(t, br, 1)
	syncE2ECount(t, tk, 1)

	// tk creates the ticket, then fails to read it back: link it, no duplicate.
	flaky := &syncE2EFlakyCreate{TaskStore: tk, flag: flag}
	first, err := Sync(ctx, br, flaky, SyncOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !flaky.failed {
		t.Fatal("the injected create failure did not happen")
	}
	second, err := Sync(ctx, br, tk, SyncOptions{State: first.State})
	if err != nil {
		t.Fatal(err)
	}
	syncE2ECount(t, br, 2)
	syncE2ECount(t, tk, 2)
	state := syncE2EIdle(t, br, tk, second.State)

	pair := map[string]string{}
	for _, l := range state.Links {
		pair[l.A], pair[l.B] = l.B, l.A
	}
	tkCopy, brCopy := pair[fromBR.ID], pair[fromTK.ID]
	if got := syncE2EGet(t, tk, tkCopy); got.Title != "From br" || got.Description != "br notes" {
		t.Fatalf("tk copy = %+v", got)
	}

	// Edits both ways: a tk ticket edited in its file, a status set in br.
	file := filepath.Join(tkDir, ".tickets", fromTK.ID+".md")
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(strings.Replace(string(raw), "# From tk", "# Edited in tk", 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	inProgress := StatusInProgress
	syncE2EUpdate(t, br, fromBR.ID, UpdateInput{Status: &inProgress})
	state = mustSync(t, br, tk, SyncOptions{State: state}).State
	if got := syncE2EGet(t, br, brCopy).Title; got != "Edited in tk" {
		t.Fatalf("br title = %q", got)
	}
	if got := syncE2EGet(t, tk, tkCopy).Status; got != StatusInProgress {
		t.Fatalf("tk status = %q", got)
	}
	state = syncE2EIdle(t, br, tk, state)

	// tk cannot rename: reported once, and br keeps its title.
	title := "Renamed in br"
	syncE2EUpdate(t, br, fromBR.ID, UpdateInput{Title: &title})
	res, err := Sync(ctx, br, tk, SyncOptions{State: state})
	if err != nil || !errors.Is(res.Err(), ErrUnsupported) {
		t.Fatalf("err = %v, action err = %v", err, res.Err())
	}
	state = syncE2EIdle(t, br, tk, res.State)

	// Close in tk, reopen in br.
	if err := tk.Close(ctx, tkCopy, CloseInput{}); err != nil {
		t.Fatal(err)
	}
	state = mustSync(t, br, tk, SyncOptions{State: state}).State
	if got := syncE2EGet(t, br, fromBR.ID); got.Status != StatusClosed || got.Title != title {
		t.Fatalf("br after close = %+v", got)
	}
	state = syncE2EIdle(t, br, tk, state)
	open := StatusOpen
	syncE2EUpdate(t, br, fromBR.ID, UpdateInput{Status: &open})
	state = mustSync(t, br, tk, SyncOptions{State: state}).State
	if got := syncE2EGet(t, tk, tkCopy).Status; got != StatusOpen {
		t.Fatalf("tk after reopen = %q", got)
	}

	// Conflicting statuses go to the preferred side.
	syncE2EUpdate(t, br, fromBR.ID, UpdateInput{Status: &inProgress})
	if err := tk.Close(ctx, tkCopy, CloseInput{}); err != nil {
		t.Fatal(err)
	}
	state = mustSync(t, br, tk, SyncOptions{State: state, Conflict: SyncPreferB}).State
	if got := syncE2EGet(t, br, fromBR.ID).Status; got != StatusClosed {
		t.Fatalf("br after conflict = %q", got)
	}
	syncE2EIdle(t, br, tk, state)
}

// syncE2EFlakyCreate arms the failing show right before the first Create.
type syncE2EFlakyCreate struct {
	TaskStore
	flag   string
	failed bool
}

func (s *syncE2EFlakyCreate) Create(ctx context.Context, in CreateInput) (Task, error) {
	if s.failed {
		return s.TaskStore.Create(ctx, in)
	}
	if err := os.WriteFile(s.flag, nil, 0o600); err != nil {
		return Task{}, err
	}
	task, err := s.TaskStore.Create(ctx, in)
	s.failed = err != nil
	return task, err
}

// TestE2EBRSQLiteSyncTwoWorkspaces covers text edits, a failed write that is
// retried, and a real br delete, which br show keeps serving as a tombstone.
func TestE2EBRSQLiteSyncTwoWorkspaces(t *testing.T) {
	syncE2EIsolate(t)
	a, dirA := syncE2EBR(t)
	b, dirB := syncE2EBR(t)
	ctx := context.Background()
	task, err := a.Create(ctx, CreateInput{Title: "Task", Description: "notes"})
	if err != nil {
		t.Fatal(err)
	}
	state := mustSync(t, a, b, SyncOptions{}).State
	copyID := state.Links[0].B

	title, notes := "Renamed", "notes, extended"
	syncE2EUpdate(t, a, task.ID, UpdateInput{Title: &title})
	syncE2EUpdate(t, b, copyID, UpdateInput{Description: &notes})
	res, err := Sync(ctx, a, &syncE2EFailingUpdate{TaskStore: b}, SyncOptions{State: state})
	if err != nil || res.Err() == nil {
		t.Fatalf("err = %v, action err = %v", err, res.Err())
	}
	state = mustSync(t, a, b, SyncOptions{State: res.State}).State
	for _, got := range []Task{syncE2EGet(t, a, task.ID), syncE2EGet(t, b, copyID)} {
		if got.Title != "Renamed" || got.Description != notes {
			t.Fatalf("edits not merged: %+v", got)
		}
	}
	state = syncE2EIdle(t, a, b, state)

	// br may refuse to shrink a description; the other fields still land.
	title, notes = "Renamed again", "n"
	syncE2EUpdate(t, b, copyID, UpdateInput{Title: &title})
	runSetupCmd(t, dirB, requireBinary(t, "br"), "update", copyID, "-d", notes, "--force")
	inProgress := StatusInProgress
	syncE2EUpdate(t, b, copyID, UpdateInput{Status: &inProgress})
	if res, err = Sync(ctx, a, b, SyncOptions{State: state}); err != nil {
		t.Fatal(err)
	}
	state = res.State
	if got := syncE2EGet(t, a, task.ID); got.Title != title || got.Status != inProgress {
		t.Fatalf("title or status held back by the description: %+v (%v)", got, res.Err())
	}

	runSetupCmd(t, dirA, requireBinary(t, "br"), "delete", task.ID)
	res = mustSync(t, a, b, SyncOptions{State: state})
	if got := syncKinds(res); got != "orphan>a" {
		t.Fatalf("after br delete: %q", got)
	}
	if got := syncE2EGet(t, b, copyID).Status; got != inProgress {
		t.Fatalf("deletion reached the other workspace: status %q", got)
	}
	syncE2EIdle(t, a, b, res.State)
	syncE2ECount(t, b, 1)
}

type syncE2EFailingUpdate struct{ TaskStore }

func (syncE2EFailingUpdate) Update(context.Context, string, UpdateInput) (Task, error) {
	return Task{}, &AdapterError{Category: "test", Cause: errors.New("injected")}
}
