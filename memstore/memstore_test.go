package memstore_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/andrew-bierman/taskstore"
	"github.com/andrew-bierman/taskstore/memstore"
	"github.com/andrew-bierman/taskstore/taskstoretest"
)

var ctx = context.Background()

func TestConformance(t *testing.T) {
	noCapabilities := memstore.WithCapabilities(taskstore.Capabilities{})
	for name, store := range map[string]*memstore.Store{
		"all_capabilities": memstore.New(),
		"no_capabilities":  memstore.New(noCapabilities),
	} {
		t.Run(name, func(t *testing.T) {
			taskstoretest.Run(t, func(t *testing.T, actor string) taskstore.TaskStore {
				return store.As(actor)
			})
		})
	}
}

// brokenDeps advertises Dependencies but cannot record one. Embedding the
// interface also hides Revision, so the dependencies and revision subtests
// both fail against it.
type brokenDeps struct{ taskstore.TaskStore }

func (brokenDeps) AddDependency(context.Context, string, string) error {
	return errors.New("dependency storage is broken")
}

// TestConformanceSkip passes only if Skip keeps the named subtests from running.
func TestConformanceSkip(t *testing.T) {
	store := memstore.New()
	taskstoretest.Run(t, func(t *testing.T, actor string) taskstore.TaskStore {
		return brokenDeps{store.As(actor)}
	}, taskstoretest.Skip("dependencies", "revision"))
}

func mustCreate(t *testing.T, store taskstore.TaskStore, input taskstore.CreateInput) taskstore.Task {
	t.Helper()
	task, err := store.Create(ctx, input)
	if err != nil {
		t.Fatalf("Create(%q): %v", input.Title, err)
	}
	return task
}

func mustGet(t *testing.T, store taskstore.TaskStore, id string) taskstore.Task {
	t.Helper()
	task, err := store.Get(ctx, id)
	if err != nil {
		t.Fatalf("Get(%s): %v", id, err)
	}
	return task
}

func mustUpdate(t *testing.T, store taskstore.TaskStore, id string, input taskstore.UpdateInput) taskstore.Task {
	t.Helper()
	task, err := store.Update(ctx, id, input)
	if err != nil {
		t.Fatalf("Update(%s): %v", id, err)
	}
	return task
}

func readyIDs(t *testing.T, store taskstore.TaskStore) []string {
	t.Helper()
	tasks, err := store.Ready(ctx, taskstore.ListQuery{})
	if err != nil {
		t.Fatalf("Ready: %v", err)
	}
	ids := []string{}
	for _, task := range tasks {
		ids = append(ids, task.ID)
	}
	return ids
}

func mustRevision(t *testing.T, store *memstore.Store) string {
	t.Helper()
	token, err := store.Revision(ctx)
	if err != nil {
		t.Fatalf("Revision: %v", err)
	}
	return token
}

func ptr[T any](v T) *T { return &v }

// mutations calls every mutating method on the task id.
func mutations(store taskstore.TaskStore, id string) map[string]error {
	_, createErr := store.Create(ctx, taskstore.CreateInput{Title: "New"})
	_, updateErr := store.Update(ctx, id, taskstore.UpdateInput{Title: ptr("Renamed")})
	_, claimErr := store.Claim(ctx, id)
	return map[string]error{
		"Create":           createErr,
		"Update":           updateErr,
		"Claim":            claimErr,
		"Release":          store.Release(ctx, id),
		"Heartbeat":        store.Heartbeat(ctx, id),
		"Close":            store.Close(ctx, id, taskstore.CloseInput{}),
		"AddDependency":    store.AddDependency(ctx, id, "mem-2"),
		"RemoveDependency": store.RemoveDependency(ctx, id, "mem-2"),
		"AddLabel":         store.AddLabel(ctx, id, "label"),
		"RemoveLabel":      store.RemoveLabel(ctx, id, "label"),
		"AddComment":       store.AddComment(ctx, id, "comment"),
		"SetMetadata":      store.SetMetadata(ctx, id, "key", "value"),
	}
}

func TestReturnedTasksAreCopies(t *testing.T) {
	store := memstore.New()
	blocker := mustCreate(t, store, taskstore.CreateInput{Title: "Blocker"})
	input := taskstore.CreateInput{
		Title:    "Original",
		Labels:   []string{"keep"},
		Metadata: map[string]string{"key": "keep"},
	}
	id := mustCreate(t, store, input).ID
	deferUntil := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	wantDefer := deferUntil
	mustUpdate(t, store, id, taskstore.UpdateInput{DeferUntil: &deferUntil})
	if err := store.AddDependency(ctx, id, blocker.ID); err != nil {
		t.Fatalf("AddDependency: %v", err)
	}
	if err := store.AddComment(ctx, id, "keep"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}

	// Inputs must not stay connected to the store.
	input.Labels[0] = "changed"
	input.Metadata["key"] = "changed"
	deferUntil = time.Time{}

	mangle := func(task taskstore.Task) {
		task.Labels[0] = "changed"
		task.Metadata["key"] = "changed"
		task.BlockedBy[0].ID = "changed"
		*task.CreatedAt = time.Time{}
		*task.UpdatedAt = time.Time{}
		*task.DeferUntil = time.Time{}
		for i := range task.Comments {
			task.Comments[i].Body = "changed"
			*task.Comments[i].CreatedAt = time.Time{}
		}
	}
	mangle(mustGet(t, store, id))
	listed, err := store.List(ctx, taskstore.ListQuery{IDs: []string{id}, IncludeComments: true})
	if err != nil || len(listed) != 1 || len(listed[0].Comments) != 1 {
		t.Fatalf("List = %+v, %v; want one task with one comment", listed, err)
	}
	mangle(listed[0])

	got := mustGet(t, store, id)
	if !slices.Equal(got.Labels, []string{"keep"}) {
		t.Errorf("Labels = %v, want [keep]", got.Labels)
	}
	if got.Metadata["key"] != "keep" {
		t.Errorf("Metadata = %v, want key=keep", got.Metadata)
	}
	if len(got.BlockedBy) != 1 || got.BlockedBy[0].ID != blocker.ID {
		t.Errorf("BlockedBy = %+v, want %s", got.BlockedBy, blocker.ID)
	}
	if got.CreatedAt.IsZero() || got.UpdatedAt.IsZero() {
		t.Errorf("CreatedAt = %v, UpdatedAt = %v, want both intact", got.CreatedAt, got.UpdatedAt)
	}
	if !got.DeferUntil.Equal(wantDefer) {
		t.Errorf("DeferUntil = %v, want %v", got.DeferUntil, wantDefer)
	}
	comments, err := store.Comments(ctx, id)
	if err != nil || len(comments) != 1 || comments[0].Body != "keep" || comments[0].CreatedAt.IsZero() {
		t.Errorf("Comments = %+v, %v; want the original comment", comments, err)
	}
}

func TestWithCapabilitiesDisablesOneFeature(t *testing.T) {
	tests := []struct {
		name    string
		disable func(*taskstore.Capabilities)
		calls   func(store *memstore.Store, id string) map[string]error
	}{
		{
			name:    "RenameTask",
			disable: func(c *taskstore.Capabilities) { c.RenameTask = false },
			calls: func(store *memstore.Store, id string) map[string]error {
				_, err := store.Update(ctx, id, taskstore.UpdateInput{Title: ptr("Renamed")})
				return map[string]error{"Update": err}
			},
		},
		{
			name:    "Metadata",
			disable: func(c *taskstore.Capabilities) { c.Metadata = false },
			calls: func(store *memstore.Store, id string) map[string]error {
				_, createErr := store.Create(ctx, taskstore.CreateInput{Title: "T", Metadata: map[string]string{"k": "v"}})
				_, getErr := store.GetMetadata(ctx, id, "k")
				return map[string]error{
					"Create":      createErr,
					"GetMetadata": getErr,
					"SetMetadata": store.SetMetadata(ctx, id, "k", "v"),
				}
			},
		},
		{
			name:    "MutableLabels",
			disable: func(c *taskstore.Capabilities) { c.MutableLabels = false },
			calls: func(store *memstore.Store, id string) map[string]error {
				return map[string]error{
					"AddLabel":    store.AddLabel(ctx, id, "l"),
					"RemoveLabel": store.RemoveLabel(ctx, id, "l"),
				}
			},
		},
		{
			name:    "Dependencies",
			disable: func(c *taskstore.Capabilities) { c.Dependencies = false },
			calls: func(store *memstore.Store, id string) map[string]error {
				_, err := store.Dependencies(ctx, id)
				return map[string]error{
					"Dependencies":     err,
					"AddDependency":    store.AddDependency(ctx, id, "mem-2"),
					"RemoveDependency": store.RemoveDependency(ctx, id, "mem-2"),
				}
			},
		},
		{
			name:    "ListComments",
			disable: func(c *taskstore.Capabilities) { c.ListComments = false },
			calls: func(store *memstore.Store, id string) map[string]error {
				_, commentsErr := store.Comments(ctx, id)
				_, listErr := store.List(ctx, taskstore.ListQuery{IncludeComments: true})
				_, readyErr := store.Ready(ctx, taskstore.ListQuery{IncludeComments: true})
				return map[string]error{"Comments": commentsErr, "List": listErr, "Ready": readyErr}
			},
		},
		{
			name:    "Revision",
			disable: func(c *taskstore.Capabilities) { c.Revision = false },
			calls: func(store *memstore.Store, id string) map[string]error {
				_, err := store.Revision(ctx)
				return map[string]error{"Revision": err}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			caps := memstore.DefaultCapabilities()
			tt.disable(&caps)
			store := memstore.New(memstore.WithCapabilities(caps))
			task := mustCreate(t, store, taskstore.CreateInput{Title: "First"})
			mustCreate(t, store, taskstore.CreateInput{Title: "Second"})

			reported, err := store.Capabilities(ctx)
			if err != nil || reported != caps {
				t.Fatalf("Capabilities = %+v, %v; want %+v", reported, err, caps)
			}
			for call, err := range tt.calls(store, task.ID) {
				if !errors.Is(err, taskstore.ErrUnsupported) {
					t.Errorf("%s error = %v, want ErrUnsupported", call, err)
				}
			}
			if got := mustGet(t, store, task.ID); got.Title != "First" {
				t.Errorf("a refused call changed the title to %q", got.Title)
			}
			if err := store.AddComment(ctx, task.ID, "still works"); err != nil {
				t.Errorf("AddComment with %s off: %v", tt.name, err)
			}
		})
	}
}

func TestReadOnly(t *testing.T) {
	store := memstore.New()
	task := mustCreate(t, store, taskstore.CreateInput{Title: "Existing"})
	view := store.ReadOnly()
	before := mustRevision(t, store)

	for call, err := range mutations(view, task.ID) {
		if !errors.Is(err, taskstore.ErrReadOnly) {
			t.Errorf("%s on a read-only view: error = %v, want ErrReadOnly", call, err)
		}
	}
	if after := mustRevision(t, store); after != before {
		t.Errorf("read-only view changed the revision from %s to %s", before, after)
	}
	if got := mustGet(t, view, task.ID); got.Title != "Existing" {
		t.Errorf("Get through the view returned title %q, want %q", got.Title, "Existing")
	}

	for call, err := range mutations(memstore.New(memstore.WithReadOnly()), task.ID) {
		if !errors.Is(err, taskstore.ErrReadOnly) {
			t.Errorf("%s with WithReadOnly: error = %v, want ErrReadOnly", call, err)
		}
	}
	derived := memstore.New(memstore.WithReadOnly()).As("someone-else")
	if _, err := derived.Create(ctx, taskstore.CreateInput{Title: "New"}); !errors.Is(err, taskstore.ErrReadOnly) {
		t.Errorf("Create through As of a read-only store: error = %v, want ErrReadOnly", err)
	}
}

func TestWithClockSetsTimestamps(t *testing.T) {
	// A zone other than UTC shows that timestamps are converted.
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("UTC-7", -7*60*60))
	created := now
	store := memstore.New(memstore.WithClock(func() time.Time { return now }))
	check := func(field string, got *time.Time, want time.Time) {
		t.Helper()
		if got == nil || !got.Equal(want) || got.Location() != time.UTC {
			t.Errorf("%s = %v, want %v", field, got, want.UTC())
		}
	}

	task := mustCreate(t, store, taskstore.CreateInput{Title: "Timed"})
	check("CreatedAt", task.CreatedAt, created)
	check("UpdatedAt", task.UpdatedAt, created)
	if task.ClosedAt != nil {
		t.Errorf("ClosedAt of an open task = %v, want nil", task.ClosedAt)
	}

	now = now.Add(time.Hour)
	commented := now
	if err := store.AddComment(ctx, task.ID, "note"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}
	comments, err := store.Comments(ctx, task.ID)
	if err != nil || len(comments) != 1 {
		t.Fatalf("Comments = %+v, %v; want one", comments, err)
	}
	check("Comment.CreatedAt", comments[0].CreatedAt, commented)
	if comments[0].Author != memstore.DefaultActor || comments[0].IssueID != task.ID {
		t.Errorf("comment = %+v, want author %q on task %s", comments[0], memstore.DefaultActor, task.ID)
	}

	now = now.Add(time.Hour)
	closed := now
	if err := store.Close(ctx, task.ID, taskstore.CloseInput{Reason: "shipped"}); err != nil {
		t.Fatalf("Close: %v", err)
	}
	now = now.Add(time.Hour)
	if err := store.Close(ctx, task.ID, taskstore.CloseInput{Reason: "again"}); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	got := mustGet(t, store, task.ID)
	check("CreatedAt after Close", got.CreatedAt, created)
	check("UpdatedAt after Close", got.UpdatedAt, closed)
	check("ClosedAt after Close", got.ClosedAt, closed)
	if got.CloseReason != "shipped" {
		t.Errorf("CloseReason = %q, want the first reason %q", got.CloseReason, "shipped")
	}

	reopened := mustUpdate(t, store, task.ID, taskstore.UpdateInput{Status: ptr(taskstore.StatusOpen)})
	if reopened.ClosedAt != nil || reopened.CloseReason != "" {
		t.Errorf("reopened task keeps ClosedAt %v and CloseReason %q", reopened.ClosedAt, reopened.CloseReason)
	}
	check("UpdatedAt after reopening", reopened.UpdatedAt, now)
}

func TestIDPrefixAndOrder(t *testing.T) {
	store := memstore.New(memstore.WithIDPrefix("demo-"))
	var want []string
	// More than nine tasks, so that sorting IDs as text would show.
	for i := 1; i <= 12; i++ {
		id := mustCreate(t, store, taskstore.CreateInput{Title: fmt.Sprintf("Task %d", i)}).ID
		if id != fmt.Sprintf("demo-%d", i) {
			t.Fatalf("ID of task %d = %q", i, id)
		}
		want = append(want, id)
	}
	if got := readyIDs(t, store); !slices.Equal(got, want) {
		t.Errorf("Ready order = %v, want creation order %v", got, want)
	}

	// Limit applies to matches, not to the tasks scanned.
	if err := store.AddLabel(ctx, "demo-11", "late"); err != nil {
		t.Fatalf("AddLabel: %v", err)
	}
	tasks, err := store.List(ctx, taskstore.ListQuery{Labels: []string{"late"}, Limit: 1})
	if err != nil || len(tasks) != 1 || tasks[0].ID != "demo-11" {
		t.Errorf("List(late, Limit 1) = %+v, %v; want demo-11", tasks, err)
	}
}

func TestDeferUntilGatesReady(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	store := memstore.New(memstore.WithClock(func() time.Time { return now }))
	id := mustCreate(t, store, taskstore.CreateInput{Title: "Later"}).ID
	until := now.Add(time.Hour)

	mustUpdate(t, store, id, taskstore.UpdateInput{DeferUntil: &until})
	if got := readyIDs(t, store); len(got) != 0 {
		t.Errorf("Ready before DeferUntil = %v, want none", got)
	}
	now = until
	if got := readyIDs(t, store); !slices.Equal(got, []string{id}) {
		t.Errorf("Ready at DeferUntil = %v, want %s", got, id)
	}

	now = until.Add(-time.Minute)
	cleared := mustUpdate(t, store, id, taskstore.UpdateInput{DeferUntil: &until, ClearDefer: true})
	if cleared.DeferUntil != nil {
		t.Errorf("DeferUntil = %v, want ClearDefer to win", cleared.DeferUntil)
	}
	if got := readyIDs(t, store); !slices.Equal(got, []string{id}) {
		t.Errorf("Ready after ClearDefer = %v, want %s", got, id)
	}
}

func TestCreateAndUpdateInput(t *testing.T) {
	store := memstore.New()
	task := mustCreate(t, store, taskstore.CreateInput{
		Title:    "Full",
		Type:     "bug",
		Assignee: " worker-1 ",
		Labels:   []string{" a ", "b", "a", ""},
	})
	if task.Type != "bug" || task.Assignee != "worker-1" || task.Priority != 2 {
		t.Errorf("Create = %+v, want type bug, assignee worker-1, priority 2", task)
	}
	if !slices.Equal(task.Labels, []string{"a", "b"}) {
		t.Errorf("Labels = %v, want [a b]", task.Labels)
	}
	if got := mustCreate(t, store, taskstore.CreateInput{Title: "Urgent", Priority: ptr(0)}); got.Priority != 0 {
		t.Errorf("explicit priority 0 became %d", got.Priority)
	}

	got := mustUpdate(t, store, task.ID, taskstore.UpdateInput{
		Description: ptr("details"),
		Priority:    ptr(1),
		Assignee:    ptr(""),
		Status:      ptr(taskstore.StatusBlocked),
	})
	if got.Title != "Full" || got.Description != "details" || got.Priority != 1 || got.Assignee != "" || got.Status != taskstore.StatusBlocked {
		t.Errorf("Update = %+v", got)
	}

	if err := store.AddLabel(ctx, task.ID, " b "); err != nil {
		t.Fatalf("AddLabel: %v", err)
	}
	if got := mustGet(t, store, task.ID); !slices.Equal(got.Labels, []string{"a", "b"}) {
		t.Errorf("Labels after adding a duplicate = %v, want [a b]", got.Labels)
	}
}

func TestInvalidInput(t *testing.T) {
	store := memstore.New()
	id := mustCreate(t, store, taskstore.CreateInput{Title: "Task"}).ID
	update := func(input taskstore.UpdateInput) error {
		_, err := store.Update(ctx, id, input)
		return err
	}
	_, blankKeyErr := store.Create(ctx, taskstore.CreateInput{Title: "T", Metadata: map[string]string{" ": "v"}})
	_, blankActorErr := store.As(" ").Claim(ctx, id)
	before := mustRevision(t, store)

	tests := []struct {
		call string
		got  error
		want error
	}{
		{"Create with a blank metadata key", blankKeyErr, taskstore.ErrInvalidConfig},
		{"Claim with a blank actor", blankActorErr, taskstore.ErrInvalidConfig},
		{"Update with an unknown status", update(taskstore.UpdateInput{Status: ptr(taskstore.Status("nope"))}), taskstore.ErrInvalidConfig},
		{"Update with a good and a bad field", update(taskstore.UpdateInput{Description: ptr("x"), Title: ptr(" ")}), taskstore.ErrInvalidConfig},
		{"AddDependency on itself", store.AddDependency(ctx, id, id), taskstore.ErrInvalidConfig},
		{"AddDependency on a blank ID", store.AddDependency(ctx, id, " "), taskstore.ErrInvalidConfig},
		{"AddDependency on an unknown ID", store.AddDependency(ctx, id, "missing"), taskstore.ErrNotFound},
		{"AddDependency of an unknown ID", store.AddDependency(ctx, "missing", id), taskstore.ErrNotFound},
		{"AddLabel with a blank label", store.AddLabel(ctx, id, " "), taskstore.ErrInvalidConfig},
		{"AddComment with a blank body", store.AddComment(ctx, id, "\n"), taskstore.ErrInvalidConfig},
		{"SetMetadata with a blank key", store.SetMetadata(ctx, id, "", "v"), taskstore.ErrInvalidConfig},
		{"Release of an unknown ID", store.Release(ctx, "missing"), taskstore.ErrNotFound},
		{"Close of an unknown ID", store.Close(ctx, "missing", taskstore.CloseInput{}), taskstore.ErrNotFound},
	}
	for _, tt := range tests {
		if !errors.Is(tt.got, tt.want) {
			t.Errorf("%s: error = %v, want one matching %q", tt.call, tt.got, tt.want)
		}
	}
	if after := mustRevision(t, store); after != before {
		t.Errorf("failed calls changed the revision from %s to %s", before, after)
	}
}

func TestClaimRules(t *testing.T) {
	store := memstore.New(memstore.WithActor("worker-1"))
	rival := store.As("worker-2")
	wantLost := func(call string, err error, owner string) {
		t.Helper()
		var lost *taskstore.LostRaceError
		if !errors.As(err, &lost) {
			t.Fatalf("%s: error = %v, want a *LostRaceError", call, err)
		}
		if lost.Owner != owner {
			t.Errorf("%s: owner = %q, want %q", call, lost.Owner, owner)
		}
	}

	id := mustCreate(t, store, taskstore.CreateInput{Title: "Claimed"}).ID
	if _, err := store.Claim(ctx, id); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	before := mustRevision(t, store)
	if _, err := store.Claim(ctx, id); err != nil {
		t.Errorf("repeated Claim by the holder: %v", err)
	}
	if after := mustRevision(t, store); after != before {
		t.Errorf("repeated Claim changed the revision from %s to %s", before, after)
	}
	_, err := rival.Claim(ctx, id)
	wantLost("Claim of a held task", err, "worker-1")

	if err := store.Close(ctx, id, taskstore.CloseInput{}); err != nil {
		t.Fatalf("Close: %v", err)
	}
	_, err = store.Claim(ctx, id)
	wantLost("Claim of a closed task", err, "")

	assigned := mustCreate(t, store, taskstore.CreateInput{Title: "Assigned", Assignee: "worker-2"}).ID
	_, err = store.Claim(ctx, assigned)
	wantLost("Claim of a task assigned to someone else", err, "worker-2")
	if _, err := rival.Claim(ctx, assigned); err != nil {
		t.Errorf("Claim by the assignee: %v", err)
	}

	parked := mustCreate(t, store, taskstore.CreateInput{Title: "Parked"}).ID
	mustUpdate(t, store, parked, taskstore.UpdateInput{Status: ptr(taskstore.StatusNeedsHuman)})
	_, err = store.Claim(ctx, parked)
	wantLost("Claim of a needs-human task", err, "")
}

func TestConcurrentClaimHasOneWinner(t *testing.T) {
	store := memstore.New()
	id := mustCreate(t, store, taskstore.CreateInput{Title: "Contested"}).ID

	const claimers = 32
	errs := make([]error, claimers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range claimers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			view := store.As(fmt.Sprintf("worker-%d", i))
			<-start
			_, errs[i] = view.Claim(ctx, id)
			// Unrelated reads and writes, for the race detector.
			_ = view.AddComment(ctx, id, "tried to claim")
			_, _ = view.List(ctx, taskstore.ListQuery{IncludeComments: true})
			_, _ = view.Create(ctx, taskstore.CreateInput{Title: "Side task"})
		}()
	}
	close(start)
	wg.Wait()

	holder := mustGet(t, store, id).Assignee
	wins := 0
	for i, err := range errs {
		if err == nil {
			wins++
			if want := fmt.Sprintf("worker-%d", i); holder != want {
				t.Errorf("%s won but the assignee is %q", want, holder)
			}
			continue
		}
		var lost *taskstore.LostRaceError
		if !errors.As(err, &lost) || lost.ID != id || lost.Owner != holder {
			t.Errorf("worker-%d: error = %v, want a *LostRaceError naming %q", i, err, holder)
		}
	}
	if wins != 1 {
		t.Errorf("%d claims won, want exactly 1", wins)
	}

	tasks, err := store.List(ctx, taskstore.ListQuery{})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	seen := make(map[string]bool)
	for _, task := range tasks {
		seen[task.ID] = true
	}
	if len(tasks) != claimers+1 || len(seen) != len(tasks) {
		t.Errorf("got %d tasks with %d distinct IDs, want %d of each", len(tasks), len(seen), claimers+1)
	}
}

func TestCanceledContext(t *testing.T) {
	store := memstore.New()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := store.Create(canceled, taskstore.CreateInput{Title: "Task"}); !errors.Is(err, context.Canceled) {
		t.Errorf("Create error = %v, want context.Canceled", err)
	}
	if _, err := store.List(canceled, taskstore.ListQuery{}); !errors.Is(err, context.Canceled) {
		t.Errorf("List error = %v, want context.Canceled", err)
	}
	if got := readyIDs(t, store); len(got) != 0 {
		t.Errorf("a canceled Create added %v", got)
	}
}
