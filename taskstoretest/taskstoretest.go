package taskstoretest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/andrew-bierman/taskstore"
)

// Factory opens a store that acts as actor. Every store returned during one
// [Run] must use the same backend, so that actors see and compete for each
// other's tasks. Report failures with t.Fatal.
type Factory func(t *testing.T, actor string) taskstore.TaskStore

// Option configures [Run].
type Option func(*config)

type config struct {
	skip []string
}

// Skip skips the named subtests of [Run], for example Skip("dependencies").
// Run fails on a name that matches no subtest.
func Skip(names ...string) Option {
	return func(c *config) { c.skip = append(c.skip, names...) }
}

var subtests = []struct {
	name string
	run  func(*testing.T, *suite)
}{
	{"create_validation", testCreateValidation},
	{"get_and_not_found", testGetAndNotFound},
	{"list_filters", testListFilters},
	{"ready_excludes_claimed_and_closed", testReadyExcludesClaimedAndClosed},
	{"update_fields", testUpdateFields},
	{"claim_release_heartbeat", testClaimReleaseHeartbeat},
	{"claim_race", testClaimRace},
	{"close_guard", testCloseGuard},
	{"dependencies", testDependencies},
	{"labels", testLabels},
	{"comments", testComments},
	{"metadata", testMetadata},
	{"revision", testRevision},
}

// Run checks the stores opened by newStore against the TaskStore contract, one
// subtest per area:
//
//   - create_validation
//   - get_and_not_found
//   - list_filters
//   - ready_excludes_claimed_and_closed
//   - update_fields
//   - claim_release_heartbeat
//   - claim_race (needs Capabilities.AtomicClaim)
//   - close_guard
//   - dependencies
//   - labels
//   - comments
//   - metadata
//   - revision
//
// Subtests run in order and none depends on another, so any of them can be
// left out with [Skip] or selected with go test -run.
func Run(t *testing.T, newStore Factory, opts ...Option) {
	t.Helper()
	var cfg config
	for _, opt := range opts {
		opt(&cfg)
	}
	for _, name := range cfg.skip {
		if !isSubtest(name) {
			t.Fatalf("taskstoretest.Skip(%q) matches no subtest", name)
		}
	}

	s := &suite{
		newStore: newStore,
		a:        open(t, newStore, "actor-a"),
		b:        open(t, newStore, "actor-b"),
		run:      strconv.FormatInt(time.Now().UnixNano(), 36),
	}
	caps, err := s.a.Capabilities(ctx)
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	s.caps = caps

	for _, st := range subtests {
		t.Run(st.name, func(t *testing.T) {
			if slices.Contains(cfg.skip, st.name) {
				t.Skip("skipped by taskstoretest.Skip")
			}
			st.run(t, s)
		})
	}
}

func isSubtest(name string) bool {
	for _, st := range subtests {
		if st.name == name {
			return true
		}
	}
	return false
}

var ctx = context.Background()

// suite is the state shared by the subtests of one Run.
type suite struct {
	newStore Factory
	a, b     taskstore.TaskStore // two actors on one backend
	caps     taskstore.Capabilities
	run      string // unique per Run, see tag
}

func open(t *testing.T, newStore Factory, actor string) taskstore.TaskStore {
	t.Helper()
	store := newStore(t, actor)
	if store == nil {
		t.Fatalf("Factory returned a nil TaskStore for %s", actor)
	}
	return store
}

// tag makes a label unique to this Run, so that filters on it match no task
// that was in the backend before.
func (s *suite) tag(name string) string {
	return name + "-" + s.run
}

func (s *suite) create(t *testing.T, input taskstore.CreateInput) taskstore.Task {
	t.Helper()
	task, err := s.a.Create(ctx, input)
	if err != nil {
		t.Fatalf("Create(%q): %v", input.Title, err)
	}
	if strings.TrimSpace(task.ID) == "" {
		t.Fatalf("Create(%q) returned a task without an ID: %+v", input.Title, task)
	}
	return task
}

func (s *suite) get(t *testing.T, id string) taskstore.Task {
	t.Helper()
	task, err := s.a.Get(ctx, id)
	if err != nil {
		t.Fatalf("Get(%s): %v", id, err)
	}
	return task
}

func (s *suite) claim(t *testing.T, id string) taskstore.Task {
	t.Helper()
	task, err := s.a.Claim(ctx, id)
	if err != nil {
		t.Fatalf("Claim(%s): %v", id, err)
	}
	if task.ID != id || task.Status != taskstore.StatusInProgress {
		t.Fatalf("Claim(%s) = %+v, want that task with status %q", id, task, taskstore.StatusInProgress)
	}
	return task
}

func (s *suite) close(t *testing.T, id string) {
	t.Helper()
	if err := s.a.Close(ctx, id, taskstore.CloseInput{Reason: "done"}); err != nil {
		t.Fatalf("Close(%s): %v", id, err)
	}
}

func (s *suite) list(t *testing.T, query taskstore.ListQuery) []taskstore.Task {
	t.Helper()
	tasks, err := s.a.List(ctx, query)
	if err != nil {
		t.Fatalf("List(%+v): %v", query, err)
	}
	return tasks
}

func (s *suite) ready(t *testing.T, query taskstore.ListQuery) []taskstore.Task {
	t.Helper()
	tasks, err := s.a.Ready(ctx, query)
	if err != nil {
		t.Fatalf("Ready(%+v): %v", query, err)
	}
	return tasks
}

func wantErr(t *testing.T, call string, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("%s error = %v, want one matching %q", call, got, want)
	}
}

func wantStatus(t *testing.T, after string, task taskstore.Task, want taskstore.Status) {
	t.Helper()
	if task.Status != want {
		t.Fatalf("status after %s = %q, want %q", after, task.Status, want)
	}
}

// wantTask fails unless tasks contains id, and returns that task.
func wantTask(t *testing.T, call string, tasks []taskstore.Task, id string) taskstore.Task {
	t.Helper()
	i := slices.IndexFunc(tasks, func(task taskstore.Task) bool { return task.ID == id })
	if i < 0 {
		t.Fatalf("%s is missing task %s, got %v", call, id, ids(tasks))
	}
	return tasks[i]
}

func wantNoTask(t *testing.T, call string, tasks []taskstore.Task, id string) {
	t.Helper()
	if slices.Contains(ids(tasks), id) {
		t.Fatalf("%s must not include task %s, got %v", call, id, ids(tasks))
	}
}

// wantOnly fails unless tasks holds exactly id.
func wantOnly(t *testing.T, call string, tasks []taskstore.Task, id string) {
	t.Helper()
	if !slices.Equal(ids(tasks), []string{id}) {
		t.Fatalf("%s = %v, want only %s", call, ids(tasks), id)
	}
}

func ids(tasks []taskstore.Task) []string {
	out := make([]string, 0, len(tasks))
	for _, task := range tasks {
		out = append(out, task.ID)
	}
	return out
}

func hasRef(refs []taskstore.DependencyRef, id string) bool {
	return slices.ContainsFunc(refs, func(ref taskstore.DependencyRef) bool { return ref.ID == id })
}

// hasComment matches by substring because some backends decorate the body.
func hasComment(comments []taskstore.Comment, body string) bool {
	return slices.ContainsFunc(comments, func(c taskstore.Comment) bool { return strings.Contains(c.Body, body) })
}

func testCreateValidation(t *testing.T, s *suite) {
	for _, title := range []string{"", "   \t "} {
		_, err := s.a.Create(ctx, taskstore.CreateInput{Title: title})
		wantErr(t, fmt.Sprintf("Create with title %q", title), err, taskstore.ErrInvalidConfig)
	}

	task := s.create(t, taskstore.CreateInput{Title: "Created task"})
	if task.Title != "Created task" {
		t.Fatalf("Create title = %q, want %q", task.Title, "Created task")
	}
	wantStatus(t, "Create", task, taskstore.StatusOpen)
}

func testGetAndNotFound(t *testing.T, s *suite) {
	task := s.create(t, taskstore.CreateInput{Title: "Fetched task"})
	got := s.get(t, task.ID)
	if got.ID != task.ID || got.Title != task.Title {
		t.Fatalf("Get(%s) = %+v, want ID and title of %+v", task.ID, got, task)
	}
	other, err := s.b.Get(ctx, task.ID)
	if err != nil {
		t.Fatalf("Get by actor-b of a task created by actor-a: %v (does the Factory share one backend?)", err)
	}
	if other.ID != task.ID {
		t.Fatalf("Get(%s) by actor-b returned task %s", task.ID, other.ID)
	}

	const missing = "nonexistent-task-id"
	_, err = s.a.Get(ctx, missing)
	wantErr(t, "Get of an unknown ID", err, taskstore.ErrNotFound)
	_, err = s.a.Claim(ctx, missing)
	wantErr(t, "Claim of an unknown ID", err, taskstore.ErrNotFound)
}

func testListFilters(t *testing.T, s *suite) {
	shared, alpha := s.tag("shared"), s.tag("alpha")
	t1 := s.create(t, taskstore.CreateInput{Title: "Alpha task", Labels: []string{alpha, shared}})
	t2 := s.create(t, taskstore.CreateInput{Title: "Beta task", Labels: []string{shared}})
	closed := s.create(t, taskstore.CreateInput{Title: "Closed task", Labels: []string{shared}})
	s.close(t, closed.ID)

	tasks := s.list(t, taskstore.ListQuery{})
	wantTask(t, "default List", tasks, t1.ID)
	wantTask(t, "default List", tasks, t2.ID)
	wantNoTask(t, "default List", tasks, closed.ID)

	tasks = s.list(t, taskstore.ListQuery{IncludeClosed: true})
	wantTask(t, "List with IncludeClosed", tasks, t1.ID)
	wantTask(t, "List with IncludeClosed", tasks, closed.ID)

	// Asking for closed tasks by status implies IncludeClosed.
	tasks = s.list(t, taskstore.ListQuery{Statuses: []taskstore.Status{taskstore.StatusClosed}})
	wantTask(t, "List with Statuses closed", tasks, closed.ID)
	wantNoTask(t, "List with Statuses closed", tasks, t1.ID)

	wantOnly(t, "List with IDs", s.list(t, taskstore.ListQuery{IDs: []string{t2.ID}}), t2.ID)

	// Every label has to match: t2 only has one of the two.
	wantOnly(t, "List with two Labels", s.list(t, taskstore.ListQuery{Labels: []string{alpha, shared}}), t1.ID)

	tasks = s.list(t, taskstore.ListQuery{Labels: []string{shared}, Limit: 1})
	if len(tasks) != 1 {
		t.Fatalf("List with Limit 1 returned %d tasks: %v", len(tasks), ids(tasks))
	}
}

func testReadyExcludesClaimedAndClosed(t *testing.T, s *suite) {
	open := s.create(t, taskstore.CreateInput{Title: "Ready open"})
	claimed := s.create(t, taskstore.CreateInput{Title: "Ready claimed"})
	closed := s.create(t, taskstore.CreateInput{Title: "Ready closed"})
	s.claim(t, claimed.ID)
	s.close(t, closed.ID)

	tasks := s.ready(t, taskstore.ListQuery{})
	wantTask(t, "Ready", tasks, open.ID)
	wantNoTask(t, "Ready", tasks, claimed.ID)
	wantNoTask(t, "Ready", tasks, closed.ID)

	if err := s.a.Release(ctx, claimed.ID); err != nil {
		t.Fatalf("Release: %v", err)
	}
	wantTask(t, "Ready after Release", s.ready(t, taskstore.ListQuery{}), claimed.ID)
}

func testUpdateFields(t *testing.T, s *suite) {
	task := s.create(t, taskstore.CreateInput{Title: "Original title"})

	same, err := s.a.Update(ctx, task.ID, taskstore.UpdateInput{})
	if err != nil {
		t.Fatalf("Update without fields: %v", err)
	}
	if same.ID != task.ID || same.Title != task.Title {
		t.Fatalf("Update without fields = %+v, want the task unchanged: %+v", same, task)
	}

	// No capability covers descriptions, so an adapter may refuse them. One
	// that accepts the write has to store it.
	description := "Described by the conformance suite"
	_, err = s.a.Update(ctx, task.ID, taskstore.UpdateInput{Description: &description})
	switch {
	case errors.Is(err, taskstore.ErrUnsupported):
	case err != nil:
		t.Fatalf("Update description: %v, want success or ErrUnsupported", err)
	default:
		if got := s.get(t, task.ID); got.Description != description {
			t.Fatalf("description after Update = %q, want %q", got.Description, description)
		}
	}

	renamed := "Renamed title"
	updated, err := s.a.Update(ctx, task.ID, taskstore.UpdateInput{Title: &renamed})
	if !s.caps.RenameTask {
		wantErr(t, "Update title without RenameTask", err, taskstore.ErrUnsupported)
		return
	}
	if err != nil {
		t.Fatalf("Update title: %v", err)
	}
	if updated.Title != renamed {
		t.Fatalf("Update returned title %q, want %q", updated.Title, renamed)
	}

	blank := "  \t"
	_, err = s.a.Update(ctx, task.ID, taskstore.UpdateInput{Title: &blank})
	wantErr(t, "Update with a blank title", err, taskstore.ErrInvalidConfig)
	if got := s.get(t, task.ID); got.Title != renamed {
		t.Fatalf("stored title = %q, want %q", got.Title, renamed)
	}
}

func testClaimReleaseHeartbeat(t *testing.T, s *suite) {
	task := s.create(t, taskstore.CreateInput{Title: "Ownership task"})
	wantErr(t, "Heartbeat on an open task", s.a.Heartbeat(ctx, task.ID), taskstore.ErrNotOwner)

	claimed := s.claim(t, task.ID)
	wantStatus(t, "Claim", s.get(t, task.ID), taskstore.StatusInProgress)

	// This claim comes strictly after the first, so losing it does not depend
	// on AtomicClaim. claim_race covers simultaneous claims.
	_, err := s.b.Claim(ctx, task.ID)
	wantErr(t, "Claim of a task held by another actor", err, taskstore.ErrLostRace)

	if err := s.a.Heartbeat(ctx, task.ID); err != nil {
		t.Fatalf("Heartbeat by the holder: %v", err)
	}
	// Without an assignee the backend cannot tell a holder from anyone else.
	if claimed.Assignee != "" {
		wantErr(t, "Heartbeat by a non-holder", s.b.Heartbeat(ctx, task.ID), taskstore.ErrNotOwner)
		wantErr(t, "Release by a non-holder", s.b.Release(ctx, task.ID), taskstore.ErrNotOwner)
		wantStatus(t, "Release by a non-holder", s.get(t, task.ID), taskstore.StatusInProgress)
	}

	if err := s.a.Release(ctx, task.ID); err != nil {
		t.Fatalf("Release by the holder: %v", err)
	}
	wantStatus(t, "Release", s.get(t, task.ID), taskstore.StatusOpen)
	wantErr(t, "Heartbeat after Release", s.a.Heartbeat(ctx, task.ID), taskstore.ErrNotOwner)

	if _, err := s.b.Claim(ctx, task.ID); err != nil {
		t.Fatalf("Claim by another actor after Release: %v", err)
	}
}

func testClaimRace(t *testing.T, s *suite) {
	if !s.caps.AtomicClaim {
		t.Skip("adapter does not report AtomicClaim")
	}
	task := s.create(t, taskstore.CreateInput{Title: "Contested task"})

	const racers = 6
	stores := make([]taskstore.TaskStore, racers)
	for i := range stores {
		stores[i] = open(t, s.newStore, fmt.Sprintf("racer-%d", i))
	}
	start := make(chan struct{})
	errs := make([]error, racers)
	var wg sync.WaitGroup
	for i, store := range stores {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, errs[i] = store.Claim(ctx, task.ID)
		}()
	}
	close(start)
	wg.Wait()

	wins := 0
	for i, err := range errs {
		if err == nil {
			wins++
			continue
		}
		wantErr(t, fmt.Sprintf("losing Claim by racer-%d", i), err, taskstore.ErrLostRace)
	}
	if wins != 1 {
		t.Fatalf("%d of %d simultaneous claims won, want exactly 1 with AtomicClaim", wins, racers)
	}
}

func testCloseGuard(t *testing.T, s *suite) {
	task := s.create(t, taskstore.CreateInput{Title: "Guarded task"})
	claimed := s.claim(t, task.ID)

	err := s.a.Close(ctx, task.ID, taskstore.CloseInput{IfAssignee: "wrong-actor", Reason: "nope"})
	wantErr(t, "Close with the wrong IfAssignee", err, taskstore.ErrLostRace)
	wantStatus(t, "a refused Close", s.get(t, task.ID), taskstore.StatusInProgress)

	err = s.a.Close(ctx, task.ID, taskstore.CloseInput{IfAssignee: claimed.Assignee, Reason: "finished"})
	if err != nil {
		t.Fatalf("Close with IfAssignee %q: %v", claimed.Assignee, err)
	}
	wantStatus(t, "Close", s.get(t, task.ID), taskstore.StatusClosed)

	wantErr(t, "Heartbeat on a closed task", s.a.Heartbeat(ctx, task.ID), taskstore.ErrNotOwner)
	_, err = s.b.Claim(ctx, task.ID)
	wantErr(t, "Claim of a closed task", err, taskstore.ErrLostRace)
}

func testDependencies(t *testing.T, s *suite) {
	blocker := s.create(t, taskstore.CreateInput{Title: "Blocker"})
	dependent := s.create(t, taskstore.CreateInput{Title: "Dependent"})

	if !s.caps.Dependencies {
		wantErr(t, "AddDependency without Dependencies", s.a.AddDependency(ctx, dependent.ID, blocker.ID), taskstore.ErrUnsupported)
		wantErr(t, "RemoveDependency without Dependencies", s.a.RemoveDependency(ctx, dependent.ID, blocker.ID), taskstore.ErrUnsupported)
		return
	}

	add := func() {
		t.Helper()
		if err := s.a.AddDependency(ctx, dependent.ID, blocker.ID); err != nil {
			t.Fatalf("AddDependency: %v", err)
		}
		wantNoTask(t, "Ready while blocked", s.ready(t, taskstore.ListQuery{}), dependent.ID)
	}
	// wantEdge checks that Dependencies and List agree on whether the edge exists.
	wantEdge := func(after string, want bool) {
		t.Helper()
		refs, err := s.a.Dependencies(ctx, dependent.ID)
		if err != nil {
			t.Fatalf("Dependencies after %s: %v", after, err)
		}
		if hasRef(refs, blocker.ID) != want {
			t.Fatalf("Dependencies after %s = %+v, want %s listed: %t", after, refs, blocker.ID, want)
		}
		listed := wantTask(t, "List", s.list(t, taskstore.ListQuery{}), dependent.ID)
		if hasRef(listed.BlockedBy, blocker.ID) != want {
			t.Fatalf("BlockedBy in List after %s = %+v, want %s listed: %t", after, listed.BlockedBy, blocker.ID, want)
		}
	}

	add()
	wantEdge("AddDependency", true)

	if err := s.a.RemoveDependency(ctx, dependent.ID, blocker.ID); err != nil {
		t.Fatalf("RemoveDependency: %v", err)
	}
	wantEdge("RemoveDependency", false)
	wantTask(t, "Ready after RemoveDependency", s.ready(t, taskstore.ListQuery{}), dependent.ID)

	add()
	s.close(t, blocker.ID)
	wantTask(t, "Ready after the blocker closed", s.ready(t, taskstore.ListQuery{}), dependent.ID)
}

func testLabels(t *testing.T, s *suite) {
	initial, added := s.tag("initial"), s.tag("added")
	task := s.create(t, taskstore.CreateInput{Title: "Labels task", Labels: []string{initial}})

	if !s.caps.MutableLabels {
		wantErr(t, "AddLabel without MutableLabels", s.a.AddLabel(ctx, task.ID, added), taskstore.ErrUnsupported)
		wantErr(t, "RemoveLabel without MutableLabels", s.a.RemoveLabel(ctx, task.ID, initial), taskstore.ErrUnsupported)
		return
	}

	if err := s.a.AddLabel(ctx, task.ID, added); err != nil {
		t.Fatalf("AddLabel: %v", err)
	}
	got := s.get(t, task.ID).Labels
	if !slices.Contains(got, initial) || !slices.Contains(got, added) {
		t.Fatalf("labels after AddLabel = %v, want %q and %q", got, initial, added)
	}

	if err := s.a.RemoveLabel(ctx, task.ID, added); err != nil {
		t.Fatalf("RemoveLabel: %v", err)
	}
	got = s.get(t, task.ID).Labels
	if !slices.Contains(got, initial) || slices.Contains(got, added) {
		t.Fatalf("labels after RemoveLabel = %v, want %q without %q", got, initial, added)
	}
}

func testComments(t *testing.T, s *suite) {
	task := s.create(t, taskstore.CreateInput{Title: "Comments task"})
	const note = "conformance suite note"
	if err := s.a.AddComment(ctx, task.ID, note); err != nil {
		t.Fatalf("AddComment: %v", err)
	}

	query := taskstore.ListQuery{IncludeComments: true}
	if !s.caps.ListComments {
		_, err := s.a.Comments(ctx, task.ID)
		wantErr(t, "Comments without ListComments", err, taskstore.ErrUnsupported)
		_, err = s.a.List(ctx, query)
		wantErr(t, "List with IncludeComments without ListComments", err, taskstore.ErrUnsupported)
		_, err = s.a.Ready(ctx, query)
		wantErr(t, "Ready with IncludeComments without ListComments", err, taskstore.ErrUnsupported)
		return
	}

	comments, err := s.a.Comments(ctx, task.ID)
	if err != nil {
		t.Fatalf("Comments: %v", err)
	}
	if !hasComment(comments, note) {
		t.Fatalf("Comments = %+v, want one containing %q", comments, note)
	}
	listed := wantTask(t, "List with IncludeComments", s.list(t, query), task.ID)
	if !hasComment(listed.Comments, note) {
		t.Fatalf("List with IncludeComments has comments %+v, want one containing %q", listed.Comments, note)
	}
	ready := wantTask(t, "Ready with IncludeComments", s.ready(t, query), task.ID)
	if !hasComment(ready.Comments, note) {
		t.Fatalf("Ready with IncludeComments has comments %+v, want one containing %q", ready.Comments, note)
	}
}

func testMetadata(t *testing.T, s *suite) {
	if !s.caps.Metadata {
		_, err := s.a.Create(ctx, taskstore.CreateInput{
			Title:    "Metadata unsupported",
			Metadata: map[string]string{"origin": "conformance"},
		})
		wantErr(t, "Create with metadata without Metadata", err, taskstore.ErrUnsupported)
		task := s.create(t, taskstore.CreateInput{Title: "Plain task"})
		_, err = s.a.GetMetadata(ctx, task.ID, "origin")
		wantErr(t, "GetMetadata without Metadata", err, taskstore.ErrUnsupported)
		wantErr(t, "SetMetadata without Metadata", s.a.SetMetadata(ctx, task.ID, "origin", "conformance"), taskstore.ErrUnsupported)
		return
	}

	origin := s.tag("conformance")
	task := s.create(t, taskstore.CreateInput{
		Title:    "Metadata task",
		Metadata: map[string]string{"origin": origin},
	})
	if err := s.a.SetMetadata(ctx, task.ID, "expr", "a=b=c"); err != nil {
		t.Fatalf("SetMetadata: %v", err)
	}
	for key, want := range map[string]string{"origin": origin, "expr": "a=b=c", "unset_key": ""} {
		got, err := s.a.GetMetadata(ctx, task.ID, key)
		if err != nil {
			t.Fatalf("GetMetadata(%s): %v", key, err)
		}
		if got != want {
			t.Fatalf("GetMetadata(%s) = %q, want %q", key, got, want)
		}
	}

	match := map[string]string{"origin": origin, "expr": "a=b=c"}
	wantOnly(t, "List with Metadata", s.list(t, taskstore.ListQuery{Metadata: match}), task.ID)
	mismatch := map[string]string{"origin": origin, "expr": "other"}
	wantNoTask(t, "List with other Metadata", s.list(t, taskstore.ListQuery{Metadata: mismatch}), task.ID)
}

func testRevision(t *testing.T, s *suite) {
	rev, ok := s.a.(taskstore.Revisioner)
	if !s.caps.Revision {
		if ok {
			_, err := rev.Revision(ctx)
			wantErr(t, "Revision without Capabilities.Revision", err, taskstore.ErrUnsupported)
		}
		return
	}
	if !ok {
		t.Fatalf("Capabilities.Revision is true but %T does not implement taskstore.Revisioner", s.a)
	}
	token := func(after string) string {
		t.Helper()
		got, err := rev.Revision(ctx)
		if err != nil {
			t.Fatalf("Revision after %s: %v", after, err)
		}
		if strings.TrimSpace(got) == "" {
			t.Fatalf("Revision after %s returned a blank token", after)
		}
		return got
	}

	before := token("setup")
	s.list(t, taskstore.ListQuery{IncludeClosed: true})
	if got := token("List"); got != before {
		t.Fatalf("Revision changed from %q to %q across a List", before, got)
	}
	task := s.create(t, taskstore.CreateInput{Title: "Revision task"})
	created := token("Create")
	if created == before {
		t.Fatalf("Revision is still %q after Create", created)
	}
	s.close(t, task.ID)
	if got := token("Close"); got == created {
		t.Fatalf("Revision is still %q after Close", got)
	}
}
