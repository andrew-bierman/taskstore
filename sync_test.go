package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

// memSyncStore is the minimal TaskStore Sync needs. Methods Sync must not
// call are left to the nil embedded interface and panic.
type memSyncStore struct {
	TaskStore
	prefix    string
	seq       int
	tasks     map[string]*Task
	order     []string
	writes    int
	updateErr error
	// store, when set, rewrites a status the backend cannot hold.
	store func(Status) Status
	// createErr fails Create after the task has been stored.
	createErr error
	// reject is a status Update refuses before writing anything.
	reject Status
	// hidden IDs are served by Get but left out of List.
	hidden map[string]bool
}

func newMemSyncStore(prefix string, titles ...string) *memSyncStore {
	m := &memSyncStore{prefix: prefix, tasks: map[string]*Task{}}
	for _, title := range titles {
		_, _ = m.Create(context.Background(), CreateInput{Title: title})
	}
	m.writes = 0
	return m
}

func (m *memSyncStore) List(context.Context, ListQuery) ([]Task, error) {
	out := make([]Task, 0, len(m.order))
	for _, id := range m.order {
		if !m.hidden[id] {
			out = append(out, *m.tasks[id])
		}
	}
	return out, nil
}

func (m *memSyncStore) Get(_ context.Context, id string) (Task, error) {
	t, ok := m.tasks[id]
	if !ok {
		return Task{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return *t, nil
}

func (m *memSyncStore) Create(_ context.Context, input CreateInput) (Task, error) {
	m.seq++
	m.writes++
	t := &Task{ID: fmt.Sprintf("%s-%d", m.prefix, m.seq), Title: input.Title, Description: input.Description, Status: StatusOpen, Assignee: input.Assignee}
	if input.Priority != nil {
		t.Priority = *input.Priority
	}
	m.tasks[t.ID] = t
	m.order = append(m.order, t.ID)
	if m.createErr != nil {
		return Task{}, m.createErr
	}
	return *t, nil
}

func (m *memSyncStore) Update(_ context.Context, id string, input UpdateInput) (Task, error) {
	t, ok := m.tasks[id]
	if !ok {
		return Task{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	if m.updateErr != nil {
		return Task{}, m.updateErr
	}
	if input.Status != nil && *input.Status == m.reject && m.reject != "" {
		return Task{}, fmt.Errorf("%w: no option for %q", ErrInvalidConfig, m.reject)
	}
	m.writes++
	if input.Title != nil {
		t.Title = *input.Title
	}
	if input.Description != nil {
		t.Description = *input.Description
	}
	if input.Priority != nil {
		t.Priority = *input.Priority
	}
	if input.Status != nil {
		t.Status = *input.Status
		if m.store != nil {
			t.Status = m.store(t.Status)
		}
	}
	return *t, nil
}

func (m *memSyncStore) Close(_ context.Context, id string, _ CloseInput) error {
	t, ok := m.tasks[id]
	if !ok {
		return fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	m.writes++
	t.Status = StatusClosed
	return nil
}

func (m *memSyncStore) remove(id string) {
	delete(m.tasks, id)
	m.order = slices.DeleteFunc(m.order, func(o string) bool { return o == id })
}

// mustSync runs Sync, fails on any error, and round-trips the state through
// JSON the way a caller persisting it would.
func mustSync(t *testing.T, a, b TaskStore, opts SyncOptions) SyncResult {
	t.Helper()
	res, err := Sync(context.Background(), a, b, opts)
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := res.Err(); err != nil {
		t.Fatalf("Sync actions failed: %v", err)
	}
	raw, err := json.Marshal(res.State)
	if err != nil {
		t.Fatal(err)
	}
	var state SyncState
	if err := json.Unmarshal(raw, &state); err != nil {
		t.Fatal(err)
	}
	res.State = state
	return res
}

func syncKinds(res SyncResult) string {
	kinds := make([]string, 0, len(res.Actions))
	for _, act := range res.Actions {
		kinds = append(kinds, string(act.Kind)+">"+string(act.Target))
	}
	return strings.Join(kinds, " ")
}

func TestSyncMirrorsThenPropagatesBothWays(t *testing.T) {
	a := newMemSyncStore("a", "Fix auth", "Write docs")
	b := newMemSyncStore("b", "Board card")
	a.tasks["a-2"].Status = StatusInProgress
	a.tasks["a-2"].Description = "the readme"

	res := mustSync(t, a, b, SyncOptions{})
	if got := syncKinds(res); got != "create>b create>b create>a" {
		t.Fatalf("first run actions = %q", got)
	}
	if len(res.State.Links) != 3 {
		t.Fatalf("links = %+v", res.State.Links)
	}
	if got := b.tasks["b-3"]; got.Title != "Write docs" || got.Description != "the readme" || got.Status != StatusInProgress {
		t.Fatalf("mirrored task = %+v", got)
	}
	if a.tasks["a-3"].Title != "Board card" {
		t.Fatalf("task mirrored into a = %+v", a.tasks["a-3"])
	}

	// A second run with nothing changed must not write.
	a.writes, b.writes = 0, 0
	res = mustSync(t, a, b, SyncOptions{State: res.State})
	if len(res.Actions) != 0 || a.writes+b.writes != 0 {
		t.Fatalf("idle run did work: %q (writes %d)", syncKinds(res), a.writes+b.writes)
	}

	// Different fields changed on each side of one pair merge cleanly.
	a.tasks["a-1"].Title = "Fix auth for real"
	b.tasks["b-2"].Status = StatusBlocked
	res = mustSync(t, a, b, SyncOptions{State: res.State})
	if got := syncKinds(res); got != "update>a update>b" {
		t.Fatalf("merge actions = %q", got)
	}
	if b.tasks["b-2"].Title != "Fix auth for real" || a.tasks["a-1"].Status != StatusBlocked {
		t.Fatalf("merge result a=%+v b=%+v", a.tasks["a-1"], b.tasks["b-2"])
	}

	// Closing goes through Close and reopening through Update.
	a.tasks["a-1"].Status = StatusClosed
	res = mustSync(t, a, b, SyncOptions{State: res.State})
	if b.tasks["b-2"].Status != StatusClosed {
		t.Fatalf("close not propagated: %+v", b.tasks["b-2"])
	}
	b.tasks["b-2"].Status = StatusOpen
	mustSync(t, a, b, SyncOptions{State: res.State})
	if a.tasks["a-1"].Status != StatusOpen {
		t.Fatalf("reopen not propagated: %+v", a.tasks["a-1"])
	}
}

func TestSyncConflictPolicies(t *testing.T) {
	older := time.Unix(1798080000, 0)
	newer := older.Add(time.Hour)
	for _, tc := range []struct {
		policy       SyncConflictPolicy
		wantA, wantB string
		target       SyncSide
	}{
		{SyncPreferA, "from a", "from a", SyncSideB},
		{SyncPreferB, "from b", "from b", SyncSideA},
		{SyncPreferNewer, "from b", "from b", SyncSideA},
		{SyncSkipConflicts, "from a", "from b", ""},
	} {
		t.Run(string(tc.policy), func(t *testing.T) {
			a := newMemSyncStore("a", "Task")
			b := newMemSyncStore("b")
			state := mustSync(t, a, b, SyncOptions{}).State
			a.tasks["a-1"].Title, a.tasks["a-1"].UpdatedAt = "from a", &older
			b.tasks["b-1"].Title, b.tasks["b-1"].UpdatedAt = "from b", &newer

			res := mustSync(t, a, b, SyncOptions{State: state, Conflict: tc.policy})
			if a.tasks["a-1"].Title != tc.wantA || b.tasks["b-1"].Title != tc.wantB {
				t.Fatalf("titles a=%q b=%q", a.tasks["a-1"].Title, b.tasks["b-1"].Title)
			}
			conflict := res.Actions[0]
			if conflict.Kind != SyncActionConflict || conflict.Target != tc.target || !slices.Equal(conflict.Fields, []SyncField{SyncTitle}) {
				t.Fatalf("conflict action = %+v", conflict)
			}
			// A skipped conflict is reported again; a resolved one is settled.
			again := mustSync(t, a, b, SyncOptions{State: res.State, Conflict: tc.policy})
			if skipped := tc.policy == SyncSkipConflicts; (len(again.Actions) > 0) != skipped {
				t.Fatalf("second run actions = %q", syncKinds(again))
			}
		})
	}
}

func TestSyncOrphanedLinkIsNotMirroredAgain(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b")
	state := mustSync(t, a, b, SyncOptions{}).State

	b.remove("b-1")
	res := mustSync(t, a, b, SyncOptions{State: state})
	if got := syncKinds(res); got != "orphan>b" {
		t.Fatalf("actions = %q", got)
	}
	if len(res.State.Links) != 1 || res.State.Links[0].Missing != SyncSideB {
		t.Fatalf("state = %+v", res.State)
	}
	res = mustSync(t, a, b, SyncOptions{State: res.State})
	if len(res.Actions) != 0 || len(b.tasks) != 0 || a.tasks["a-1"].Status != StatusOpen {
		t.Fatalf("deleted task came back: %q b=%v", syncKinds(res), b.tasks)
	}
	// Once the survivor is gone too, the tombstone is dropped.
	a.remove("a-1")
	if res = mustSync(t, a, b, SyncOptions{State: res.State}); len(res.State.Links) != 0 {
		t.Fatalf("tombstone kept: %+v", res.State)
	}
}

func TestSyncMatchAdoptsInsteadOfDuplicating(t *testing.T) {
	a := newMemSyncStore("a", "Shared", "Only in a", "Another a")
	b := newMemSyncStore("b", " shared ")
	b.tasks["b-1"].Status = StatusInProgress

	// A dry run plans the work and touches nothing.
	dry := mustSync(t, a, b, SyncOptions{Match: SyncMatchTitle, DryRun: true})
	if got := syncKinds(dry); got != "adopt> conflict>b update>b create>b create>b" {
		t.Fatalf("dry run actions = %q", got)
	}
	if a.writes+b.writes != 0 || len(dry.State.Links) != 0 {
		t.Fatalf("dry run wrote: writes=%d state=%+v", a.writes+b.writes, dry.State)
	}

	res, err := Sync(context.Background(), a, b, SyncOptions{Match: SyncMatchTitle, Conflict: SyncPreferB, MaxCreates: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(b.tasks) != 2 || len(a.tasks) != 3 {
		t.Fatalf("task counts a=%d b=%d", len(a.tasks), len(b.tasks))
	}
	if a.tasks["a-1"].Status != StatusInProgress || a.tasks["a-1"].Title != " shared " {
		t.Fatalf("adopted pair not resolved toward b: %+v", a.tasks["a-1"])
	}
	if err := res.Err(); !errors.Is(err, ErrUnsupported) || !strings.Contains(err.Error(), "create limit") {
		t.Fatalf("res.Err() = %v, want create limit", err)
	}
	if len(res.State.Links) != 2 {
		t.Fatalf("links = %+v", res.State.Links)
	}
}

func TestSyncDoesNotFlapWhenAStoreNormalizes(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b")
	b.store = func(s Status) Status {
		if s == StatusBlocked {
			return StatusOpen // b has no blocked state
		}
		return s
	}
	state := mustSync(t, a, b, SyncOptions{}).State

	a.tasks["a-1"].Status = StatusBlocked
	res := mustSync(t, a, b, SyncOptions{State: state})
	if got := syncKinds(res); got != "update>b" {
		t.Fatalf("actions = %q", got)
	}
	res = mustSync(t, a, b, SyncOptions{State: res.State})
	if len(res.Actions) != 0 || a.tasks["a-1"].Status != StatusBlocked {
		t.Fatalf("flapped: %q a=%+v", syncKinds(res), a.tasks["a-1"])
	}
	// A later real change on b still propagates.
	b.tasks["b-1"].Status = StatusInProgress
	mustSync(t, a, b, SyncOptions{State: res.State})
	if a.tasks["a-1"].Status != StatusInProgress {
		t.Fatalf("b change lost: %+v", a.tasks["a-1"])
	}
}

func TestSyncRetriesFailedWrites(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b")
	state := mustSync(t, a, b, SyncOptions{}).State

	a.tasks["a-1"].Title = "Renamed"
	b.updateErr = &AdapterError{Category: "test", Cause: errors.New("boom")}
	res, err := Sync(context.Background(), a, b, SyncOptions{State: state})
	if err != nil {
		t.Fatalf("a per-task failure must not fail the run: %v", err)
	}
	var adapterErr *AdapterError
	if !errors.As(res.Err(), &adapterErr) {
		t.Fatalf("res.Err() = %v", res.Err())
	}
	b.updateErr = nil
	mustSync(t, a, b, SyncOptions{State: res.State})
	if b.tasks["b-1"].Title != "Renamed" {
		t.Fatalf("write not retried: %+v", b.tasks["b-1"])
	}
}

func TestSyncOneWay(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b", "Only in b")
	res := mustSync(t, a, b, SyncOptions{Direction: SyncAToB})
	if len(a.tasks) != 1 || len(b.tasks) != 2 {
		t.Fatalf("one-way created in the source: a=%d b=%d", len(a.tasks), len(b.tasks))
	}
	b.tasks["b-2"].Title = "edited in b"
	res = mustSync(t, a, b, SyncOptions{State: res.State, Direction: SyncAToB})
	if a.tasks["a-1"].Title != "Task" || len(res.Actions) != 0 {
		t.Fatalf("target edit flowed back: %+v %q", a.tasks["a-1"], syncKinds(res))
	}
	a.tasks["a-1"].Title = "edited in a"
	mustSync(t, a, b, SyncOptions{State: res.State, Direction: SyncAToB})
	if b.tasks["b-2"].Title != "edited in a" {
		t.Fatalf("source edit not applied: %+v", b.tasks["b-2"])
	}
}

func TestSyncRejectsInvalidOptions(t *testing.T) {
	a, b := newMemSyncStore("a"), newMemSyncStore("b")
	dup := SyncState{Links: []SyncLink{{A: "a-1", B: "b-1"}, {A: "a-1", B: "b-2"}}}
	for name, opts := range map[string]SyncOptions{
		"field":     {Fields: []SyncField{"labels"}},
		"direction": {Direction: "sideways"},
		"conflict":  {Conflict: "coin_flip"},
		"dup link":  {State: dup},
		"blank id":  {State: SyncState{Links: []SyncLink{{A: "a-1"}}}},
	} {
		if _, err := Sync(context.Background(), a, b, opts); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: err = %v, want ErrInvalidConfig", name, err)
		}
	}
	if _, err := Sync(context.Background(), a, nil, SyncOptions{}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("nil store: err = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	res, err := Sync(ctx, a, b, SyncOptions{State: SyncState{Links: []SyncLink{{A: "a-1", B: "b-1"}}}})
	if !errors.Is(err, context.Canceled) || len(res.State.Links) != 1 {
		t.Errorf("canceled: err = %v state = %+v", err, res.State)
	}
}

// fakeGHBoard is a stateful gh runner serving a board of draft items.
type fakeGHBoard struct {
	t     *testing.T
	seq   int
	order []string
	items map[string]*fakeGHBoardItem
}

type fakeGHBoardItem struct{ title, body, option string }

var fakeGHBoardOptions = map[string]string{"OPT_TODO": "Todo", "OPT_PROG": "In progress", "OPT_REVIEW": "In review", "OPT_DONE": "Done"}

func (f *fakeGHBoard) add(title, option string) string {
	f.seq++
	id := fmt.Sprintf("PVTI_%d", f.seq)
	f.items[id] = &fakeGHBoardItem{title: title, option: option}
	f.order = append(f.order, id)
	return id
}

func (f *fakeGHBoard) node(id string) map[string]any {
	item := f.items[id]
	return map[string]any{
		"id": id, "type": "DRAFT_ISSUE", "project": map[string]any{"id": "PVT_1"},
		"fieldValues": map[string]any{"nodes": []any{map[string]any{
			"name": fakeGHBoardOptions[item.option], "optionId": item.option, "field": map[string]any{"id": "FLD_STATUS", "name": "Status"},
		}}},
		"content": map[string]any{"__typename": "DraftIssue", "id": "DI_" + id, "title": item.title, "body": item.body},
	}
}

func (f *fakeGHBoard) Run(_ context.Context, _ []string, stdin []byte) ([]byte, []byte, int, error) {
	var req ghProjectsGraphQLRequest
	if err := json.Unmarshal(stdin, &req); err != nil {
		f.t.Fatalf("graphql stdin: %v", err)
	}
	str := func(key string) string { s, _ := req.Variables[key].(string); return s }
	var data any
	switch {
	case strings.Contains(req.Query, "projectV2(number: $number)"):
		var options []any
		for _, id := range []string{"OPT_TODO", "OPT_PROG", "OPT_REVIEW", "OPT_DONE"} {
			options = append(options, map[string]any{"id": id, "name": fakeGHBoardOptions[id]})
		}
		data = map[string]any{"user": map[string]any{"projectV2": map[string]any{"id": "PVT_1", "fields": map[string]any{
			"nodes": []any{map[string]any{"__typename": "ProjectV2SingleSelectField", "id": "FLD_STATUS", "name": "Status", "options": options}},
		}}}}
	case strings.Contains(req.Query, "items(first: $first"):
		nodes := []any{}
		for _, id := range f.order {
			nodes = append(nodes, f.node(id))
		}
		data = map[string]any{"node": map[string]any{"items": map[string]any{"nodes": nodes}}}
	case strings.Contains(req.Query, "... on ProjectV2Item {"):
		if _, ok := f.items[str("id")]; !ok {
			data = map[string]any{"node": nil}
		} else {
			data = map[string]any{"node": f.node(str("id"))}
		}
	case strings.Contains(req.Query, "addProjectV2DraftIssue"):
		id := f.add(str("title"), "")
		f.items[id].body = str("body")
		data = map[string]any{"addProjectV2DraftIssue": map[string]any{"projectItem": map[string]any{"id": id}}}
	case strings.Contains(req.Query, "updateProjectV2DraftIssue"):
		item := f.items[strings.TrimPrefix(str("id"), "DI_")]
		item.title, item.body = str("title"), str("body")
		data = map[string]any{}
	case strings.Contains(req.Query, "updateProjectV2ItemFieldValue"):
		f.items[str("itemId")].option = str("optionId")
		data = map[string]any{}
	default:
		f.t.Fatalf("unexpected graphql query: %s", req.Query)
	}
	out, _ := json.Marshal(map[string]any{"data": data})
	return out, nil, 0, nil
}

func TestSyncGHProjectsWithOmnigent(t *testing.T) {
	board := &fakeGHBoard{t: t, items: map[string]*fakeGHBoardItem{}}
	card := board.add("Board card", "OPT_PROG")
	gh, err := NewGHProjects(Config{GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1, Runner: board}})
	if err != nil {
		t.Fatal(err)
	}
	fake := newFakeOmnigentServer()
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()
	omni, err := NewOmnigent(Config{Omnigent: &OmnigentConfig{URL: srv.URL, ProjectID: "proj-1"}})
	if err != nil {
		t.Fatal(err)
	}

	res := mustSync(t, gh, omni, SyncOptions{})
	if got := syncKinds(res); got != "create>b create>a create>a" {
		t.Fatalf("first run actions = %q", got)
	}
	titles := map[string]string{}
	for _, item := range board.items {
		titles[item.title] = fakeGHBoardOptions[item.option]
	}
	want := map[string]string{"Board card": "In progress", "Fix auth": "Todo", "Needs review": "In review"}
	if fmt.Sprint(titles) != fmt.Sprint(want) {
		t.Fatalf("board = %v, want %v (the done ticket must not be mirrored)", titles, want)
	}
	var mirrored *omnigentTicket
	for _, tk := range fake.tickets {
		if tk.Title == "Board card" {
			mirrored = tk
		}
	}
	if mirrored == nil || mirrored.StageID != "in_progress" {
		t.Fatalf("ticket mirrored from the board = %+v", mirrored)
	}

	// Rename the card on GitHub and finish a ticket in Omnigent.
	board.items[card].title = "Board card v2"
	fake.tickets["t-open"].StageID = "done"
	res = mustSync(t, gh, omni, SyncOptions{State: res.State})
	if got := syncKinds(res); got != "update>b update>a" {
		t.Fatalf("second run actions = %q", got)
	}
	if mirrored.Title != "Board card v2" {
		t.Fatalf("rename not synced: %+v", mirrored)
	}
	for _, item := range board.items {
		if item.title == "Fix auth" && item.option != "OPT_DONE" {
			t.Fatalf("close not synced to the board: %+v", item)
		}
	}
	if res = mustSync(t, gh, omni, SyncOptions{State: res.State}); len(res.Actions) != 0 {
		t.Fatalf("third run actions = %q", syncKinds(res))
	}
}

func TestSyncLinksTaskLeftByPartiallyFailedCreate(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b")
	b.createErr = &AdapterError{Category: "test", Cause: errors.New("502 after the item was created")}
	res := mustSync(t, a, b, SyncOptions{})
	b.createErr = nil
	if len(res.State.Links) != 1 || res.State.Links[0].B != "b-1" {
		t.Fatalf("leftover task not linked: %+v", res.State)
	}
	res = mustSync(t, a, b, SyncOptions{State: res.State})
	if len(a.tasks) != 1 || len(b.tasks) != 1 || len(res.Actions) != 0 {
		t.Fatalf("duplicates after a failed create: a=%d b=%d %q", len(a.tasks), len(b.tasks), syncKinds(res))
	}
}

func TestSyncAdoptedPairKeepsUnresolvedFieldsUnsettled(t *testing.T) {
	// Skipped conflict where one side is empty: it must stay a conflict.
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b", "Task")
	b.tasks["b-1"].Description = "notes"
	opts := SyncOptions{Match: SyncMatchTitle, Conflict: SyncSkipConflicts}
	res := mustSync(t, a, b, opts)
	opts.State = res.State
	res = mustSync(t, a, b, opts)
	if got := syncKinds(res); got != "conflict>" || a.tasks["a-1"].Description != "" {
		t.Fatalf("skipped conflict resolved itself: %q a=%+v", got, a.tasks["a-1"])
	}

	// Failed write on adoption: the winner must still win on the retry.
	a = newMemSyncStore("a", "Task")
	b = newMemSyncStore("b", "Task")
	b.tasks["b-1"].Description = "notes"
	b.updateErr = errors.New("boom")
	first, err := Sync(context.Background(), a, b, SyncOptions{Match: SyncMatchTitle})
	if err != nil || first.Err() == nil {
		t.Fatalf("err = %v, action err = %v", err, first.Err())
	}
	b.updateErr = nil
	mustSync(t, a, b, SyncOptions{State: first.State})
	if a.tasks["a-1"].Description != "" || b.tasks["b-1"].Description != "" {
		t.Fatalf("loser won after a failed write: a=%q b=%q", a.tasks["a-1"].Description, b.tasks["b-1"].Description)
	}
}

func TestSyncTombstoneSurvivesListLag(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b")
	state := mustSync(t, a, b, SyncOptions{}).State
	b.remove("b-1")
	state = mustSync(t, a, b, SyncOptions{State: state}).State

	a.hidden = map[string]bool{"a-1": true}
	res := mustSync(t, a, b, SyncOptions{State: state})
	if len(res.State.Links) != 1 {
		t.Fatalf("tombstone dropped while the survivor still exists: %+v", res.State)
	}
	// A dry run never changes the state, even when it would drop a link.
	a.remove("a-1")
	if res = mustSync(t, a, b, SyncOptions{State: state, DryRun: true}); len(res.State.Links) != 1 {
		t.Fatalf("dry run changed the state: %+v", res.State)
	}
}

func TestSyncUnwritableStatusDoesNotBlockOtherFields(t *testing.T) {
	a := newMemSyncStore("a", "Task")
	b := newMemSyncStore("b")
	b.reject = StatusBlocked
	state := mustSync(t, a, b, SyncOptions{}).State

	a.tasks["a-1"].Title, a.tasks["a-1"].Status = "Renamed", StatusBlocked
	res, err := Sync(context.Background(), a, b, SyncOptions{State: state})
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(res.Err(), ErrInvalidConfig) {
		t.Fatalf("res.Err() = %v, want the rejected status reported", res.Err())
	}
	if b.tasks["b-1"].Title != "Renamed" {
		t.Fatalf("title held back by the rejected status: %+v", b.tasks["b-1"])
	}
	// Reported once, then settled; a's status is left as it is.
	res = mustSync(t, a, b, SyncOptions{State: res.State})
	if len(res.Actions) != 0 || a.tasks["a-1"].Status != StatusBlocked {
		t.Fatalf("second run: %q a=%+v", syncKinds(res), a.tasks["a-1"])
	}
}
