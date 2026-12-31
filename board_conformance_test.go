package taskstore

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
)

// conformancePagingBackend serves canned ListTasks pages in call order and
// records every query, so pagination behaviour is tested against the real
// Board.listByState loop rather than the in-memory backend's own paging.
type conformancePagingBackend struct {
	BoardBackend
	pages [][]BoardThreadSummary
	calls []BoardTasksQuery
}

func (b *conformancePagingBackend) ListTasks(_ context.Context, query BoardTasksQuery) (BoardTasksPage, error) {
	idx := len(b.calls)
	b.calls = append(b.calls, query)
	if idx < len(b.pages) {
		return BoardTasksPage{Tasks: b.pages[idx]}, nil
	}
	return BoardTasksPage{}, nil
}

func conformanceSummary(id string) BoardThreadSummary {
	return BoardThreadSummary{
		Message: BoardMessage{
			ID:      id,
			Channel: "tasks",
			Text:    "task " + id,
			Task:    &BoardTask{State: "ready"},
		},
	}
}

func TestBoardConformanceListPaginatesDeduplicatesAndCursors(t *testing.T) {
	ctx := context.Background()
	be := &conformancePagingBackend{pages: [][]BoardThreadSummary{
		{conformanceSummary("1"), conformanceSummary("2")},
		{conformanceSummary("2"), conformanceSummary("3")}, // "2" repeats across the page boundary
		{},
	}}
	board, err := NewBoardWithBackend(be, Config{Actor: "w", Board: &BoardConfig{Channel: "tasks"}})
	if err != nil {
		t.Fatal(err)
	}
	tasks, err := board.List(ctx, ListQuery{})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(tasks) != 3 {
		t.Fatalf("List returned %d tasks, want 3: %+v", len(tasks), tasks)
	}
	for i, want := range []string{"1", "2", "3"} {
		if tasks[i].ID != want {
			t.Fatalf("tasks[%d].ID = %q, want %q (order and deduplication)", i, tasks[i].ID, want)
		}
	}
	if len(be.calls) != 3 {
		t.Fatalf("ListTasks called %d times, want 3", len(be.calls))
	}
	for i, wantAfter := range []string{"", "2", "3"} {
		q := be.calls[i]
		if q.After != wantAfter || q.Limit != boardPageLimit || q.State != "open" || q.Channel != "tasks" {
			t.Errorf("call %d query = %+v, want After=%q Limit=%d State=open Channel=tasks", i, q, wantAfter, boardPageLimit)
		}
	}
}

func TestBoardConformanceListExceedingMaxPagesFails(t *testing.T) {
	ctx := context.Background()
	backend := &conformanceEndlessBackend{}
	board, err := NewBoardWithBackend(backend, Config{Actor: "w", Board: &BoardConfig{Channel: "tasks"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := board.List(ctx, ListQuery{}); err == nil || !strings.Contains(err.Error(), "maximum page count") {
		t.Fatalf("List = %v, want an error mentioning the maximum page count", err)
	}
	if backend.calls != maxBoardPages {
		t.Fatalf("ListTasks called %d times, want exactly maxBoardPages (%d)", backend.calls, maxBoardPages)
	}
}

// conformanceEndlessBackend returns one new task per call, forever.
type conformanceEndlessBackend struct {
	BoardBackend
	calls int
}

func (b *conformanceEndlessBackend) ListTasks(_ context.Context, _ BoardTasksQuery) (BoardTasksPage, error) {
	b.calls++
	return BoardTasksPage{Tasks: []BoardThreadSummary{conformanceSummary(fmt.Sprintf("t%d", b.calls))}}, nil
}

func TestBoardConformanceExpiredLeaseReopenIsLostRace(t *testing.T) {
	ctx := context.Background()
	mem := newMemBoardBackend()
	board := newMemBoard(t, mem.forActor("w"))
	task := mustCreate(t, board, CreateInput{Title: "x"})
	if _, err := board.Claim(ctx, task.ID); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	mem.expireClaim(task.ID)
	open := StatusOpen
	if _, err := board.Update(ctx, task.ID, UpdateInput{Status: &open}); !errors.Is(err, ErrLostRace) {
		t.Fatalf("Update to open after lease expiry = %v, want ErrLostRace", err)
	}
}

// TestBoardConformanceExpiredLeaseAllowsReclaimByAnotherActor covers the
// reclaim path the expiry/recovery suite does not: once the lease lapses, a
// different actor can claim the task, and the stale owner's heartbeat is
// rejected instead of silently extending the dead lease.
func TestBoardConformanceExpiredLeaseAllowsReclaimByAnotherActor(t *testing.T) {
	ctx := context.Background()
	mem := newMemBoardBackend()
	first := newMemBoard(t, mem.forActor("first"))
	second := newMemBoard(t, mem.forActor("second"))
	task := mustCreate(t, first, CreateInput{Title: "reclaim me"})
	if _, err := first.Claim(ctx, task.ID); err != nil {
		t.Fatalf("first Claim: %v", err)
	}
	mem.expireClaim(task.ID)
	if _, err := second.Claim(ctx, task.ID); err != nil {
		t.Fatalf("second Claim after expiry: %v", err)
	}
	if err := first.Heartbeat(ctx, task.ID); err == nil {
		t.Fatal("stale owner Heartbeat after reclaim = nil, want an error")
	}
	if err := second.Heartbeat(ctx, task.ID); err != nil {
		t.Fatalf("new owner Heartbeat: %v", err)
	}
}

func TestBoardConformanceReservedQueryParametersRejected(t *testing.T) {
	for _, key := range boardReservedQueryKeys {
		rawURL := "https://board.example.com/api/board?" + key + "=x"
		_, err := NewBoardHTTPBackend(BoardHTTPConfig{URL: rawURL})
		if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), key) {
			t.Errorf("NewBoardHTTPBackend(%q) = %v, want ErrInvalidConfig naming %q", rawURL, err, key)
		}
	}
	// Non-reserved parameters are accepted and preserved.
	if _, err := NewBoardHTTPBackend(BoardHTTPConfig{URL: "https://board.example.com/api/board?teamId=team_x&foo=bar"}); err != nil {
		t.Fatalf("NewBoardHTTPBackend with non-reserved query: %v", err)
	}
}

func TestBoardConformanceBaseQueryMergedOnEveryRequest(t *testing.T) {
	var mu sync.Mutex
	var seen url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = r.URL.Query()
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"tasks":[],"cursor":"0"}`))
	}))
	defer srv.Close()

	be, err := NewBoardHTTPBackend(BoardHTTPConfig{URL: srv.URL + "/api/board?teamId=team_x&foo=bar"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := be.ListTasks(context.Background(), BoardTasksQuery{
		Channel: "tasks", State: "open", After: "cur", Limit: 5, Labels: []string{"x=y"},
	}); err != nil {
		t.Fatalf("ListTasks: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	for k, want := range map[string]string{
		"teamId": "team_x", "foo": "bar", "channel": "tasks",
		"state": "open", "after": "cur", "limit": "5", "label": "x=y",
	} {
		if got := seen.Get(k); got != want {
			t.Errorf("query %s = %q, want %q (full query %v)", k, got, want, seen)
		}
	}
}

func TestBoardConformanceLabelMetadataPrefixCollisions(t *testing.T) {
	ctx := context.Background()
	// Identical label and metadata prefixes are rejected.
	if _, err := NewBoardWithBackend(newMemBoardBackend().forActor("w"), Config{
		Actor: "w", Board: &BoardConfig{Channel: "tasks", LabelPrefix: "ns.", MetadataPrefix: "ns."},
	}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("equal prefixes = %v, want ErrInvalidConfig", err)
	}
	// Neither prefix may squat the reserved taskstore.* adapter namespace.
	for _, tc := range []BoardConfig{
		{Channel: "tasks", LabelPrefix: "taskstore.tag."},
		{Channel: "tasks", MetadataPrefix: "taskstore.meta."},
	} {
		if _, err := NewBoardWithBackend(newMemBoardBackend().forActor("w"), Config{Actor: "w", Board: &tc}); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("prefixes %+v = %v, want ErrInvalidConfig", tc, err)
		}
	}
	// A bare label whose slug lands in the metadata namespace is rejected
	// instead of decoding back as metadata.
	board := newBoardWithPrefixes(t, newMemBoardBackend(), "tag.", "tag.meta.")
	if _, err := board.Create(ctx, CreateInput{Title: "x", Labels: []string{"meta.foo"}}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("Create with label in metadata namespace = %v, want ErrInvalidConfig", err)
	}
	// A metadata key whose encoded form falls inside the label namespace is
	// rejected instead of decoding back as a bare tag.
	board = newBoardWithPrefixes(t, newMemBoardBackend(), "meta.", "meta.x.")
	if _, err := board.Create(ctx, CreateInput{Title: "x", Metadata: map[string]string{"y": "1"}}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("Create with metadata key in label namespace = %v, want ErrInvalidConfig", err)
	}
}

func TestBoardConformanceLabelValuesCountUTF16Units(t *testing.T) {
	ctx := context.Background()
	board := newMemBoard(t, newMemBoardBackend().forActor("w"))
	// 128 astral-plane runes = 256 UTF-16 units: at the limit, accepted.
	if _, err := board.Create(ctx, CreateInput{
		Title:    "emoji metadata",
		Metadata: map[string]string{"note": strings.Repeat("😀", 128)},
	}); err != nil {
		t.Fatalf("Create with 256 UTF-16 units: %v", err)
	}
	// 129 astral-plane runes = 258 units: over the limit, rejected before any call.
	if _, err := board.Create(ctx, CreateInput{
		Title:    "emoji metadata",
		Metadata: map[string]string{"note": strings.Repeat("😀", 129)},
	}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Create with 258 UTF-16 units = %v, want ErrInvalidConfig", err)
	}
	// The same limit applies to bare label values.
	if _, err := board.Create(ctx, CreateInput{
		Title:  "emoji label",
		Labels: []string{strings.Repeat("😀", 129)},
	}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Create with over-limit label = %v, want ErrInvalidConfig", err)
	}
}

func TestBoardConformanceHostedURLEscapesNameAsOneSegment(t *testing.T) {
	got, err := hostedBoardURL("", "a/b c", "team_x")
	if err != nil {
		t.Fatalf("hostedBoardURL: %v", err)
	}
	want := "https://api.vercel.com/v1/messageboard/boards/a%2Fb%20c?teamId=team_x"
	if got != want {
		t.Fatalf("hostedBoardURL = %q, want %q", got, want)
	}
}
