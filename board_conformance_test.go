package taskstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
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
