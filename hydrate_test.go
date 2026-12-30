package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHydrateCommentsConcurrentlyBoundsAndParallelizes(t *testing.T) {
	const (
		totalTasks = 20
		limit      = 4
	)
	tasks := make([]Task, totalTasks)
	counts := make(map[string]int, totalTasks)
	for i := range totalTasks {
		id := fmt.Sprintf("t-%d", i)
		tasks[i] = Task{ID: id, Title: id}
		if i%2 == 0 {
			counts[id] = 1
		}
	}

	var (
		inFlight    atomic.Int32
		maxInFlight atomic.Int32
		fetched     atomic.Int32
		gate        = make(chan struct{})
		gateOnce    sync.Once
	)

	err := hydrateCommentsConcurrently(context.Background(), tasks, counts, limit, func(ctx context.Context, id string) ([]Comment, error) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		if cur >= 2 {
			gateOnce.Do(func() { close(gate) })
		}
		select {
		case <-gate:
		case <-time.After(2 * time.Second):
		case <-ctx.Done():
			inFlight.Add(-1)
			return nil, ctx.Err()
		}
		inFlight.Add(-1)
		fetched.Add(1)
		return []Comment{{ID: "c-" + id, IssueID: id, Body: "body-" + id}}, nil
	})
	if err != nil {
		t.Fatalf("hydrateCommentsConcurrently: %v", err)
	}
	if got := fetched.Load(); got != totalTasks/2 {
		t.Fatalf("fetched = %d, want %d", got, totalTasks/2)
	}
	if max := maxInFlight.Load(); max < 2 || max > limit {
		t.Fatalf("maxInFlight = %d, want in [2, %d]", max, limit)
	}
	for i, task := range tasks {
		if i%2 == 0 {
			if len(task.Comments) != 1 || task.Comments[0].Body != "body-"+task.ID {
				t.Errorf("task %s comments = %+v, want 1 matching comment", task.ID, task.Comments)
			}
		} else if len(task.Comments) != 0 {
			t.Errorf("quiet task %s unexpectedly hydrated: %+v", task.ID, task.Comments)
		}
	}
}

func TestHydrateCommentsConcurrentlyIgnoresNotFound(t *testing.T) {
	tasks := []Task{
		{ID: "t-keep-1"},
		{ID: "t-gone"},
		{ID: "t-keep-2"},
	}
	counts := map[string]int{"t-keep-1": 1, "t-gone": 2, "t-keep-2": 1}

	err := hydrateCommentsConcurrently(context.Background(), tasks, counts, 4, func(_ context.Context, id string) ([]Comment, error) {
		if id == "t-gone" {
			return nil, fmt.Errorf("%w: deleted", ErrNotFound)
		}
		return []Comment{{IssueID: id, Body: "ok-" + id}}, nil
	})
	if err != nil {
		t.Fatalf("hydrateCommentsConcurrently: %v", err)
	}
	if len(tasks[0].Comments) != 1 || tasks[0].Comments[0].Body != "ok-t-keep-1" {
		t.Errorf("tasks[0].Comments = %+v", tasks[0].Comments)
	}
	if len(tasks[1].Comments) != 0 {
		t.Errorf("deleted task comments = %+v, want empty", tasks[1].Comments)
	}
	if len(tasks[2].Comments) != 1 || tasks[2].Comments[0].Body != "ok-t-keep-2" {
		t.Errorf("tasks[2].Comments = %+v", tasks[2].Comments)
	}
}

func TestHydrateCommentsConcurrentlyCancelsOnFirstError(t *testing.T) {
	tasks := []Task{
		{ID: "t-wait"},
		{ID: "t-fail"},
	}
	counts := map[string]int{"t-fail": 1, "t-wait": 1}
	boom := errors.New("backend failure")
	started := make(chan struct{})
	canceled := make(chan struct{})

	err := hydrateCommentsConcurrently(context.Background(), tasks, counts, 2, func(ctx context.Context, id string) ([]Comment, error) {
		if id == "t-fail" {
			<-started
			return nil, boom
		}
		close(started)
		<-ctx.Done()
		close(canceled)
		return nil, ctx.Err()
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want %v", err, boom)
	}
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("sibling fetch context was not canceled on error")
	}
}

func TestHydrateCommentsConcurrentlyRespectsCallerCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	tasks := []Task{{ID: "t-1"}, {ID: "t-2"}}
	counts := map[string]int{"t-1": 1, "t-2": 1}
	var calls atomic.Int32
	err := hydrateCommentsConcurrently(ctx, tasks, counts, 2, func(ctx context.Context, _ string) ([]Comment, error) {
		calls.Add(1)
		return nil, ctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("expected 0 fetches with already-canceled context, got %d", calls.Load())
	}
}

func TestBoardAndOmnigentConcurrentCommentHydration(t *testing.T) {
	ctx := context.Background()

	t.Run("board", func(t *testing.T) {
		mem := newMemBoardBackend()
		store, err := NewBoardWithBackend(mem.forActor("worker"), Config{
			Actor: "worker",
			Board: &BoardConfig{Channel: "tasks"},
		})
		if err != nil {
			t.Fatalf("NewBoardWithBackend: %v", err)
		}
		const n = 12
		ids := make([]string, n)
		for i := range n {
			created, err := store.Create(ctx, CreateInput{Title: fmt.Sprintf("task-%d", i)})
			if err != nil {
				t.Fatalf("Create %d: %v", i, err)
			}
			ids[i] = created.ID
			if err := store.AddComment(ctx, created.ID, fmt.Sprintf("note-%d", i)); err != nil {
				t.Fatalf("AddComment %d: %v", i, err)
			}
		}

		listed, err := store.List(ctx, ListQuery{IncludeComments: true})
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if len(listed) != n {
			t.Fatalf("len(listed) = %d, want %d", len(listed), n)
		}
		for i, task := range listed {
			if task.ID != ids[i] || len(task.Comments) != 1 || task.Comments[0].Body != fmt.Sprintf("note-%d", i) {
				t.Errorf("listed[%d] = %+v, want id=%s note-%d", i, task, ids[i], i)
			}
		}

		ready, err := store.Ready(ctx, ListQuery{IncludeComments: true})
		if err != nil {
			t.Fatalf("Ready: %v", err)
		}
		if len(ready) != n {
			t.Fatalf("len(ready) = %d, want %d", len(ready), n)
		}
		for i, task := range ready {
			if len(task.Comments) != 1 || task.Comments[0].Body != fmt.Sprintf("note-%d", i) {
				t.Errorf("ready[%d].Comments = %+v, want note-%d", i, task.Comments, i)
			}
		}
	})

	t.Run("omnigent", func(t *testing.T) {
		const n = 12
		tickets := make([]*omnigentTicket, n)
		for i := range n {
			tickets[i] = &omnigentTicket{
				ID:           fmt.Sprintf("t%d", i),
				Title:        fmt.Sprintf("ticket-%d", i),
				StageID:      "open",
				CommentCount: 1,
			}
		}
		store, srv := newOmnAudit(t, "bot@example.com", tickets...)
		for i := range n {
			id := fmt.Sprintf("t%d", i)
			srv.events[id] = []omnigentEvent{
				{
					ID:      strconv.Itoa(i),
					Kind:    "comment",
					Payload: json.RawMessage(fmt.Sprintf(`{"text":"note-%d"}`, i)),
				},
			}
		}
		tasks, err := store.List(ctx, ListQuery{IncludeComments: true})
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if len(tasks) != n {
			t.Fatalf("len(tasks) = %d, want %d", len(tasks), n)
		}
		for i, task := range tasks {
			if len(task.Comments) != 1 || task.Comments[0].Body != fmt.Sprintf("note-%d", i) {
				t.Errorf("tasks[%d].Comments = %+v, want note-%d", i, task.Comments, i)
			}
		}
	})
}
