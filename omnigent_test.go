package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeOmnigentServer struct {
	mu      sync.Mutex
	tickets map[string]*omnigentTicket
	order   []string
	events  map[string][]omnigentEvent
	seq     int
}

func newFakeOmnigentServer() *fakeOmnigentServer {
	now := int64(1798080000)
	return &fakeOmnigentServer{
		tickets: map[string]*omnigentTicket{
			"t-open": {
				ID:           "t-open",
				ProjectID:    "proj-1",
				Number:       1,
				Title:        "Fix auth",
				Description:  "Revoke sessions",
				StageID:      "open",
				Labels:       []omnigentLabel{{Key: "kind", Value: "bug"}, {Key: "priority", Value: "P1"}},
				RelatedIDs:   []string{},
				OwnerID:      "local",
				CommentCount: 1,
				CreatedAt:    now,
				UpdatedAt:    now,
			},
			"t-review": {
				ID:        "t-review",
				ProjectID: "proj-1",
				Number:    2,
				Title:     "Needs review",
				StageID:   "review",
				Labels:    []omnigentLabel{{Key: "kind", Value: "feature"}, {Key: "assignee", Value: "Worker"}},
				OwnerID:   "local",
				CreatedAt: now,
				UpdatedAt: now,
			},
			"t-done": {
				ID:        "t-done",
				ProjectID: "proj-1",
				Number:    3,
				Title:     "Completed item",
				StageID:   "done",
				OwnerID:   "local",
				CreatedAt: now,
				UpdatedAt: now,
			},
		},
		order: []string{"t-open", "t-review", "t-done"},
		events: map[string][]omnigentEvent{
			"t-open": {
				{
					ID:        "ev-1",
					TicketID:  "t-open",
					Position:  0,
					Kind:      "created",
					UserID:    "local",
					Payload:   json.RawMessage(`{"title":"Fix auth"}`),
					CreatedAt: now,
				},
				{
					ID:        "ev-2",
					TicketID:  "t-open",
					Position:  1,
					Kind:      "comment",
					UserID:    "alice",
					Payload:   json.RawMessage(`{"text":"Triaged bug","audience":"agents"}`),
					CreatedAt: now + 10,
				},
			},
		},
		seq: 10,
	}
}

func (f *fakeOmnigentServer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		const prefix = "/v1/projects/proj-1/tickets"
		if !strings.HasPrefix(r.URL.Path, prefix) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"code":"not_found","message":"Not found"}}`))
			return
		}
		rest := strings.TrimPrefix(r.URL.Path, prefix)

		switch {
		case rest == "/summary" && r.Method == http.MethodGet:
			_, _ = w.Write([]byte(`{"stages":[{"id":"open","count":1}]}`))
			return

		case rest == "" && r.Method == http.MethodGet:
			var list []omnigentTicket
			for _, id := range f.order {
				list = append(list, *f.tickets[id])
			}
			_ = json.NewEncoder(w).Encode(omnigentTicketList{Object: "list", Data: list})
			return

		case rest == "" && r.Method == http.MethodPost:
			var req omnigentCreateRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			f.seq++
			id := "t-" + string(rune('a'+f.seq))
			stage := req.StageID
			if stage == "" {
				stage = "open"
			}
			tk := &omnigentTicket{
				ID:          id,
				ProjectID:   "proj-1",
				Number:      f.seq,
				Title:       req.Title,
				Description: req.Description,
				StageID:     stage,
				Labels:      req.Labels,
				RelatedIDs:  req.RelatedIDs,
				OwnerID:     "local",
				CreatedAt:   1798080100,
				UpdatedAt:   1798080100,
			}
			f.tickets[id] = tk
			f.order = append(f.order, id)
			_ = json.NewEncoder(w).Encode(tk)
			return
		}

		trimmed := strings.TrimPrefix(rest, "/")
		parts := strings.Split(trimmed, "/")
		id := parts[0]
		tk, ok := f.tickets[id]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"code":"not_found","message":"ticket not found"}}`))
			return
		}

		if len(parts) == 1 {
			switch r.Method {
			case http.MethodGet:
				_ = json.NewEncoder(w).Encode(tk)
				return
			case http.MethodPatch:
				var req omnigentEditRequest
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if req.Title != nil {
					tk.Title = *req.Title
				}
				if req.Description != nil {
					tk.Description = *req.Description
				}
				if req.StageID != nil {
					tk.StageID = *req.StageID
				}
				if req.RelatedIDs != nil {
					tk.RelatedIDs = *req.RelatedIDs
				}
				if len(req.RemoveLabels) > 0 {
					var kept []omnigentLabel
					for _, cur := range tk.Labels {
						drop := false
						for _, rem := range req.RemoveLabels {
							if cur.Key == rem {
								drop = true
								break
							}
						}
						if !drop {
							kept = append(kept, cur)
						}
					}
					tk.Labels = kept
				}
				for _, add := range req.AddLabels {
					replaced := false
					for i := range tk.Labels {
						if tk.Labels[i].Key == add.Key {
							tk.Labels[i] = add
							replaced = true
							break
						}
					}
					if !replaced {
						tk.Labels = append(tk.Labels, add)
					}
				}
				if req.Comment != nil {
					f.seq++
					payload, _ := json.Marshal(map[string]string{"text": *req.Comment})
					f.events[id] = append(f.events[id], omnigentEvent{
						ID:        "ev-" + string(rune('a'+f.seq)),
						TicketID:  id,
						Kind:      "comment",
						UserID:    "local",
						Payload:   payload,
						CreatedAt: 1798080200,
					})
					tk.CommentCount++
				}
				_ = json.NewEncoder(w).Encode(tk)
				return
			}
		}

		if len(parts) == 2 && parts[1] == "events" && r.Method == http.MethodGet {
			_ = json.NewEncoder(w).Encode(omnigentEventList{
				Object: "list",
				Data:   f.events[id],
			})
			return
		}

		if len(parts) == 2 && parts[1] == "comments" && r.Method == http.MethodPost {
			var req omnigentCommentRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			f.seq++
			payload, _ := json.Marshal(map[string]string{"text": req.Text})
			f.events[id] = append(f.events[id], omnigentEvent{
				ID:        "ev-" + string(rune('a'+f.seq)),
				TicketID:  id,
				Kind:      "comment",
				UserID:    "local",
				Payload:   payload,
				CreatedAt: 1798080300,
			})
			tk.CommentCount++
			_, _ = w.Write([]byte(`{"ok":true}`))
			return
		}

		w.WriteHeader(http.StatusNotFound)
	})
}

func TestOmnigentAdapterLifecycle(t *testing.T) {
	srv := httptest.NewServer(newFakeOmnigentServer().handler())
	defer srv.Close()

	ctx := context.Background()
	store, err := Open(Config{
		Adapter: AdapterOmnigent,
		Actor:   "Worker",
		Omnigent: &OmnigentConfig{
			URL:       srv.URL,
			ProjectID: "proj-1",
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	caps, err := store.Capabilities(ctx)
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	if !caps.RenameTask || !caps.MoveTask || !caps.MutableLabels || !caps.Dependencies || !caps.ListComments {
		t.Fatalf("unexpected capabilities: %+v", caps)
	}

	// List open + review (excludes done by default) with comments hydrated.
	tasks, err := store.List(ctx, ListQuery{IncludeComments: true})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(tasks) != 2 {
		t.Fatalf("List len = %d, want 2", len(tasks))
	}
	if tasks[0].Priority != 1 || tasks[0].Type != "bug" || len(tasks[0].Comments) != 1 {
		t.Fatalf("unexpected first task: %+v", tasks[0])
	}
	if tasks[1].Status != StatusNeedsHuman {
		t.Fatalf("tasks[1].Status = %q, want needs-human", tasks[1].Status)
	}

	// Ready only includes unclaimed open tasks.
	ready, err := store.Ready(ctx, ListQuery{})
	if err != nil {
		t.Fatalf("Ready: %v", err)
	}
	if len(ready) != 1 || ready[0].ID != "t-open" {
		t.Fatalf("Ready = %+v, want [t-open]", ready)
	}

	// Create, Claim, Heartbeat, Dependencies, Labels, Comments, Close.
	prio := 0
	created, err := store.Create(ctx, CreateInput{
		Title:       "New ticket",
		Description: "Details",
		Type:        "feature",
		Priority:    &prio,
		Labels:      []string{"area=api"},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if created.Status != StatusOpen || created.Type != "feature" {
		t.Fatalf("unexpected created task: %+v", created)
	}

	claimed, err := store.Claim(ctx, created.ID)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if claimed.Status != StatusInProgress || claimed.Assignee != "Worker" {
		t.Fatalf("unexpected claimed task: %+v", claimed)
	}
	if err := store.Heartbeat(ctx, created.ID); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}

	if err := store.AddDependency(ctx, created.ID, "t-open"); err != nil {
		t.Fatalf("AddDependency: %v", err)
	}
	deps, err := store.Dependencies(ctx, created.ID)
	if err != nil || len(deps) != 1 || deps[0].ID != "t-open" {
		t.Fatalf("Dependencies = %+v, err=%v", deps, err)
	}
	if err := store.RemoveDependency(ctx, created.ID, "t-open"); err != nil {
		t.Fatalf("RemoveDependency: %v", err)
	}

	if err := store.AddLabel(ctx, created.ID, "urgent"); err != nil {
		t.Fatalf("AddLabel: %v", err)
	}
	if err := store.RemoveLabel(ctx, created.ID, "urgent"); err != nil {
		t.Fatalf("RemoveLabel: %v", err)
	}

	if err := store.AddComment(ctx, created.ID, "Checking progress"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}
	comments, err := store.Comments(ctx, created.ID)
	if err != nil || len(comments) != 1 || comments[0].Body != "Checking progress" {
		t.Fatalf("Comments = %+v, err=%v", comments, err)
	}

	if err := store.Close(ctx, created.ID, CloseInput{Reason: "Shipped", IfAssignee: "Worker"}); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closedTask, err := store.Get(ctx, created.ID)
	if err != nil || closedTask.Status != StatusClosed {
		t.Fatalf("Get closed = %+v, err=%v", closedTask, err)
	}

	// Not found and metadata unsupported.
	if _, err := store.Get(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get missing err = %v, want ErrNotFound", err)
	}
	if _, err := store.GetMetadata(ctx, "t-open", "k"); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("GetMetadata err = %v, want ErrUnsupported", err)
	}
}

func TestOmnigentReadOnlyAndConfigValidation(t *testing.T) {
	if _, err := NewOmnigent(Config{Adapter: AdapterOmnigent}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing project_id err = %v, want ErrInvalidConfig", err)
	}
	if _, err := NewOmnigent(Config{
		Adapter:  AdapterOmnigent,
		Omnigent: &OmnigentConfig{URL: "ftp://bad", ProjectID: "p"},
	}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("bad url err = %v, want ErrInvalidConfig", err)
	}

	store, err := NewOmnigent(Config{
		Adapter:  AdapterOmnigent,
		ReadOnly: true,
		Timeout:  2 * time.Second,
		Omnigent: &OmnigentConfig{ProjectID: "p"},
	})
	if err != nil {
		t.Fatalf("NewOmnigent ReadOnly: %v", err)
	}
	if _, err := store.Create(context.Background(), CreateInput{Title: "x"}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("ReadOnly Create err = %v, want ErrReadOnly", err)
	}
}
