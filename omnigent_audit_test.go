package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

const (
	omnAuditRoleID = "0123456789abcdef0123456789abcdef"
	omnAuditLeadID = "00000000000000000000000000000001"
)

// omnAuditServer follows the rules of Omnigent's own ticket routes: strict
// request bodies, end stages, assignees that must name a role or an email,
// and final updates that must read as prose.
type omnAuditServer struct {
	mu      sync.Mutex
	stages  [][2]string // id, "end" for an end stage
	tickets []*omnigentTicket
	events  map[string][]omnigentEvent
	bodies  []string
}

func newOmnAudit(t *testing.T, actor string, tickets ...*omnigentTicket) (*Omnigent, *omnAuditServer) {
	t.Helper()
	s := &omnAuditServer{
		stages:  [][2]string{{"open", ""}, {"in_progress", ""}, {"review", ""}, {"done", "end"}},
		tickets: tickets, events: map[string][]omnigentEvent{},
	}
	return newTestOmnigent(t, s, actor), s
}

func (s *omnAuditServer) ended(stage string) bool {
	return slices.Contains(s.stages, [2]string{stage, "end"})
}

func (s *omnAuditServer) assignee(value string) (omnigentLabel, bool) {
	name := strings.ToLower(strings.Join(strings.Fields(value), " "))
	id := strings.ReplaceAll(strings.TrimPrefix(name, "identity:"), "-", "")
	switch {
	case name == "release worker" || id == omnAuditRoleID:
		return omnigentLabel{Key: "assignee", Value: "Release Worker", IdentityID: omnAuditRoleID}, true
	case name == "lead" || name == "orchestrator" || id == omnAuditLeadID:
		return omnigentLabel{Key: "assignee", Value: "Lead", IdentityID: omnAuditLeadID}, true
	case strings.Contains(name, "@"):
		return omnigentLabel{Key: "assignee", Value: strings.TrimSpace(value)}, true
	}
	return omnigentLabel{}, false
}

func (s *omnAuditServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fail := func(status int, code, msg string) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": code, "message": msg}})
	}
	invalid := func(msg string) { fail(http.StatusBadRequest, "invalid_input", msg) }
	reply := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	page := func(n int) (int, int, *string) {
		start, _ := strconv.Atoi(r.URL.Query().Get("after"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		end := min(n, start+limit)
		if end == n {
			return start, end, nil
		}
		next := strconv.Itoa(end)
		return start, end, &next
	}

	id, sub, _ := strings.Cut(strings.Trim(strings.TrimPrefix(r.URL.Path, "/v1/projects/proj-1/tickets"), "/"), "/")
	if id == "summary" {
		rows := []map[string]any{}
		for _, st := range s.stages {
			rows = append(rows, map[string]any{"id": st[0], "is_complete": st[1] == "end"})
		}
		reply(map[string]any{"stages": rows})
		return
	}
	if id == "" {
		start, end, next := page(len(s.tickets))
		data := []omnigentTicket{}
		for _, tk := range s.tickets[start:end] {
			row := *tk
			row.CompletedAt = nil // the listing does not carry it
			data = append(data, row)
		}
		reply(omnigentTicketList{Object: "list", Data: data, NextCursor: next})
		return
	}
	i := slices.IndexFunc(s.tickets, func(tk *omnigentTicket) bool { return tk.ID == id })
	if i < 0 {
		fail(http.StatusNotFound, "not_found", "Ticket not found")
		return
	}
	tk := s.tickets[i]
	if sub == "events" {
		start, end, next := page(len(s.events[id]))
		reply(omnigentEventList{Object: "list", Data: append([]omnigentEvent{}, s.events[id][start:end]...), NextCursor: next})
		return
	}
	if r.Method == http.MethodGet {
		reply(tk)
		return
	}

	var raw json.RawMessage
	_ = json.NewDecoder(r.Body).Decode(&raw)
	s.bodies = append(s.bodies, string(raw))
	var req omnigentEditRequest
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		w.WriteHeader(http.StatusUnprocessableEntity)
		reply(map[string]any{"detail": []map[string]string{{"msg": err.Error()}}})
		return
	}
	stage := tk.StageID
	if req.StageID != nil {
		stage = *req.StageID
		if !slices.ContainsFunc(s.stages, func(st [2]string) bool { return st[0] == stage }) {
			invalid(fmt.Sprintf("'%s' isn't one of this project's stages", stage))
			return
		}
	}
	if req.Final && !s.ended(stage) {
		invalid("A final update is only for a ticket in an end stage")
		return
	}
	if req.Final && (len(*req.Comment) < 160 || len(strings.Fields(*req.Comment)) < 25) {
		invalid("A final update is for the human, so it wasn't posted: it reads as too short")
		return
	}
	labels := slices.DeleteFunc(slices.Clone(tk.Labels), func(l omnigentLabel) bool { return slices.Contains(req.RemoveLabels, l.Key) })
	for _, add := range req.AddLabels {
		if slices.Contains(req.RemoveLabels, add.Key) {
			invalid("A label key can't be both added and removed")
			return
		}
		if add.Key == "assignee" {
			var ok bool
			if add, ok = s.assignee(add.Value); !ok {
				invalid("No role with that name in this project")
				return
			}
		}
		labels = append(slices.DeleteFunc(labels, func(l omnigentLabel) bool { return l.Key == add.Key }), add)
	}
	tk.StageID, tk.Labels = stage, labels
	if req.Comment != nil {
		payload, _ := json.Marshal(map[string]any{"text": *req.Comment, "final": req.Final})
		s.events[id] = append(s.events[id], omnigentEvent{ID: "ev", TicketID: id, Kind: "comment", Payload: payload})
		tk.CommentCount++
	}
	reply(tk)
}

func TestOmnAuditCloseWithShortReason(t *testing.T) {
	store, srv := newOmnAudit(t, "bot@example.com", &omnigentTicket{ID: "t1", Title: "a", StageID: "open"},
		&omnigentTicket{ID: "t2", Title: "b", StageID: "open"})
	ctx := context.Background()
	if err := store.Close(ctx, "t1", CloseInput{Reason: "Shipped"}); err != nil {
		t.Fatalf("Close = %v", err)
	}
	long := strings.TrimSpace(strings.Repeat("The change is live and everyone can sign in again. ", 6))
	if err := store.Close(ctx, "t2", CloseInput{Reason: long}); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]string{"t1": "Shipped", "t2": long} {
		got, err := store.Get(ctx, id)
		comments, cErr := store.Comments(ctx, id)
		if err != nil || cErr != nil || got.Status != StatusClosed || len(comments) != 1 || comments[0].Body != want {
			t.Errorf("%s: %+v, comments %+v, %v, %v", id, got, comments, err, cErr)
		}
	}
	// A reason that qualifies still becomes the ticket's final update.
	if last := srv.bodies[len(srv.bodies)-1]; !strings.Contains(last, `"final":true`) {
		t.Errorf("long reason sent as %s", last)
	}
	// A rejection that has nothing to do with the reason is still reported.
	srv.stages = [][2]string{{"open", ""}, {"shipped", "end"}}
	srv.tickets[0].StageID = "open"
	var ae *AdapterError
	if err := store.Close(ctx, "t1", CloseInput{Reason: "x"}); !errors.As(err, &ae) || !strings.Contains(err.Error(), "stages") {
		t.Errorf("Close without a done stage = %v", err)
	}
}

// Omnigent matches an assignee loosely and shows the role's own name.
func TestOmnAuditClaimByAnyNameOfTheRole(t *testing.T) {
	ctx := context.Background()
	for _, actor := range []string{"release worker", "Release  Worker", omnAuditRoleID,
		"identity:" + omnAuditRoleID, "01234567-89ab-cdef-0123-456789abcdef", "orchestrator", "bot@example.com"} {
		store, srv := newOmnAudit(t, actor, &omnigentTicket{ID: "t1", Title: "a", StageID: "open"})
		if _, err := store.Claim(ctx, "t1"); err != nil {
			t.Errorf("%q: Claim = %v, but the ticket is %s with %+v", actor, err, srv.tickets[0].StageID, srv.tickets[0].Labels)
			continue
		}
		if _, err := store.Claim(ctx, "t1"); err != nil {
			t.Errorf("%q: second Claim = %v", actor, err)
		}
		if err := store.Heartbeat(ctx, "t1"); err != nil {
			t.Errorf("%q: Heartbeat = %v", actor, err)
		}
		if err := store.Release(ctx, "t1"); err != nil {
			t.Errorf("%q: Release = %v", actor, err)
		}
		if _, err := store.Claim(ctx, "t1"); err != nil {
			t.Errorf("%q: reclaim = %v", actor, err)
		}
		if err := store.Close(ctx, "t1", CloseInput{IfAssignee: actor}); err != nil {
			t.Errorf("%q: Close = %v", actor, err)
		}
	}
	store, srv := newOmnAudit(t, "orchestrator", &omnigentTicket{ID: "t1", Title: "a", StageID: "in_progress",
		Labels: []omnigentLabel{{Key: "assignee", Value: "Release Worker", IdentityID: omnAuditRoleID}}})
	if _, err := store.Claim(ctx, "t1"); !errors.Is(err, ErrLostRace) || len(srv.bodies) != 0 {
		t.Errorf("Claim of another role's ticket = %v, writes %q", err, srv.bodies)
	}
}

func TestOmnAuditCustomEndStageIsClosed(t *testing.T) {
	when := int64(1798080000)
	store, srv := newOmnAudit(t, "bot@example.com",
		&omnigentTicket{ID: "t1", Title: "finished", StageID: "shipped", CompletedAt: &when},
		&omnigentTicket{ID: "t2", Title: "created finished", StageID: "shipped"},
		&omnigentTicket{ID: "t3", Title: "todo", StageID: "triage"},
		&omnigentTicket{ID: "t4", Title: "blocked", StageID: "triage", RelatedIDs: []string{"t3"}},
		&omnigentTicket{ID: "t5", Title: "unblocked", StageID: "triage", RelatedIDs: []string{"t1"}})
	srv.stages = [][2]string{{"triage", ""}, {"building", ""}, {"shipped", "end"}}
	ctx := context.Background()
	ready, err := store.Ready(ctx, ListQuery{})
	var ids []string
	for _, task := range ready {
		ids = append(ids, task.ID)
	}
	if err != nil || !slices.Equal(ids, []string{"t3", "t5"}) {
		t.Errorf("Ready = %q, %v; want t3 and t5", ids, err)
	}
	for _, id := range []string{"t1", "t2"} {
		if got, err := store.Get(ctx, id); err != nil || got.Status != StatusClosed {
			t.Errorf("Get(%s) = %q, %v; want closed", id, got.Status, err)
		}
	}
	if _, err := store.Claim(ctx, "t2"); !errors.Is(err, ErrLostRace) || len(srv.bodies) != 0 {
		t.Errorf("Claim of a finished ticket = %v, writes %q", err, srv.bodies)
	}
}

func TestOmnAuditPagesTicketsAndEvents(t *testing.T) {
	var tickets []*omnigentTicket
	for i := range 250 {
		tickets = append(tickets, &omnigentTicket{ID: fmt.Sprintf("t%d", i), Title: "x", StageID: "open"})
	}
	store, srv := newOmnAudit(t, "bot@example.com", tickets...)
	for i := range 230 {
		srv.events["t7"] = append(srv.events["t7"], omnigentEvent{ID: strconv.Itoa(i), Kind: "comment", Payload: json.RawMessage(`{"text":"c"}`)})
	}
	tickets[7].CommentCount = 230
	tasks, err := store.List(context.Background(), ListQuery{IncludeComments: true})
	if err != nil || len(tasks) != 250 || len(tasks[7].Comments) != 230 {
		t.Fatalf("List = %d tasks, %v", len(tasks), err)
	}
}

func TestOmnAuditDependencyValidation(t *testing.T) {
	ctx := context.Background()
	store, srv := newOmnAudit(t, "bot@example.com", &omnigentTicket{ID: "t1", Title: "a", StageID: "open"})
	for _, bad := range []string{"", "   ", ".", "..", "a/b", "a?b", "a#b"} {
		if err := store.AddDependency(ctx, "t1", bad); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("AddDependency(%q) = %v, want ErrInvalidConfig", bad, err)
		}
		if err := store.RemoveDependency(ctx, "t1", bad); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("RemoveDependency(%q) = %v, want ErrInvalidConfig", bad, err)
		}
	}
	if err := store.AddDependency(ctx, "t1", "t1"); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("self AddDependency = %v, want ErrInvalidConfig", err)
	}
	if len(srv.bodies) != 0 {
		t.Fatalf("unexpected HTTP writes on invalid dependency input: %q", srv.bodies)
	}
}
