package taskstore

import (
	"context"
	"errors"
	"net/http"
	"testing"
)

func TestOmnigentHardeningStrictDecoders(t *testing.T) {
	body := ""
	store := newTestOmnigent(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}), "worker")
	ctx := context.Background()
	bodies := []string{
		`{`,
		`{"id":"t-1"`,
		`{"id":"t-1"} trailing`,
		`[{"id":"t-1"}]`,
		`"ticket"`,
		`null`,
		`123`,
	}
	for _, b := range bodies {
		body = b
		var ae *AdapterError
		if _, err := store.Get(ctx, "t-1"); !errors.As(err, &ae) {
			t.Errorf("Get(%q) = %v, want *AdapterError", b, err)
		}
	}
	for _, b := range []string{
		`{"data":null}`,
		`{"data":{}}`,
		`{"data":"x"}`,
		`{"data":[null]}`,
		`{"data":[1]}`,
		`{"data":[{"id":"t-1"}]} trailing`,
		`{`,
	} {
		body = b
		var ae *AdapterError
		if _, err := store.List(ctx, ListQuery{}); !errors.As(err, &ae) {
			t.Errorf("List(%q) = %v, want *AdapterError", b, err)
		}
	}
}

func TestOmnigentHardeningErrorStatusWrapping(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		want   error
	}{
		{http.StatusNotFound, `{"error":{"code":"not_found","message":"gone"}}`, ErrNotFound},
		{http.StatusForbidden, `{"detail":"nope"}`, ErrNotOwner},
		{http.StatusConflict, `{"detail":"claimed"}`, ErrLostRace},
		{http.StatusBadRequest, `{"error":{"code":"not_found"}}`, ErrNotFound},
		{http.StatusBadRequest, `{"error":"not an object"}`, nil},
		{http.StatusInternalServerError, `{"error":`, nil},
	} {
		store := newTestOmnigent(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = w.Write([]byte(tc.body))
		}), "worker")
		_, err := store.Get(context.Background(), "t-1")
		var ae *AdapterError
		if !errors.As(err, &ae) {
			t.Errorf("status %d body %q: err = %v, want *AdapterError", tc.status, tc.body, err)
		}
		if tc.want != nil && !errors.Is(err, tc.want) {
			t.Errorf("status %d body %q: err = %v, want %v", tc.status, tc.body, err, tc.want)
		}
	}
}

func TestOmnigentHardeningIDsStatusesLabelsAndEdges(t *testing.T) {
	store, srv := newOmnAudit(t, "bot@example.com", &omnigentTicket{ID: "t1", Title: "a", StageID: "open"})
	ctx := context.Background()
	for _, id := range []string{" t1", "t1 ", "t 1", "t1\x00", "t1\t", "t1/../x"} {
		if _, err := store.Get(ctx, id); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("Get(%q) = %v, want ErrInvalidConfig", id, err)
		}
		if err := store.AddLabel(ctx, id, "x"); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("AddLabel(%q) = %v, want ErrInvalidConfig", id, err)
		}
	}
	for _, label := range []string{"", " ", " x", "x ", "x= y", "x =y", "x\x00", "x\ny", "a=b c"} {
		if err := store.AddLabel(ctx, "t1", label); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("AddLabel(%q) = %v, want ErrInvalidConfig", label, err)
		}
	}
	for _, label := range []string{"PRIORITY", "Blocked", "assignee=x"} {
		if err := store.AddLabel(ctx, "t1", label); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("reserved AddLabel(%q) = %v, want ErrInvalidConfig", label, err)
		}
	}
	if _, err := store.Create(ctx, CreateInput{Title: "dup", Labels: []string{"a", "a=1"}}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("Create duplicate labels = %v, want ErrInvalidConfig", err)
	}
	for _, dep := range []string{" t1", "t1 ", "t 1", "t1\x00", "a/b"} {
		if err := store.AddDependency(ctx, "t1", dep); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("AddDependency(%q) = %v, want ErrInvalidConfig", dep, err)
		}
	}
	if err := store.AddDependency(ctx, " t1", "t2"); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("AddDependency padded id = %v, want ErrInvalidConfig", err)
	}
	if len(srv.bodies) != 0 {
		t.Fatalf("invalid inputs issued writes: %q", srv.bodies)
	}
	// Case-variant statuses map to the canonical stage.
	for _, raw := range []Status{Status("OPEN"), Status("In_Progress"), Status("NEEDS-HUMAN"), Status(" in_progress "), Status("\tBlocked\n")} {
		stage, _, _, err := omnigentStatusMutation(raw)
		if err != nil || stage == "" {
			t.Errorf("omnigentStatusMutation(%q) = %q, %v", raw, stage, err)
		}
	}
}
