package taskstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// tk ready also prints in_progress tickets. Ready must not offer them: Claim
// refuses them, so a worker taking the first ready ticket would never move on.
func TestE2ETKAuditReadyLeavesOutClaimedTickets(t *testing.T) {
	ctx := context.Background()
	store, _ := newTKAuditStore(t, t.TempDir())
	var ids []string
	for _, title := range []string{"first", "second"} {
		task, err := store.Create(ctx, CreateInput{Title: title})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		ids = append(ids, task.ID)
	}
	// Drain the queue the way a worker does.
	for range ids {
		ready, err := store.Ready(ctx, ListQuery{Limit: 1})
		if err != nil || len(ready) != 1 {
			t.Fatalf("Ready = %+v, %v; want one ticket", ready, err)
		}
		if _, err := store.Claim(ctx, ready[0].ID); err != nil {
			t.Fatalf("Claim of a ready ticket: %v", err)
		}
	}
	if ready, err := store.Ready(ctx, ListQuery{}); err != nil || len(ready) != 0 {
		t.Fatalf("Ready with everything claimed = %+v, %v", ready, err)
	}
	// They are still listed, and still available when asked for by status.
	if all, err := store.List(ctx, ListQuery{}); err != nil || len(all) != len(ids) {
		t.Fatalf("List = %+v, %v; want both claimed tickets", all, err)
	}
	claimed, err := store.Ready(ctx, ListQuery{Statuses: []Status{StatusInProgress}})
	if err != nil || len(claimed) != len(ids) {
		t.Fatalf("Ready(in_progress) = %+v, %v; want both", claimed, err)
	}
}

// deletingTK wraps the real tk so that showing a ticket named in victim first
// deletes it, which is what another process does between listing and reading.
func deletingTK(t *testing.T, store *TK, tickets, victim string) {
	t.Helper()
	wrapper := filepath.Join(t.TempDir(), "tk")
	script := fmt.Sprintf("#!/bin/sh\nif [ \"$1\" = show ] && [ \"$2\" = '%s' ]; then rm -f '%s'; fi\nexec '%s' \"$@\"\n",
		victim, filepath.Join(tickets, victim+".md"), store.bin)
	if err := os.WriteFile(wrapper, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	store.bin = wrapper
}

func TestE2ETKAuditListSkipsTicketDeletedMeanwhile(t *testing.T) {
	ctx := context.Background()
	for name, list := range map[string]func(*TK) ([]Task, error){
		"List":  func(s *TK) ([]Task, error) { return s.List(ctx, ListQuery{IncludeClosed: true}) },
		"Ready": func(s *TK) ([]Task, error) { return s.Ready(ctx, ListQuery{}) },
	} {
		t.Run(name, func(t *testing.T) {
			store, tickets := newTKAuditStore(t, t.TempDir())
			writeTKAuditTicket(t, tickets, "a-keep", "open", "", "")
			writeTKAuditTicket(t, tickets, "a-gone", "open", "", "")
			deletingTK(t, store, tickets, "a-gone")
			tasks, err := list(store)
			if err != nil {
				t.Fatalf("one deleted ticket failed the listing: %v", err)
			}
			if got := tkAuditTaskIDs(tasks); len(got) != 1 || got[0] != "a-keep" {
				t.Fatalf("tickets = %v, want [a-keep]", got)
			}
		})
	}
}

// A ticket that exists but cannot be shown is an error, never a silent gap.
func TestE2ETKAuditListReportsUnreadableTicket(t *testing.T) {
	store, tickets := newTKAuditStore(t, t.TempDir())
	writeTKAuditTicket(t, tickets, "a-ok", "open", "", "")
	path := writeTKAuditTicket(t, tickets, "a-file", "open", "", "")
	// tk finds tickets by file name, so this one is listed but not shown.
	if err := os.Rename(path, filepath.Join(tickets, "renamed.md")); err != nil {
		t.Fatal(err)
	}
	if tasks, err := store.List(context.Background(), ListQuery{}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("List = %+v, %v; want the lookup error", tasks, err)
	}
}
