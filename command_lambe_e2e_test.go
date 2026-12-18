package taskstore

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestE2ECommandLambeBRSQLiteUnchanged(t *testing.T) {
	adapterBin := requireBinary(t, "lambe-br-sqlite")
	dir := t.TempDir()

	store, err := Open(Config{
		Adapter: AdapterCommand,
		Path:    dir,
		Command: []string{adapterBin},
		Actor:   "lambe@e2e",
		Timeout: 15 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open command adapter: %v", err)
	}

	ctx := context.Background()
	caps, err := store.Capabilities(ctx)
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	if !caps.RenameTask || !caps.MoveTask || !caps.DeleteTask {
		t.Fatalf("expected lambe-br-sqlite capabilities, got %+v", caps)
	}

	created, err := store.Create(ctx, CreateInput{
		Title:  "Protocol v1 task",
		Labels: []string{"lambe", "e2e"},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	if err := store.SetMetadata(ctx, created.ID, "k1", "v1"); err != nil {
		t.Fatalf("SetMetadata: %v", err)
	}
	val, err := store.GetMetadata(ctx, created.ID, "k1")
	if err != nil || val != "v1" {
		t.Fatalf("GetMetadata got %q, err=%v", val, err)
	}

	claimed, err := store.Claim(ctx, created.ID)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if claimed.Status != StatusInProgress || claimed.Assignee != "lambe@e2e" {
		t.Fatalf("unexpected claimed issue: %+v", claimed)
	}

	// Second actor loses race on Claim.
	other, err := Open(Config{
		Adapter: AdapterCommand,
		Path:    dir,
		Command: []string{adapterBin},
		Actor:   "lambe@other",
		Timeout: 15 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open second actor: %v", err)
	}
	if _, err := other.Claim(ctx, created.ID); !errors.Is(err, ErrLostRace) {
		t.Fatalf("expected ErrLostRace for second actor, got %v", err)
	}

	if err := store.Heartbeat(ctx, created.ID); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if err := store.AddComment(ctx, created.ID, "protocol v1 comment"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}
	if err := store.Close(ctx, created.ID, CloseInput{IfAssignee: "lambe@e2e", Reason: "done"}); err != nil {
		t.Fatalf("Close: %v", err)
	}

	got, err := store.Get(ctx, created.ID)
	if err != nil || got.Status != StatusClosed {
		t.Fatalf("expected closed issue, got %+v, err=%v", got, err)
	}

	events, err := store.Events(ctx, 0)
	if err != nil || len(events) == 0 {
		t.Fatalf("expected journal events, got %+v, err=%v", events, err)
	}
}
