package main

import (
	"context"
	"fmt"

	taskstore "github.com/andrew-bierman/taskstore"
)

// heldBoard is a board used as the mirror. A board's in_progress is a claim,
// and its Close claims before completing; neither works on a task held for
// someone else, and claiming a mirror would be the double dispatch the hold
// prevents.
type heldBoard struct {
	taskstore.TaskStore
	hold string
}

// Update refuses, with ErrUnsupported (which Sync reports once and does not
// retry), the status writes a held mirror can never take: in_progress is a
// claim, and a canceled task is final.
func (h heldBoard) Update(ctx context.Context, id string, in taskstore.UpdateInput) (taskstore.Task, error) {
	if in.Status != nil {
		t, err := h.Get(ctx, id)
		if err != nil {
			return taskstore.Task{}, err
		}
		if t.State == "canceled" {
			return taskstore.Task{}, fmt.Errorf("%w: mirror %s was canceled on the board and cannot be reopened", taskstore.ErrUnsupported, id)
		}
		if *in.Status == taskstore.StatusInProgress && assigneeMatchesHold(t.Assignee, h.hold) {
			return taskstore.Task{}, fmt.Errorf("%w: a board shows in_progress only for a claimed task; held mirror %s stays as it is", taskstore.ErrUnsupported, id)
		}
	}
	return h.TaskStore.Update(ctx, id, in)
}

// Close cancels a held mirror. It does not force a task someone else holds.
func (h heldBoard) Close(ctx context.Context, id string, in taskstore.CloseInput) error {
	t, err := h.Get(ctx, id)
	if err != nil {
		return err
	}
	if assigneeMatchesHold(t.Assignee, h.hold) {
		in.Force = true
	}
	return h.TaskStore.Close(ctx, id, in)
}
