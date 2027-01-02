package main

import (
	"context"
	"errors"
	"fmt"
	"strings"

	taskstore "github.com/andrew-bierman/taskstore"
)

// errMirrorRunning keeps a mirror open while its worker runs. The next sync
// tries again, and the run does not count as failed.
var errMirrorRunning = errors.New("left open while its worker runs")

// errWorkerStatus keeps the status a worker set on its own task. Wrapping
// ErrUnsupported makes Sync report it once and settle; the run does not count
// as failed.
var errWorkerStatus = fmt.Errorf("%w: its worker sets its status", taskstore.ErrUnsupported)

// heldMirror is a mirror whose tasks belong to the hold, or to the worker they
// were released to. Stores such as beads refuse to close a task that someone
// else holds, so a mirror would stay open after its source closed.
type heldMirror struct {
	taskstore.TaskStore
	hold     string
	claimant string
}

// asMirror wraps the mirror so that it can close tasks held for others.
func asMirror(store taskstore.TaskStore, adapter taskstore.AdapterKind, hold, claimant string) taskstore.TaskStore {
	if adapter == taskstore.AdapterBoard {
		return heldBoard{store, hold}
	}
	return heldMirror{store, hold, claimant}
}

// Update leaves the status of a worker's task alone: the source showing it as
// in progress must not wake a deferred task or undo its parking. Reopening a
// closed mirror still works.
func (h heldMirror) Update(ctx context.Context, id string, in taskstore.UpdateInput) (taskstore.Task, error) {
	if in.Status != nil {
		t, err := h.Get(ctx, id)
		if err != nil {
			return taskstore.Task{}, err
		}
		if h.workers(t) && t.Status != taskstore.StatusClosed {
			return taskstore.Task{}, fmt.Errorf("mirror %s stays %s: %w (%s)", id, t.Status, errWorkerStatus, t.Assignee)
		}
	}
	return h.TaskStore.Update(ctx, id, in)
}

func (h heldMirror) workers(t taskstore.Task) bool {
	return h.claimant != "" && strings.HasPrefix(t.Assignee, h.claimant)
}

// Close forces a mirror that the hold owns, or that the worker has stopped
// working on. It does not force a task that anyone else holds.
func (h heldMirror) Close(ctx context.Context, id string, in taskstore.CloseInput) error {
	t, err := h.Get(ctx, id)
	if err != nil {
		return err
	}
	worker := h.workers(t)
	if worker && t.Status == taskstore.StatusInProgress {
		return fmt.Errorf("mirror %s: %w (%s)", id, errMirrorRunning, t.Assignee)
	}
	if worker || assigneeMatchesHold(t.Assignee, h.hold) {
		in.Force = true
		in.IfAssignee = t.Assignee // not if someone took it meanwhile
	}
	return h.TaskStore.Close(ctx, id, in)
}

// onlyRunning reports whether err holds nothing but mirrors left to their
// worker.
func onlyRunning(err error) bool {
	if err == errMirrorRunning || err == errWorkerStatus {
		return true
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, e := range joined.Unwrap() {
			if !onlyRunning(e) {
				return false
			}
		}
		return true
	}
	if inner := errors.Unwrap(err); inner != nil {
		return onlyRunning(inner)
	}
	return false
}
