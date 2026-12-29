package worker

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/andrew-bierman/taskstore"
)

var errTransport = errors.New("connection reset")

// manualTicker replaces newTicker for one test. Sending on ticks triggers one
// heartbeat; stopped is closed once the lease stops its ticker. It serves a
// single lease.
func manualTicker(t *testing.T) (ticks chan time.Time, stopped chan struct{}) {
	t.Helper()
	ticks = make(chan time.Time)
	stopped = make(chan struct{})
	original := newTicker
	newTicker = func(time.Duration) (<-chan time.Time, func()) {
		return ticks, func() { close(stopped) }
	}
	t.Cleanup(func() { newTicker = original })
	return ticks, stopped
}

func tick(t *testing.T, ticks chan<- time.Time) {
	t.Helper()
	select {
	case ticks <- time.Now():
	case <-time.After(testTimeout):
		t.Fatal("lease did not accept a tick")
	}
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(testTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func TestLeaseLostOwnershipCancelsContext(t *testing.T) {
	for _, cause := range []error{
		taskstore.ErrNotOwner,
		&taskstore.LostRaceError{ID: "a", Owner: "other"},
		taskstore.ErrNotFound,
	} {
		t.Run(cause.Error(), func(t *testing.T) {
			ticks, stopped := manualTicker(t)
			store := &fakeStore{heartbeatErrs: []error{nil, fmt.Errorf("heartbeat: %w", cause)}}
			lease := KeepAlive(context.Background(), store, "a", time.Second, 3)
			defer lease.Stop()

			tick(t, ticks)
			tick(t, ticks)
			waitClosed(t, lease.Context().Done(), "the lease context")
			waitClosed(t, stopped, "the ticker to stop")

			if err := lease.Err(); !errors.Is(err, ErrLeaseLost) || !errors.Is(err, cause) {
				t.Errorf("Err() = %v, want ErrLeaseLost wrapping %v", err, cause)
			}
			if err := context.Cause(lease.Context()); !errors.Is(err, ErrLeaseLost) {
				t.Errorf("context cause = %v, want ErrLeaseLost", err)
			}
		})
	}
}

func TestLeaseToleratesTransientFailures(t *testing.T) {
	ticks, _ := manualTicker(t)
	store := &fakeStore{heartbeatErrs: []error{
		errTransport, errTransport, nil, // a success resets the count
		errTransport, errTransport, errTransport,
	}}
	lease := KeepAlive(context.Background(), store, "a", time.Second, 3)
	defer lease.Stop()

	for range 5 {
		tick(t, ticks)
	}
	// The sixth tick is only accepted if the fifth heartbeat kept the lease.
	tick(t, ticks)
	waitClosed(t, lease.Context().Done(), "the lease context")

	if err := lease.Err(); !errors.Is(err, ErrLeaseLost) || !errors.Is(err, errTransport) {
		t.Errorf("Err() = %v, want ErrLeaseLost wrapping the transport error", err)
	}
	if got := store.count("heartbeat"); got != 6 {
		t.Errorf("heartbeats = %d, want 6", got)
	}
}

func TestLeaseStopIsIdempotent(t *testing.T) {
	ticks, stopped := manualTicker(t)
	store := &fakeStore{}
	lease := KeepAlive(context.Background(), store, "a", time.Second, 3)
	tick(t, ticks)

	lease.Stop()
	lease.Stop()

	waitClosed(t, stopped, "the ticker to stop")
	select {
	case ticks <- time.Now():
		t.Error("a stopped lease accepted a tick")
	default:
	}
	if err := lease.Err(); err != nil {
		t.Errorf("Err() after Stop = %v, want nil", err)
	}
	if lease.Context().Err() == nil {
		t.Error("Stop left the lease context running")
	}
	if got := store.count("heartbeat"); got != 1 {
		t.Errorf("heartbeats = %d, want 1", got)
	}
}

func TestLeaseWithoutHeartbeatSupportStaysAlive(t *testing.T) {
	for _, cause := range []error{taskstore.ErrUnsupported, taskstore.ErrReadOnly} {
		t.Run(cause.Error(), func(t *testing.T) {
			ticks, stopped := manualTicker(t)
			store := &fakeStore{heartbeatErrs: []error{cause}}
			lease := KeepAlive(context.Background(), store, "a", time.Second, 1)
			defer lease.Stop()

			tick(t, ticks)
			waitClosed(t, stopped, "the ticker to stop")
			if err := lease.Context().Err(); err != nil {
				t.Errorf("lease context = %v, want it still running", err)
			}
			if err := lease.Err(); err != nil {
				t.Errorf("Err() = %v, want nil", err)
			}
		})
	}
}

func TestLeaseParentCancelIsNotALoss(t *testing.T) {
	_, stopped := manualTicker(t)
	ctx, cancel := context.WithCancel(context.Background())
	lease := KeepAlive(ctx, &fakeStore{}, "a", time.Second, 3)
	defer lease.Stop()

	cancel()
	waitClosed(t, stopped, "the ticker to stop")
	if lease.Context().Err() == nil {
		t.Error("lease context outlived its parent")
	}
	if err := lease.Err(); err != nil {
		t.Errorf("Err() = %v, want nil", err)
	}
}

func TestLeaseDisabledHeartbeats(t *testing.T) {
	original := newTicker
	t.Cleanup(func() { newTicker = original })
	newTicker = func(time.Duration) (<-chan time.Time, func()) {
		t.Error("a disabled lease started a ticker")
		return nil, func() {}
	}
	lease := KeepAlive(context.Background(), &fakeStore{}, "a", -1, 3)
	if err := lease.Context().Err(); err != nil {
		t.Errorf("lease context = %v, want it running", err)
	}
	lease.Stop()
	if lease.Context().Err() == nil {
		t.Error("Stop left the lease context running")
	}
}
