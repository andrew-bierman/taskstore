package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/andrew-bierman/taskstore"
)

const defaultMaxHeartbeatFailures = 3

// ErrLeaseLost indicates a [Lease] ended because the task is no longer known to
// be held. It wraps the heartbeat error that ended it, so both match with
// [errors.Is].
var ErrLeaseLost = errors.New("task lease lost")

// newTicker is a seam for tests, which drive ticks through their own channel.
var newTicker = func(d time.Duration) (ticks <-chan time.Time, stop func()) {
	t := time.NewTicker(d)
	return t.C, t.Stop
}

// Lease keeps one claimed task alive with periodic heartbeats until it is
// stopped or ownership is lost. Create one with [KeepAlive].
type Lease struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	done   chan struct{}

	mu  sync.Mutex
	err error
}

// KeepAlive calls store.Heartbeat for the already claimed task id every
// interval, starting one interval from now, until the lease is stopped, ctx is
// done, or ownership is lost.
//
// A heartbeat error matching [taskstore.ErrNotOwner], [taskstore.ErrLostRace],
// or [taskstore.ErrNotFound] loses the lease at once. An error matching
// [taskstore.ErrUnsupported] or [taskstore.ErrReadOnly] stops the heartbeats
// and leaves the lease intact. Any other error is tolerated until maxFailures
// of them occur in a row; a value below 1 means 3.
//
// Choose an interval well below the backend's lease duration, so that a failed
// heartbeat can be retried before the lease expires. An interval of zero or
// less sends no heartbeats. KeepAlive sets no deadline of its own on a
// heartbeat: the adapter's configured timeout bounds each call.
//
// Callers must call Stop when done, before closing or releasing the task.
func KeepAlive(ctx context.Context, store taskstore.TaskStore, id string, interval time.Duration, maxFailures int) *Lease {
	leaseCtx, cancel := context.WithCancelCause(ctx)
	l := &Lease{ctx: leaseCtx, cancel: cancel, done: make(chan struct{})}
	if interval <= 0 {
		close(l.done)
		return l
	}
	if maxFailures < 1 {
		maxFailures = defaultMaxHeartbeatFailures
	}
	ticks, stopTicks := newTicker(interval)
	go func() {
		defer close(l.done)
		defer stopTicks()
		l.beat(store, id, ticks, maxFailures)
	}()
	return l
}

func (l *Lease) beat(store taskstore.TaskStore, id string, ticks <-chan time.Time, maxFailures int) {
	failures := 0
	for {
		select {
		case <-l.ctx.Done():
			return
		case <-ticks:
		}
		err := store.Heartbeat(l.ctx, id)
		switch {
		case err == nil:
			failures = 0
		case isOwnershipLost(err):
			l.lose(err)
			return
		case l.ctx.Err() != nil:
			// Stopped mid-call: the error is the cancellation, not a failure.
			return
		case errors.Is(err, taskstore.ErrUnsupported), errors.Is(err, taskstore.ErrReadOnly):
			return
		default:
			failures++
			if failures >= maxFailures {
				l.lose(fmt.Errorf("%d consecutive heartbeat failures: %w", failures, err))
				return
			}
		}
	}
}

func (l *Lease) lose(cause error) {
	err := fmt.Errorf("%w: %w", ErrLeaseLost, cause)
	l.mu.Lock()
	l.err = err
	l.mu.Unlock()
	l.cancel(err)
}

// Context returns a context derived from the one given to [KeepAlive]. It is
// also canceled when the lease is stopped or lost; after a loss,
// [context.Cause] reports an error matching [ErrLeaseLost].
func (l *Lease) Context() context.Context {
	return l.ctx
}

// Err returns an error matching [ErrLeaseLost] once ownership was lost, and nil
// otherwise. Stopping a lease or canceling its parent context is not a loss.
func (l *Lease) Err() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
}

// Stop ends the heartbeats, cancels Context, and waits for a heartbeat in
// progress to return, after which Err is final. It does not release the task.
// Stop may be called repeatedly and concurrently.
func (l *Lease) Stop() {
	l.cancel(nil)
	<-l.done
}

// isOwnershipLost reports whether err says the task is not, or no longer, held
// by this worker.
func isOwnershipLost(err error) bool {
	return errors.Is(err, taskstore.ErrNotOwner) ||
		errors.Is(err, taskstore.ErrLostRace) ||
		errors.Is(err, taskstore.ErrNotFound)
}
