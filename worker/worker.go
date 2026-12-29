package worker

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/andrew-bierman/taskstore"
)

const (
	defaultPollInterval      = 5 * time.Second
	defaultHeartbeatInterval = 30 * time.Second
	defaultReleaseTimeout    = 5 * time.Second
	defaultRescanInterval    = time.Minute

	// maxRetryDelay caps how long Run leaves a repeatedly failing task alone.
	maxRetryDelay = 5 * time.Minute
)

// ErrNoTask indicates that no ready task could be claimed: none was ready, or
// other workers won every candidate.
var ErrNoTask = errors.New("no claimable task")

// ClaimNext claims the first task it can win among those store.Ready returns
// for query, in order. Candidates that were claimed or deleted by someone else
// in the meantime are skipped. It returns [ErrNoTask] when nothing was won, and
// stops at the first error of any other kind.
//
// query.Limit bounds the candidates considered, so a small limit makes a
// contended queue more likely to end in ErrNoTask.
func ClaimNext(ctx context.Context, store taskstore.TaskStore, query taskstore.ListQuery) (taskstore.Task, error) {
	candidates, err := store.Ready(ctx, query)
	if err != nil {
		return taskstore.Task{}, fmt.Errorf("list ready tasks: %w", err)
	}
	task, _, err := claimFirst(ctx, store, candidates)
	return task, err
}

// claimFirst claims the first winnable candidate. When a claim fails for a
// reason other than a lost race, failedID names the task it failed on.
func claimFirst(ctx context.Context, store taskstore.TaskStore, candidates []taskstore.Task) (task taskstore.Task, failedID string, err error) {
	for _, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return taskstore.Task{}, "", err
		}
		claimed, err := store.Claim(ctx, candidate.ID)
		switch {
		case err == nil:
			return claimed, "", nil
		case errors.Is(err, taskstore.ErrLostRace), errors.Is(err, taskstore.ErrNotFound):
			continue
		default:
			return taskstore.Task{}, candidate.ID, fmt.Errorf("claim %s: %w", candidate.ID, err)
		}
	}
	return taskstore.Task{}, "", ErrNoTask
}

// Handler works on one claimed task. A nil error closes the task with
// closeReason; an error or a panic releases it for another attempt.
//
// ctx is canceled when the context given to [Run] is, and when ownership of the
// task is lost, in which case [context.Cause] matches [ErrLeaseLost]. A handler
// should return promptly then: another worker may already hold the task.
type Handler func(ctx context.Context, task taskstore.Task) (closeReason string, err error)

// Options configures [Run]. Only Handler is required.
type Options struct {
	// Query filters the ready tasks to work on.
	Query taskstore.ListQuery
	// Handler is called once for every claimed task.
	Handler Handler
	// Concurrency is the maximum number of tasks held at once. Values below 1 mean 1.
	Concurrency int
	// PollInterval is the wait before looking for work again when there was
	// none, or when the store failed. Zero or less means 5s.
	PollInterval time.Duration
	// HeartbeatInterval is the time between heartbeats on a held task. Zero
	// means 30s and a negative value disables heartbeats. On a leased backend
	// keep it well below the lease: a board lease of 30s, the shortest
	// allowed, needs about 10s.
	HeartbeatInterval time.Duration
	// MaxHeartbeatFailures is how many heartbeats in a row may fail, for
	// reasons other than lost ownership, before the task counts as lost.
	// Values below 1 mean 3.
	MaxHeartbeatFailures int
	// ReleaseTimeout bounds each Release, and how long a Close may still take
	// once the context given to Run is done. Zero or less means 5s.
	ReleaseTimeout time.Duration
	// RescanInterval is how often an idle Run lists ready tasks even though the
	// store's revision has not changed. It finds tasks that became ready
	// through the passage of time alone, such as deferred ones. Zero means 1m
	// and a negative value disables it. It has no effect on stores without
	// revision support, which are listed on every poll.
	RescanInterval time.Duration
	// OnEvent, when set, observes what Run does, for logging or metrics. Calls
	// never overlap, and a slow OnEvent delays the workers.
	OnEvent func(Event)
}

// EventKind identifies what an [Event] reports.
type EventKind string

const (
	// EventClaimed reports a task claimed and about to be handled.
	EventClaimed EventKind = "claimed"
	// EventClosed reports a task handled and closed.
	EventClosed EventKind = "closed"
	// EventReleased reports a task given back. Err says why.
	EventReleased EventKind = "released"
	// EventLost reports a task that is no longer held, and was neither closed
	// nor released. Err says how that was found out.
	EventLost EventKind = "lost"
	// EventError reports a store operation that failed. TaskID is empty when it
	// concerned no particular task.
	EventError EventKind = "error"
)

// Event describes one step taken by [Run].
type Event struct {
	// Kind is what happened.
	Kind EventKind
	// TaskID is the task concerned, if any.
	TaskID string
	// Err is the related error, if any.
	Err error
}

// Run claims ready tasks and passes them to opts.Handler until ctx is done. It
// then stops claiming, waits for the handlers in progress, and returns
// ctx.Err().
//
// A held task is kept alive with heartbeats, closed when its handler succeeds,
// and released when the handler fails or panics. A task whose ownership was
// lost is left alone. A task that failed is not claimed again by this Run until
// a delay has passed, which grows with every further failure.
//
// Failures of the store are reported to opts.OnEvent and retried. Run returns
// early only for errors that retrying cannot fix: one matching
// [taskstore.ErrInvalidConfig] for invalid arguments, [taskstore.ErrReadOnly]
// when the store refuses claims, and [taskstore.ErrUnsupported] when it cannot
// answer opts.Query.
func Run(ctx context.Context, store taskstore.TaskStore, opts Options) error {
	if store == nil {
		return fmt.Errorf("%w: worker store is required", taskstore.ErrInvalidConfig)
	}
	if opts.Handler == nil {
		return fmt.Errorf("%w: worker handler is required", taskstore.ErrInvalidConfig)
	}
	r := &runner{
		store:    store,
		opts:     opts.withDefaults(),
		inFlight: make(map[string]struct{}),
		retries:  make(map[string]retry),
	}
	r.revisioner = findRevisioner(ctx, store)

	var wg sync.WaitGroup
	defer wg.Wait()
	slots := make(chan struct{}, r.opts.Concurrency)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case slots <- struct{}{}:
		}
		task, err := r.next(ctx)
		if err == nil {
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-slots }()
				r.process(ctx, task)
			}()
			continue
		}
		<-slots
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !errors.Is(err, ErrNoTask) {
			return err
		}
		sleep(ctx, r.opts.PollInterval)
	}
}

func (o Options) withDefaults() Options {
	if o.Concurrency < 1 {
		o.Concurrency = 1
	}
	if o.PollInterval <= 0 {
		o.PollInterval = defaultPollInterval
	}
	if o.HeartbeatInterval == 0 {
		o.HeartbeatInterval = defaultHeartbeatInterval
	}
	if o.MaxHeartbeatFailures < 1 {
		o.MaxHeartbeatFailures = defaultMaxHeartbeatFailures
	}
	if o.ReleaseTimeout <= 0 {
		o.ReleaseTimeout = defaultReleaseTimeout
	}
	if o.RescanInterval == 0 {
		o.RescanInterval = defaultRescanInterval
	}
	return o
}

// findRevisioner returns store as a Revisioner if it can report revisions.
func findRevisioner(ctx context.Context, store taskstore.TaskStore) taskstore.Revisioner {
	revisioner, ok := store.(taskstore.Revisioner)
	if !ok {
		return nil
	}
	caps, err := store.Capabilities(ctx)
	if err != nil || !caps.Revision {
		return nil
	}
	return revisioner
}

// retry records when a failed task may be claimed again.
type retry struct {
	at    time.Time
	delay time.Duration
}

type runner struct {
	store      taskstore.TaskStore
	opts       Options
	revisioner taskstore.Revisioner // nil when the store reports no revisions

	// idleToken is the revision at which nothing was claimable, as listed at
	// idleSince. Only the claiming loop uses them.
	idleToken string
	idleSince time.Time

	mu       sync.Mutex // guards inFlight and retries
	inFlight map[string]struct{}
	retries  map[string]retry

	eventMu sync.Mutex // serializes OnEvent
}

// next claims a task and marks it in flight. It returns ErrNoTask when there is
// none to be had for now, including after a failure worth retrying, which it
// reports as an event. Any other error is permanent.
func (r *runner) next(ctx context.Context) (taskstore.Task, error) {
	// Read before listing, so that a change made meanwhile is noticed.
	token := r.revision(ctx)
	now := time.Now()
	if token != "" && token == r.idleToken {
		if r.opts.RescanInterval < 0 || now.Sub(r.idleSince) < r.opts.RescanInterval {
			return taskstore.Task{}, ErrNoTask
		}
	}
	r.idleToken = ""

	ready, err := r.store.Ready(ctx, r.opts.Query)
	if err != nil {
		err = fmt.Errorf("list ready tasks: %w", err)
		if errors.Is(err, taskstore.ErrUnsupported) {
			return taskstore.Task{}, err
		}
		r.reportError(ctx, "", err)
		return taskstore.Task{}, ErrNoTask
	}

	candidates := r.eligible(ready, now)
	task, failedID, err := claimFirst(ctx, r.store, candidates)
	switch {
	case err == nil:
		r.mu.Lock()
		r.inFlight[task.ID] = struct{}{}
		r.mu.Unlock()
		return task, nil
	case errors.Is(err, ErrNoTask):
		// A candidate held back here becomes claimable without a new revision.
		if len(candidates) == len(ready) {
			r.idleToken, r.idleSince = token, now
		}
		return taskstore.Task{}, ErrNoTask
	case errors.Is(err, taskstore.ErrReadOnly):
		return taskstore.Task{}, err
	default:
		// Hold the task back, or it would keep the ones behind it waiting.
		if failedID != "" {
			r.finish(failedID, false)
		}
		r.reportError(ctx, failedID, err)
		return taskstore.Task{}, ErrNoTask
	}
}

// revision returns the store's revision token, or "" when it is not known.
func (r *runner) revision(ctx context.Context) string {
	if r.revisioner == nil {
		return ""
	}
	token, err := r.revisioner.Revision(ctx)
	if err != nil {
		return ""
	}
	return token
}

// eligible drops the tasks this Run already holds, which some adapters let the
// same actor claim twice, and those waiting out a retry delay.
func (r *runner) eligible(ready []taskstore.Task, now time.Time) []taskstore.Task {
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, failed := range r.retries {
		if now.After(failed.at.Add(failed.delay)) {
			delete(r.retries, id) // long past its retry time: start over
		}
	}
	candidates := make([]taskstore.Task, 0, len(ready))
	for _, task := range ready {
		if _, held := r.inFlight[task.ID]; held {
			continue
		}
		if failed, ok := r.retries[task.ID]; ok && now.Before(failed.at) {
			continue
		}
		candidates = append(candidates, task)
	}
	return candidates
}

// finish forgets a task this Run no longer works on and, unless it is done,
// schedules when it may be claimed again.
func (r *runner) finish(id string, done bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.inFlight, id)
	if done {
		delete(r.retries, id)
		return
	}
	delay := nextRetryDelay(r.retries[id].delay, r.opts.PollInterval)
	r.retries[id] = retry{at: time.Now().Add(delay), delay: delay}
}

// nextRetryDelay doubles the previous delay up to maxRetryDelay. The first
// delay, for previous == 0, spans two polls so that the next one skips the task.
func nextRetryDelay(previous, pollInterval time.Duration) time.Duration {
	first := 2 * pollInterval
	if previous == 0 {
		return first
	}
	return min(2*previous, max(first, maxRetryDelay))
}

// process handles one claimed task and settles it.
func (r *runner) process(ctx context.Context, task taskstore.Task) {
	done := false
	defer func() { r.finish(task.ID, done) }()

	r.emit(Event{Kind: EventClaimed, TaskID: task.ID})
	if ctx.Err() != nil {
		r.release(ctx, task.ID, context.Cause(ctx))
		return
	}

	reason, err, lost := r.handle(ctx, task)
	if lost != nil {
		r.emit(Event{Kind: EventLost, TaskID: task.ID, Err: errors.Join(lost, err)})
		return
	}
	if err == nil {
		err = r.close(ctx, task, reason)
		if err == nil {
			done = true
			r.emit(Event{Kind: EventClosed, TaskID: task.ID})
			return
		}
		err = fmt.Errorf("close %s: %w", task.ID, err)
		if isOwnershipLost(err) {
			r.emit(Event{Kind: EventLost, TaskID: task.ID, Err: err})
			return
		}
	}
	r.release(ctx, task.ID, err)
}

// handle calls the handler while keeping the task alive. lost is non-nil when
// ownership went away in the meantime.
func (r *runner) handle(ctx context.Context, task taskstore.Task) (reason string, err, lost error) {
	// Heartbeats outlive ctx: a handler winding down still holds the task.
	lease := KeepAlive(context.WithoutCancel(ctx), r.store, task.ID, r.opts.HeartbeatInterval, r.opts.MaxHeartbeatFailures)
	defer lease.Stop()

	handlerCtx, cancel := context.WithCancelCause(lease.Context())
	defer cancel(nil)
	unlink := context.AfterFunc(ctx, func() { cancel(context.Cause(ctx)) })
	defer unlink()

	reason, err = callHandler(handlerCtx, r.opts.Handler, task)
	lease.Stop()
	return reason, err, lease.Err()
}

// callHandler converts a panic into an error, so that one bad task is released
// instead of taking down the process with every other claim still held.
func callHandler(ctx context.Context, handler Handler, task taskstore.Task) (reason string, err error) {
	defer func() {
		if v := recover(); v != nil {
			reason, err = "", fmt.Errorf("handler panic: %v\n%s", v, debug.Stack())
		}
	}()
	return handler(ctx, task)
}

func (r *runner) close(ctx context.Context, task taskstore.Task, reason string) error {
	closeCtx, cancel := graceContext(ctx, r.opts.ReleaseTimeout)
	defer cancel()
	// Guard with the claimed assignee, so a stale worker never closes another
	// worker's task. It is empty on adapters like tk, which leave it blank.
	return r.store.Close(closeCtx, task.ID, taskstore.CloseInput{
		Reason:     reason,
		IfAssignee: task.Assignee,
	})
}

// release gives a task back because of cause.
func (r *runner) release(ctx context.Context, id string, cause error) {
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.opts.ReleaseTimeout)
	defer cancel()
	err := r.store.Release(releaseCtx, id)
	if err == nil {
		r.emit(Event{Kind: EventReleased, TaskID: id, Err: cause})
		return
	}
	kind := EventError
	if isOwnershipLost(err) {
		kind = EventLost
	}
	r.emit(Event{Kind: kind, TaskID: id, Err: errors.Join(cause, fmt.Errorf("release %s: %w", id, err))})
}

// reportError emits an error event, unless err only reflects that ctx is done.
func (r *runner) reportError(ctx context.Context, id string, err error) {
	if ctx.Err() == nil {
		r.emit(Event{Kind: EventError, TaskID: id, Err: err})
	}
}

func (r *runner) emit(event Event) {
	if r.opts.OnEvent == nil {
		return
	}
	r.eventMu.Lock()
	defer r.eventMu.Unlock()
	r.opts.OnEvent(event)
}

// graceContext returns a context that ends grace after ctx does, rather than
// with it, so finished work can still be recorded during shutdown.
func graceContext(ctx context.Context, grace time.Duration) (context.Context, context.CancelFunc) {
	graceCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	unlink := context.AfterFunc(ctx, func() {
		sleep(graceCtx, grace)
		cancel()
	})
	return graceCtx, func() {
		unlink()
		cancel()
	}
}

// sleep waits for d or until ctx is done.
func sleep(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
