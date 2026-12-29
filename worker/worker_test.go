package worker

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/andrew-bierman/taskstore"
)

const (
	testTimeout = 5 * time.Second
	testActor   = "worker-1"
)

// call is one mutating or listing call made on a fakeStore.
type call struct {
	method string
	id     string
	close  taskstore.CloseInput
	ctxErr error // the state of the call's context
}

// fakeStore is an in-memory TaskStore covering what this package uses. Any
// other method panics through the nil embedded interface.
type fakeStore struct {
	taskstore.TaskStore

	mu            sync.Mutex
	tasks         []taskstore.Task
	calls         []call
	readyErrs     []error          // returned by successive Ready calls
	heartbeatErrs []error          // returned by successive Heartbeat calls
	claimErrs     map[string]error // returned by every Claim of a task
	onClaim       func()           // called by every Claim that succeeds
	closeErr      error
	releaseErr    error
}

func newFakeStore(ids ...string) *fakeStore {
	s := &fakeStore{claimErrs: make(map[string]error)}
	for _, id := range ids {
		s.tasks = append(s.tasks, taskstore.Task{ID: id, Status: taskstore.StatusOpen})
	}
	return s
}

func (s *fakeStore) record(ctx context.Context, c call) {
	c.ctxErr = ctx.Err()
	s.calls = append(s.calls, c)
}

// setStatus requires s.mu.
func (s *fakeStore) setStatus(id string, status taskstore.Status, assignee string) (taskstore.Task, error) {
	for i := range s.tasks {
		if s.tasks[i].ID == id {
			s.tasks[i].Status = status
			s.tasks[i].Assignee = assignee
			return s.tasks[i], nil
		}
	}
	return taskstore.Task{}, taskstore.ErrNotFound
}

func (s *fakeStore) Capabilities(context.Context) (taskstore.Capabilities, error) {
	return taskstore.Capabilities{Revision: true}, nil
}

func (s *fakeStore) Ready(ctx context.Context, _ taskstore.ListQuery) ([]taskstore.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.record(ctx, call{method: "ready"})
	if err := pop(&s.readyErrs); err != nil {
		return nil, err
	}
	var ready []taskstore.Task
	for _, task := range s.tasks {
		if task.Status == taskstore.StatusOpen {
			ready = append(ready, task)
		}
	}
	return ready, nil
}

func (s *fakeStore) Claim(ctx context.Context, id string) (taskstore.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.record(ctx, call{method: "claim", id: id})
	if err := s.claimErrs[id]; err != nil {
		return taskstore.Task{}, err
	}
	claimed, err := s.setStatus(id, taskstore.StatusInProgress, testActor)
	if err == nil && s.onClaim != nil {
		s.onClaim()
	}
	return claimed, err
}

func (s *fakeStore) Heartbeat(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.record(ctx, call{method: "heartbeat", id: id})
	return pop(&s.heartbeatErrs)
}

func (s *fakeStore) Release(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.record(ctx, call{method: "release", id: id})
	if s.releaseErr != nil {
		return s.releaseErr
	}
	_, err := s.setStatus(id, taskstore.StatusOpen, "")
	return err
}

func (s *fakeStore) Close(ctx context.Context, id string, input taskstore.CloseInput) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.record(ctx, call{method: "close", id: id, close: input})
	if s.closeErr != nil {
		return s.closeErr
	}
	_, err := s.setStatus(id, taskstore.StatusClosed, testActor)
	return err
}

func (s *fakeStore) callsTo(method string) []call {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []call
	for _, c := range s.calls {
		if c.method == method {
			out = append(out, c)
		}
	}
	return out
}

func (s *fakeStore) count(method string) int {
	return len(s.callsTo(method))
}

func pop(errs *[]error) error {
	if len(*errs) == 0 {
		return nil
	}
	err := (*errs)[0]
	*errs = (*errs)[1:]
	return err
}

// revisionStore is a fakeStore that also reports a scripted revision.
type revisionStore struct {
	*fakeStore
	token string
	err   error
}

func (s *revisionStore) Revision(ctx context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.record(ctx, call{method: "revision"})
	return s.token, s.err
}

// running is a Run started in the background by startRun.
type running struct {
	t      *testing.T
	cancel context.CancelFunc
	events chan Event
	result chan error
}

// startRun runs opts with a fast poll and without heartbeats, unless set.
func startRun(t *testing.T, store taskstore.TaskStore, opts Options) *running {
	t.Helper()
	if opts.PollInterval == 0 {
		opts.PollInterval = time.Millisecond
	}
	if opts.HeartbeatInterval == 0 {
		opts.HeartbeatInterval = -1
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{
		t:      t,
		cancel: cancel,
		events: make(chan Event, 1024),
		result: make(chan error, 1),
	}
	opts.OnEvent = func(e Event) {
		select {
		case r.events <- e:
		default: // the test stopped reading
		}
	}
	go func() { r.result <- Run(ctx, store, opts) }()
	t.Cleanup(cancel)
	return r
}

// expect returns the next event, which must have the given kind and task.
func (r *running) expect(kind EventKind, id string) Event {
	r.t.Helper()
	select {
	case e := <-r.events:
		if e.Kind != kind || e.TaskID != id {
			r.t.Fatalf("event = %s %q (%v), want %s %q", e.Kind, e.TaskID, e.Err, kind, id)
		}
		return e
	case <-time.After(testTimeout):
		r.t.Fatalf("timed out waiting for event %s %q", kind, id)
	}
	return Event{}
}

// wait returns the result of Run.
func (r *running) wait() error {
	r.t.Helper()
	select {
	case err := <-r.result:
		return err
	case <-time.After(testTimeout):
		r.t.Fatal("timed out waiting for Run to return")
	}
	return nil
}

// stop cancels Run and checks that it reports the cancellation.
func (r *running) stop() {
	r.t.Helper()
	r.cancel()
	if err := r.wait(); err != context.Canceled {
		r.t.Fatalf("Run = %v, want context.Canceled", err)
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(testTimeout); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

func succeed(context.Context, taskstore.Task) (string, error) { return "done", nil }

func TestClaimNext(t *testing.T) {
	lost := &taskstore.LostRaceError{ID: "a", Owner: "other"}
	tests := []struct {
		name       string
		ids        []string
		claimErrs  map[string]error
		readyErr   error
		wantID     string
		wantErr    error
		wantClaims int
	}{
		{name: "first candidate", ids: []string{"a", "b"}, wantID: "a", wantClaims: 1},
		{name: "after a lost race", ids: []string{"a", "b"}, claimErrs: map[string]error{"a": lost}, wantID: "b", wantClaims: 2},
		{name: "after a deleted task", ids: []string{"a", "b"}, claimErrs: map[string]error{"a": taskstore.ErrNotFound}, wantID: "b", wantClaims: 2},
		{name: "nothing ready", wantErr: ErrNoTask},
		{name: "all lost", ids: []string{"a", "b"}, claimErrs: map[string]error{"a": lost, "b": lost}, wantErr: ErrNoTask, wantClaims: 2},
		{name: "claim failure", ids: []string{"a", "b"}, claimErrs: map[string]error{"a": errTransport}, wantErr: errTransport, wantClaims: 1},
		{name: "ready failure", ids: []string{"a"}, readyErr: errTransport, wantErr: errTransport},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newFakeStore(tt.ids...)
			store.claimErrs = tt.claimErrs
			store.readyErrs = []error{tt.readyErr}
			task, err := ClaimNext(context.Background(), store, taskstore.ListQuery{})
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
			if task.ID != tt.wantID {
				t.Errorf("task = %q, want %q", task.ID, tt.wantID)
			}
			if got := store.count("claim"); got != tt.wantClaims {
				t.Errorf("claims = %d, want %d", got, tt.wantClaims)
			}
		})
	}
}

func TestClaimNextStopsWhenCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	store := newFakeStore("a")
	if _, err := ClaimNext(ctx, store, taskstore.ListQuery{}); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
	if got := store.count("claim"); got != 0 {
		t.Errorf("claims = %d, want 0", got)
	}
}

func TestRunRejectsInvalidArguments(t *testing.T) {
	if err := Run(context.Background(), newFakeStore(), Options{}); !errors.Is(err, taskstore.ErrInvalidConfig) {
		t.Errorf("nil handler: err = %v, want ErrInvalidConfig", err)
	}
	if err := Run(context.Background(), nil, Options{Handler: succeed}); !errors.Is(err, taskstore.ErrInvalidConfig) {
		t.Errorf("nil store: err = %v, want ErrInvalidConfig", err)
	}
}

func TestRunClosesHandledTask(t *testing.T) {
	store := newFakeStore("a")
	r := startRun(t, store, Options{Handler: succeed})
	r.expect(EventClaimed, "a")
	r.expect(EventClosed, "a")
	r.stop()

	closes := store.callsTo("close")
	if len(closes) != 1 {
		t.Fatalf("closes = %d, want 1", len(closes))
	}
	want := taskstore.CloseInput{Reason: "done", IfAssignee: testActor}
	if closes[0].close != want {
		t.Errorf("close input = %+v, want %+v", closes[0].close, want)
	}
	if got := store.count("release"); got != 0 {
		t.Errorf("releases = %d, want 0", got)
	}
}

func TestRunReleasesAndRetriesFailedTask(t *testing.T) {
	store := newFakeStore("a")
	attempts := 0
	r := startRun(t, store, Options{Handler: func(context.Context, taskstore.Task) (string, error) {
		attempts++ // attempts on one task never overlap
		if attempts == 1 {
			return "", errTransport
		}
		return "done", nil
	}})
	r.expect(EventClaimed, "a")
	if e := r.expect(EventReleased, "a"); !errors.Is(e.Err, errTransport) {
		t.Errorf("released err = %v, want the handler error", e.Err)
	}
	r.expect(EventClaimed, "a")
	r.expect(EventClosed, "a")
	r.stop()
}

func TestRunReleasesAfterPanic(t *testing.T) {
	store := newFakeStore("a")
	r := startRun(t, store, Options{
		PollInterval: time.Hour,
		Handler:      func(context.Context, taskstore.Task) (string, error) { panic("boom") },
	})
	r.expect(EventClaimed, "a")
	if e := r.expect(EventReleased, "a"); e.Err == nil || !strings.Contains(e.Err.Error(), "boom") {
		t.Errorf("released err = %v, want the panic value", e.Err)
	}
	r.stop()
	if got := store.count("close"); got != 0 {
		t.Errorf("closes = %d, want 0", got)
	}
}

func TestRunReleasesWithLiveContextOnShutdown(t *testing.T) {
	store := newFakeStore("a", "b")
	r := startRun(t, store, Options{Handler: func(ctx context.Context, _ taskstore.Task) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}})
	r.expect(EventClaimed, "a")
	r.stop() // returns only after the release
	r.expect(EventReleased, "a")

	releases := store.callsTo("release")
	if len(releases) != 1 || releases[0].id != "a" {
		t.Fatalf("releases = %+v, want one of a", releases)
	}
	if releases[0].ctxErr != nil {
		t.Errorf("release context = %v, want it live", releases[0].ctxErr)
	}
	if got := store.count("claim"); got != 1 {
		t.Errorf("claims = %d, want no claim after cancellation", got)
	}
}

func TestRunClosesWorkFinishedDuringShutdown(t *testing.T) {
	store := newFakeStore("a")
	started := make(chan struct{})
	r := startRun(t, store, Options{Handler: func(ctx context.Context, _ taskstore.Task) (string, error) {
		close(started)
		<-ctx.Done()
		return "finished anyway", nil
	}})
	r.expect(EventClaimed, "a")
	// Canceled any earlier, Run would release the task without handling it.
	waitClosed(t, started, "the handler to start")
	r.stop()
	r.expect(EventClosed, "a")
	if closes := store.callsTo("close"); len(closes) != 1 || closes[0].ctxErr != nil {
		t.Errorf("closes = %+v, want one with a live context", closes)
	}
}

func TestRunReleasesTaskClaimedDuringShutdown(t *testing.T) {
	store := newFakeStore()
	r := startRun(t, store, Options{Handler: func(context.Context, taskstore.Task) (string, error) {
		t.Error("the handler ran although Run was already canceled")
		return "done", nil
	}})
	store.mu.Lock()
	store.onClaim = r.cancel // the claim is won just as Run shuts down
	store.tasks = append(store.tasks, taskstore.Task{ID: "a", Status: taskstore.StatusOpen})
	store.mu.Unlock()

	if err := r.wait(); err != context.Canceled {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	r.expect(EventClaimed, "a")
	if e := r.expect(EventReleased, "a"); !errors.Is(e.Err, context.Canceled) {
		t.Errorf("released err = %v, want context.Canceled", e.Err)
	}
	releases := store.callsTo("release")
	if len(releases) != 1 || releases[0].ctxErr != nil {
		t.Errorf("releases = %+v, want one with a live context", releases)
	}
	if got := store.count("close"); got != 0 {
		t.Errorf("closes = %d, want 0", got)
	}
}

func TestRunLeavesLostTaskAlone(t *testing.T) {
	ticks, _ := manualTicker(t)
	store := newFakeStore("a")
	store.heartbeatErrs = []error{taskstore.ErrNotOwner}
	cause := make(chan error, 1)
	r := startRun(t, store, Options{
		HeartbeatInterval: time.Second,
		Handler: func(ctx context.Context, _ taskstore.Task) (string, error) {
			<-ctx.Done()
			cause <- context.Cause(ctx)
			return "done", nil // even a success must not close a lost task
		},
	})
	r.expect(EventClaimed, "a")
	tick(t, ticks)
	if e := r.expect(EventLost, "a"); !errors.Is(e.Err, ErrLeaseLost) || !errors.Is(e.Err, taskstore.ErrNotOwner) {
		t.Errorf("lost err = %v, want ErrLeaseLost wrapping ErrNotOwner", e.Err)
	}
	r.stop()

	if err := <-cause; !errors.Is(err, ErrLeaseLost) {
		t.Errorf("handler context cause = %v, want ErrLeaseLost", err)
	}
	if closes, releases := store.count("close"), store.count("release"); closes != 0 || releases != 0 {
		t.Errorf("closes = %d, releases = %d, want none", closes, releases)
	}
}

func TestRunHeartbeatsWhileShuttingDown(t *testing.T) {
	ticks, _ := manualTicker(t)
	store := newFakeStore("a")
	started := make(chan struct{})
	stopping := make(chan struct{})
	finish := make(chan struct{})
	r := startRun(t, store, Options{
		HeartbeatInterval: time.Second,
		Handler: func(ctx context.Context, _ taskstore.Task) (string, error) {
			close(started)
			<-ctx.Done()
			close(stopping)
			<-finish
			return "done", nil
		},
	})
	r.expect(EventClaimed, "a")
	// Canceled any earlier, Run would release the task without handling it.
	waitClosed(t, started, "the handler to start")
	r.cancel()
	waitClosed(t, stopping, "the handler to see the cancellation")
	tick(t, ticks)
	eventually(t, "a heartbeat", func() bool { return store.count("heartbeat") == 1 })
	close(finish)
	r.expect(EventClosed, "a")
	r.stop()
}

func TestRunSettlesFailedClose(t *testing.T) {
	tests := []struct {
		name         string
		closeErr     error
		releaseErr   error
		wantKind     EventKind
		wantReleases int
	}{
		{name: "lost race", closeErr: taskstore.ErrLostRace, wantKind: EventLost},
		{name: "store failure", closeErr: errTransport, wantKind: EventReleased, wantReleases: 1},
		{name: "already closed", closeErr: errTransport, releaseErr: taskstore.ErrNotOwner, wantKind: EventLost, wantReleases: 1},
		{name: "release failure", closeErr: errTransport, releaseErr: taskstore.ErrFrozen, wantKind: EventError, wantReleases: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newFakeStore("a")
			store.closeErr = tt.closeErr
			store.releaseErr = tt.releaseErr
			r := startRun(t, store, Options{PollInterval: time.Hour, Handler: succeed})
			r.expect(EventClaimed, "a")
			if e := r.expect(tt.wantKind, "a"); !errors.Is(e.Err, tt.closeErr) {
				t.Errorf("event err = %v, want %v", e.Err, tt.closeErr)
			}
			r.stop()
			if got := store.count("release"); got != tt.wantReleases {
				t.Errorf("releases = %d, want %d", got, tt.wantReleases)
			}
		})
	}
}

func TestRunBoundsConcurrency(t *testing.T) {
	const limit = 2
	store := newFakeStore("a", "b", "c", "d", "e")
	var mu sync.Mutex
	active, peak := 0, 0
	started := make(chan struct{}, 5)
	proceed := make(chan struct{})
	r := startRun(t, store, Options{
		Concurrency: limit,
		Handler: func(context.Context, taskstore.Task) (string, error) {
			mu.Lock()
			active++
			peak = max(peak, active)
			mu.Unlock()
			started <- struct{}{}
			<-proceed
			mu.Lock()
			active--
			mu.Unlock()
			return "done", nil
		},
	})
	// Both slots fill while every handler blocks, so they do run in parallel.
	for range limit {
		select {
		case <-started:
		case <-time.After(testTimeout):
			t.Fatal("timed out waiting for the handlers to start")
		}
	}
	if got := store.count("claim"); got != limit {
		t.Errorf("claims while full = %d, want %d", got, limit)
	}
	close(proceed)
	eventually(t, "all tasks to close", func() bool { return store.count("close") == 5 })
	r.stop()
	if peak != limit {
		t.Errorf("peak concurrency = %d, want %d", peak, limit)
	}
}

func TestRunSkipsReadyWhileRevisionIsUnchanged(t *testing.T) {
	store := &revisionStore{fakeStore: newFakeStore(), token: "r1"}
	proceed := make(chan struct{})
	r := startRun(t, store, Options{
		RescanInterval: -1,
		Handler: func(context.Context, taskstore.Task) (string, error) {
			<-proceed // keep the only slot busy, so nothing else is listed
			return "done", nil
		},
	})
	eventually(t, "several polls", func() bool { return store.count("revision") >= 5 })
	if got := store.count("ready"); got != 1 {
		t.Errorf("Ready calls at an unchanged revision = %d, want 1", got)
	}

	store.mu.Lock()
	store.token = "r2"
	store.tasks = append(store.tasks, taskstore.Task{ID: "a", Status: taskstore.StatusOpen})
	store.mu.Unlock()
	r.expect(EventClaimed, "a")
	if got := store.count("ready"); got != 2 {
		t.Errorf("Ready calls after the revision changed = %d, want 2", got)
	}
	close(proceed)
	r.expect(EventClosed, "a")
	r.stop()
}

func TestRunRescansAtUnchangedRevision(t *testing.T) {
	store := &revisionStore{fakeStore: newFakeStore(), token: "r1"}
	r := startRun(t, store, Options{Handler: succeed, RescanInterval: time.Millisecond})
	eventually(t, "a rescan", func() bool { return store.count("ready") >= 3 })
	r.stop()
}

func TestRunListsWhenRevisionFails(t *testing.T) {
	store := &revisionStore{fakeStore: newFakeStore(), err: taskstore.ErrUnsupported}
	r := startRun(t, store, Options{Handler: succeed, RescanInterval: -1})
	eventually(t, "repeated listing", func() bool { return store.count("ready") >= 3 })
	r.stop()
}

func TestRunRetriesFailedTaskAtUnchangedRevision(t *testing.T) {
	store := &revisionStore{fakeStore: newFakeStore("a"), token: "r1"}
	attempts := 0
	r := startRun(t, store, Options{
		RescanInterval: -1,
		Handler: func(context.Context, taskstore.Task) (string, error) {
			attempts++
			if attempts == 1 {
				return "", errTransport
			}
			return "done", nil
		},
	})
	r.expect(EventClaimed, "a")
	r.expect(EventReleased, "a")
	r.expect(EventClaimed, "a")
	r.expect(EventClosed, "a")
	r.stop()
}

func TestRunRetriesAfterStoreFailure(t *testing.T) {
	store := newFakeStore("a")
	store.readyErrs = []error{errTransport}
	r := startRun(t, store, Options{Handler: succeed})
	if e := r.expect(EventError, ""); !errors.Is(e.Err, errTransport) {
		t.Errorf("error event = %v, want the Ready error", e.Err)
	}
	r.expect(EventClaimed, "a")
	r.expect(EventClosed, "a")
	r.stop()
}

func TestRunWorksPastUnclaimableTasks(t *testing.T) {
	store := newFakeStore("bad-1", "bad-2", "good")
	store.claimErrs["bad-1"] = errTransport
	store.claimErrs["bad-2"] = taskstore.ErrUnsupported // one task's problem, not the store's
	r := startRun(t, store, Options{PollInterval: 10 * time.Millisecond, Handler: succeed})
	eventually(t, "the good task to close", func() bool { return store.count("close") == 1 })
	r.stop()
	if e := <-r.events; e.Kind != EventError || e.TaskID != "bad-1" {
		t.Errorf("first event = %s %q, want error %q", e.Kind, e.TaskID, "bad-1")
	}
}

func TestRunStopsOnPermanentErrors(t *testing.T) {
	t.Run("read-only store", func(t *testing.T) {
		store := newFakeStore("a")
		store.claimErrs["a"] = taskstore.ErrReadOnly
		r := startRun(t, store, Options{Handler: succeed})
		if err := r.wait(); !errors.Is(err, taskstore.ErrReadOnly) {
			t.Errorf("Run = %v, want ErrReadOnly", err)
		}
	})
	t.Run("unsupported query", func(t *testing.T) {
		store := newFakeStore("a")
		store.readyErrs = []error{taskstore.ErrUnsupported}
		r := startRun(t, store, Options{Handler: succeed})
		if err := r.wait(); !errors.Is(err, taskstore.ErrUnsupported) {
			t.Errorf("Run = %v, want ErrUnsupported", err)
		}
	})
}

func TestEligibleSkipsHeldAndCoolingTasks(t *testing.T) {
	now := time.Now()
	r := &runner{
		inFlight: map[string]struct{}{"held": {}},
		retries: map[string]retry{
			"cooling": {at: now.Add(time.Minute), delay: time.Minute},
			"due":     {at: now, delay: time.Minute},
			"stale":   {at: now.Add(-time.Hour), delay: time.Minute},
		},
	}
	var got []string
	for _, task := range r.eligible([]taskstore.Task{{ID: "held"}, {ID: "cooling"}, {ID: "due"}, {ID: "stale"}, {ID: "new"}}, now) {
		got = append(got, task.ID)
	}
	if want := []string{"due", "stale", "new"}; !slices.Equal(got, want) {
		t.Errorf("eligible = %v, want %v", got, want)
	}
	if _, ok := r.retries["stale"]; ok {
		t.Error("a retry long past was not forgotten")
	}
	if _, ok := r.retries["due"]; !ok {
		t.Error("a retry just due was forgotten, which would reset its delay")
	}
}

func TestNextRetryDelay(t *testing.T) {
	tests := []struct{ previous, poll, want time.Duration }{
		{0, 5 * time.Second, 10 * time.Second},
		{10 * time.Second, 5 * time.Second, 20 * time.Second},
		{4 * time.Minute, 5 * time.Second, maxRetryDelay},
		{maxRetryDelay, 5 * time.Second, maxRetryDelay},
		{0, time.Hour, 2 * time.Hour},
		{2 * time.Hour, time.Hour, 2 * time.Hour},
	}
	for _, tt := range tests {
		if got := nextRetryDelay(tt.previous, tt.poll); got != tt.want {
			t.Errorf("nextRetryDelay(%v, %v) = %v, want %v", tt.previous, tt.poll, got, tt.want)
		}
	}
}
