// Package memstore provides an in-memory [taskstore.TaskStore] for unit tests,
// demos, and prototypes that should not depend on a tracker CLI or server.
//
// A [Store] lives as long as the process and is safe for concurrent use. Use
// [Store.As] to act on the same tasks as another actor, for example to test how
// a worker behaves when it loses a claim:
//
//	store := memstore.New(memstore.WithActor("worker-1"))
//	rival := store.As("worker-2")
//
// Optional features can be turned off with [WithCapabilities] to exercise a
// caller's [taskstore.ErrUnsupported] fallbacks.
//
// The store is constructed directly and is not an adapter kind accepted by
// [taskstore.Open].
package memstore

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/andrew-bierman/taskstore"
)

const (
	// DefaultActor is the actor used when [WithActor] is not given.
	DefaultActor = "memstore"
	// DefaultIDPrefix is the task ID prefix used when [WithIDPrefix] is not given.
	DefaultIDPrefix = "mem-"

	// defaultPriority is assigned when CreateInput.Priority is nil.
	defaultPriority = 2
)

var (
	_ taskstore.TaskStore  = (*Store)(nil)
	_ taskstore.Revisioner = (*Store)(nil)
)

// Store is an in-memory [taskstore.TaskStore] bound to one actor. Stores
// derived from each other with [Store.As] and [Store.ReadOnly] share the same
// tasks. Create one with [New]; the zero value is not usable.
type Store struct {
	shared   *state
	actor    string
	readOnly bool
}

// state is the data behind every Store derived from one New call. clock,
// idPrefix, and caps are fixed once New returns; mu guards the rest.
type state struct {
	clock    func() time.Time
	idPrefix string
	caps     taskstore.Capabilities

	mu       sync.Mutex
	records  []*record // in creation order
	byID     map[string]*record
	revision uint64
}

// record is a stored task. task.BlockedBy and task.Comments are left empty:
// snapshot and list fill them in from needs and comments.
type record struct {
	task     taskstore.Task
	needs    []string
	comments []taskstore.Comment
}

// Option configures a [Store] created by [New].
type Option func(*Store)

// WithActor sets the actor that claims, releases, and comments on tasks.
// A blank actor makes Claim, Release, and Heartbeat fail with
// [taskstore.ErrInvalidConfig].
func WithActor(actor string) Option {
	return func(s *Store) { s.actor = strings.TrimSpace(actor) }
}

// WithClock replaces [time.Now] as the source of timestamps and of the current
// time that Ready compares DeferUntil with. The store serializes calls to now,
// which must not call back into the store. A nil now is ignored.
func WithClock(now func() time.Time) Option {
	return func(s *Store) {
		if now != nil {
			s.shared.clock = now
		}
	}
}

// WithIDPrefix sets the text placed before the sequence number in task IDs, so
// WithIDPrefix("demo-") yields demo-1, demo-2, and so on.
func WithIDPrefix(prefix string) Option {
	return func(s *Store) { s.shared.idPrefix = prefix }
}

// WithCapabilities replaces the reported capabilities; start from
// [DefaultCapabilities] to turn off individual features. Operations behind a
// disabled RenameTask, Metadata, MutableLabels, Dependencies, ListComments, or
// Revision fail with [taskstore.ErrUnsupported]. The other fields are reported
// as given and change nothing: in particular, Claim is always atomic.
func WithCapabilities(caps taskstore.Capabilities) Option {
	return func(s *Store) { s.shared.caps = caps }
}

// WithReadOnly makes every mutation fail with [taskstore.ErrReadOnly]. Such a
// store stays empty; use [Store.ReadOnly] for a read-only view of a store that
// already has tasks.
func WithReadOnly() Option {
	return func(s *Store) { s.readOnly = true }
}

// DefaultCapabilities returns the capabilities of a Store created without
// [WithCapabilities].
func DefaultCapabilities() taskstore.Capabilities {
	return taskstore.Capabilities{
		RenameTask:    true,
		AtomicClaim:   true,
		Metadata:      true,
		MutableLabels: true,
		Dependencies:  true,
		ListComments:  true,
		BulkComments:  true,
		Revision:      true,
	}
}

// New returns an empty Store.
func New(opts ...Option) *Store {
	s := &Store{
		actor: DefaultActor,
		shared: &state{
			clock:    time.Now,
			idPrefix: DefaultIDPrefix,
			caps:     DefaultCapabilities(),
			byID:     make(map[string]*record),
		},
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// As returns a view of the same tasks that acts as actor. Claims are held by
// actor name, so views sharing a name share their claims.
func (s *Store) As(actor string) taskstore.TaskStore {
	view := *s
	view.actor = strings.TrimSpace(actor)
	return &view
}

// ReadOnly returns a view of the same tasks whose mutations fail with
// [taskstore.ErrReadOnly].
func (s *Store) ReadOnly() taskstore.TaskStore {
	view := *s
	view.readOnly = true
	return &view
}

// Capabilities reports the configured feature set.
func (s *Store) Capabilities(ctx context.Context) (taskstore.Capabilities, error) {
	if err := ctx.Err(); err != nil {
		return taskstore.Capabilities{}, err
	}
	return s.shared.caps, nil
}

// Revision returns a token that changes after every mutation that changed a task.
func (s *Store) Revision(ctx context.Context) (string, error) {
	if !s.shared.caps.Revision {
		return "", unsupported("Revision")
	}
	var token string
	err := s.read(ctx, func(st *state) error {
		token = strconv.FormatUint(st.revision, 10)
		return nil
	})
	return token, err
}

// List returns tasks matching query in creation order.
func (s *Store) List(ctx context.Context, query taskstore.ListQuery) ([]taskstore.Task, error) {
	return s.list(ctx, query, false)
}

// Ready returns open tasks matching query, in creation order, whose blockers
// are all closed and whose DeferUntil has passed. It includes open tasks that
// were assigned to someone without being claimed.
func (s *Store) Ready(ctx context.Context, query taskstore.ListQuery) ([]taskstore.Task, error) {
	return s.list(ctx, query, true)
}

func (s *Store) list(ctx context.Context, query taskstore.ListQuery, readyOnly bool) ([]taskstore.Task, error) {
	if query.IncludeComments && !s.shared.caps.ListComments {
		return nil, unsupported("ListQuery.IncludeComments")
	}
	out := []taskstore.Task{}
	err := s.read(ctx, func(st *state) error {
		var now time.Time
		if readyOnly {
			now = st.now()
		}
		for _, rec := range st.records {
			if query.Limit > 0 && len(out) >= query.Limit {
				break
			}
			if readyOnly && !st.isReady(rec, now) {
				continue
			}
			if !matches(rec.task, query) {
				continue
			}
			task := st.snapshot(rec)
			if query.IncludeComments {
				task.Comments = cloneComments(rec.comments)
			}
			out = append(out, task)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Get retrieves a task by ID. Task.Comments is only populated by List and
// Ready; use Comments to read them for one task.
func (s *Store) Get(ctx context.Context, id string) (taskstore.Task, error) {
	var out taskstore.Task
	err := s.read(ctx, func(st *state) error {
		rec, err := st.lookup(id)
		if err != nil {
			return err
		}
		out = st.snapshot(rec)
		return nil
	})
	return out, err
}

// Create adds an open task. A nil Priority becomes 2.
func (s *Store) Create(ctx context.Context, input taskstore.CreateInput) (taskstore.Task, error) {
	var out taskstore.Task
	err := s.write(ctx, "Create", func(st *state) error {
		if strings.TrimSpace(input.Title) == "" {
			return fmt.Errorf("%w: title is required", taskstore.ErrInvalidConfig)
		}
		if len(input.Metadata) > 0 && !st.caps.Metadata {
			return unsupported("CreateInput.Metadata")
		}
		for key := range input.Metadata {
			if err := validateMetadataKey(key); err != nil {
				return err
			}
		}
		priority := defaultPriority
		if input.Priority != nil {
			priority = *input.Priority
		}
		now := st.now()
		rec := &record{task: taskstore.Task{
			ID:          st.idPrefix + strconv.Itoa(len(st.records)+1),
			Title:       input.Title,
			Description: input.Description,
			Status:      taskstore.StatusOpen,
			Type:        input.Type,
			Priority:    priority,
			Assignee:    strings.TrimSpace(input.Assignee),
			Labels:      normalizeLabels(input.Labels),
			Metadata:    maps.Clone(input.Metadata),
			CreatedAt:   &now,
		}}
		st.records = append(st.records, rec)
		st.byID[rec.task.ID] = rec
		st.touch(rec, now)
		out = st.snapshot(rec)
		return nil
	})
	return out, err
}

// Update applies the non-nil fields of input. Moving a task out of
// StatusClosed clears its close reason and time.
func (s *Store) Update(ctx context.Context, id string, input taskstore.UpdateInput) (taskstore.Task, error) {
	var out taskstore.Task
	err := s.write(ctx, "Update", func(st *state) error {
		if input.Title != nil {
			if !st.caps.RenameTask {
				return unsupported("UpdateInput.Title")
			}
			if strings.TrimSpace(*input.Title) == "" {
				return fmt.Errorf("%w: title must not be empty", taskstore.ErrInvalidConfig)
			}
		}
		if input.Status != nil && !isKnownStatus(*input.Status) {
			return fmt.Errorf("%w: unknown status %q", taskstore.ErrInvalidConfig, *input.Status)
		}
		rec, err := st.lookup(id)
		if err != nil {
			return err
		}
		if input != (taskstore.UpdateInput{}) {
			now := st.now()
			applyUpdate(&rec.task, input, now)
			st.touch(rec, now)
		}
		out = st.snapshot(rec)
		return nil
	})
	return out, err
}

func applyUpdate(task *taskstore.Task, input taskstore.UpdateInput, now time.Time) {
	if input.Title != nil {
		task.Title = *input.Title
	}
	if input.Description != nil {
		task.Description = *input.Description
	}
	if input.Priority != nil {
		task.Priority = *input.Priority
	}
	if input.Assignee != nil {
		task.Assignee = strings.TrimSpace(*input.Assignee)
	}
	if input.ClearDefer {
		task.DeferUntil = nil
	} else if input.DeferUntil != nil {
		until := input.DeferUntil.UTC()
		task.DeferUntil = &until
	}
	if input.Status != nil {
		if *input.Status != taskstore.StatusClosed {
			task.ClosedAt = nil
			task.CloseReason = ""
		} else if task.Status != taskstore.StatusClosed {
			task.ClosedAt = &now
		}
		task.Status = *input.Status
	}
}

// Claim atomically moves a task to in-progress for the store's actor. Claiming
// a task the actor already holds succeeds and changes nothing. A task that is
// assigned to someone else, or is neither open nor in progress, fails with a
// [*taskstore.LostRaceError]. Claim does not check blockers or DeferUntil; pick
// tasks with Ready to respect them.
func (s *Store) Claim(ctx context.Context, id string) (taskstore.Task, error) {
	var out taskstore.Task
	err := s.write(ctx, "Claim", func(st *state) error {
		if err := s.requireActor("Claim"); err != nil {
			return err
		}
		rec, err := st.lookup(id)
		if err != nil {
			return err
		}
		task := &rec.task
		if task.Status != taskstore.StatusOpen && task.Status != taskstore.StatusInProgress {
			return &taskstore.LostRaceError{ID: id}
		}
		if task.Assignee != "" && task.Assignee != s.actor {
			return &taskstore.LostRaceError{ID: id, Owner: task.Assignee}
		}
		if !s.holds(rec) {
			task.Status = taskstore.StatusInProgress
			task.Assignee = s.actor
			st.touch(rec, st.now())
		}
		out = st.snapshot(rec)
		return nil
	})
	return out, err
}

// Release returns a task claimed by the store's actor to open and unassigned.
func (s *Store) Release(ctx context.Context, id string) error {
	return s.write(ctx, "Release", func(st *state) error {
		rec, err := s.lookupHeld(st, "Release", id)
		if err != nil {
			return err
		}
		rec.task.Status = taskstore.StatusOpen
		rec.task.Assignee = ""
		st.touch(rec, st.now())
		return nil
	})
}

// Heartbeat verifies that the store's actor holds the claim. Claims do not
// expire, so there is nothing to renew and the task is left unchanged.
func (s *Store) Heartbeat(ctx context.Context, id string) error {
	return s.write(ctx, "Heartbeat", func(st *state) error {
		_, err := s.lookupHeld(st, "Heartbeat", id)
		return err
	})
}

// Close closes a task, keeping its assignee. Any actor may close any task
// unless input.IfAssignee names someone other than its assignee. Closing a
// closed task changes nothing. There are no other close guards, so input.Force
// has no effect.
func (s *Store) Close(ctx context.Context, id string, input taskstore.CloseInput) error {
	return s.write(ctx, "Close", func(st *state) error {
		rec, err := st.lookup(id)
		if err != nil {
			return err
		}
		task := &rec.task
		if want := strings.TrimSpace(input.IfAssignee); want != "" && want != task.Assignee {
			return fmt.Errorf("%w: assignee %q != %q", taskstore.ErrLostRace, task.Assignee, want)
		}
		if task.Status == taskstore.StatusClosed {
			return nil
		}
		now := st.now()
		task.Status = taskstore.StatusClosed
		task.CloseReason = input.Reason
		task.ClosedAt = &now
		st.touch(rec, now)
		return nil
	})
}

// AddDependency records that id is blocked by dependsOnID. Both tasks must
// exist and differ. Longer cycles are not detected.
func (s *Store) AddDependency(ctx context.Context, id, dependsOnID string) error {
	return s.write(ctx, "AddDependency", func(st *state) error {
		if err := st.checkDependencyInput(dependsOnID); err != nil {
			return err
		}
		if id == dependsOnID {
			return fmt.Errorf("%w: task %s cannot depend on itself", taskstore.ErrInvalidConfig, id)
		}
		rec, err := st.lookup(id)
		if err != nil {
			return err
		}
		if _, err := st.lookup(dependsOnID); err != nil {
			return err
		}
		if slices.Contains(rec.needs, dependsOnID) {
			return nil
		}
		rec.needs = append(rec.needs, dependsOnID)
		st.touch(rec, st.now())
		return nil
	})
}

// RemoveDependency removes the edge from id to dependsOnID. Removing an edge
// that does not exist changes nothing.
func (s *Store) RemoveDependency(ctx context.Context, id, dependsOnID string) error {
	return s.write(ctx, "RemoveDependency", func(st *state) error {
		if err := st.checkDependencyInput(dependsOnID); err != nil {
			return err
		}
		rec, err := st.lookup(id)
		if err != nil {
			return err
		}
		i := slices.Index(rec.needs, dependsOnID)
		if i < 0 {
			return nil
		}
		rec.needs = slices.Delete(rec.needs, i, i+1)
		st.touch(rec, st.now())
		return nil
	})
}

// Dependencies returns the tasks id depends on, including closed ones.
func (s *Store) Dependencies(ctx context.Context, id string) ([]taskstore.DependencyRef, error) {
	if !s.shared.caps.Dependencies {
		return nil, unsupported("Dependencies")
	}
	task, err := s.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return task.BlockedBy, nil
}

// AddLabel attaches label, ignoring surrounding whitespace and duplicates.
func (s *Store) AddLabel(ctx context.Context, id, label string) error {
	return s.write(ctx, "AddLabel", func(st *state) error {
		label, err := st.checkLabelInput(label)
		if err != nil {
			return err
		}
		rec, err := st.lookup(id)
		if err != nil {
			return err
		}
		if slices.Contains(rec.task.Labels, label) {
			return nil
		}
		rec.task.Labels = append(rec.task.Labels, label)
		st.touch(rec, st.now())
		return nil
	})
}

// RemoveLabel detaches label. Removing an absent label changes nothing.
func (s *Store) RemoveLabel(ctx context.Context, id, label string) error {
	return s.write(ctx, "RemoveLabel", func(st *state) error {
		label, err := st.checkLabelInput(label)
		if err != nil {
			return err
		}
		rec, err := st.lookup(id)
		if err != nil {
			return err
		}
		i := slices.Index(rec.task.Labels, label)
		if i < 0 {
			return nil
		}
		rec.task.Labels = slices.Delete(rec.task.Labels, i, i+1)
		st.touch(rec, st.now())
		return nil
	})
}

// AddComment appends a comment authored by the store's actor.
func (s *Store) AddComment(ctx context.Context, id, body string) error {
	return s.write(ctx, "AddComment", func(st *state) error {
		if strings.TrimSpace(body) == "" {
			return fmt.Errorf("%w: comment body must not be empty", taskstore.ErrInvalidConfig)
		}
		rec, err := st.lookup(id)
		if err != nil {
			return err
		}
		now := st.now()
		rec.comments = append(rec.comments, taskstore.Comment{
			ID:        id + "-c" + strconv.Itoa(len(rec.comments)+1),
			IssueID:   id,
			Author:    s.actor,
			Body:      body,
			CreatedAt: &now,
		})
		st.touch(rec, now)
		return nil
	})
}

// Comments returns the comments on a task, oldest first.
func (s *Store) Comments(ctx context.Context, id string) ([]taskstore.Comment, error) {
	if !s.shared.caps.ListComments {
		return nil, unsupported("Comments")
	}
	var out []taskstore.Comment
	err := s.read(ctx, func(st *state) error {
		rec, err := st.lookup(id)
		if err != nil {
			return err
		}
		out = cloneComments(rec.comments)
		return nil
	})
	return out, err
}

// GetMetadata returns the value of key, or an empty string when it is unset.
func (s *Store) GetMetadata(ctx context.Context, id, key string) (string, error) {
	if !s.shared.caps.Metadata {
		return "", unsupported("GetMetadata")
	}
	var value string
	err := s.read(ctx, func(st *state) error {
		rec, err := st.lookup(id)
		if err != nil {
			return err
		}
		value = rec.task.Metadata[key]
		return nil
	})
	return value, err
}

// SetMetadata sets key, which must not be blank, to value.
func (s *Store) SetMetadata(ctx context.Context, id, key, value string) error {
	return s.write(ctx, "SetMetadata", func(st *state) error {
		if !st.caps.Metadata {
			return unsupported("SetMetadata")
		}
		if err := validateMetadataKey(key); err != nil {
			return err
		}
		rec, err := st.lookup(id)
		if err != nil {
			return err
		}
		if rec.task.Metadata == nil {
			rec.task.Metadata = make(map[string]string)
		}
		rec.task.Metadata[key] = value
		st.touch(rec, st.now())
		return nil
	})
}

// read runs fn with the shared state locked.
func (s *Store) read(ctx context.Context, fn func(*state) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.shared.mu.Lock()
	defer s.shared.mu.Unlock()
	return fn(s.shared)
}

// write is read for mutations. fn must validate everything before it changes
// anything, so that a failed call leaves the task as it was.
func (s *Store) write(ctx context.Context, op string, fn func(*state) error) error {
	if s.readOnly {
		return fmt.Errorf("%w: %s", taskstore.ErrReadOnly, op)
	}
	return s.read(ctx, fn)
}

func (s *Store) requireActor(op string) error {
	if s.actor == "" {
		return fmt.Errorf("%w: actor is required for %s", taskstore.ErrInvalidConfig, op)
	}
	return nil
}

func (s *Store) holds(rec *record) bool {
	return rec.task.Status == taskstore.StatusInProgress && rec.task.Assignee == s.actor
}

// lookupHeld is lookup for operations that need the actor to hold the claim.
func (s *Store) lookupHeld(st *state, op, id string) (*record, error) {
	if err := s.requireActor(op); err != nil {
		return nil, err
	}
	rec, err := st.lookup(id)
	if err != nil {
		return nil, err
	}
	if !s.holds(rec) {
		return nil, fmt.Errorf("%w: task %s is %s (assignee %q)", taskstore.ErrNotOwner, id, rec.task.Status, rec.task.Assignee)
	}
	return rec, nil
}

// now returns the clock's time in UTC without a monotonic reading, so stored
// timestamps compare equal to their serialized form.
func (st *state) now() time.Time {
	return st.clock().Round(0).UTC()
}

func (st *state) lookup(id string) (*record, error) {
	rec, ok := st.byID[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", taskstore.ErrNotFound, id)
	}
	return rec, nil
}

// touch records that rec changed at now.
func (st *state) touch(rec *record, now time.Time) {
	rec.task.UpdatedAt = &now
	st.revision++
}

func (st *state) isReady(rec *record, now time.Time) bool {
	if rec.task.Status != taskstore.StatusOpen {
		return false
	}
	if until := rec.task.DeferUntil; until != nil && until.After(now) {
		return false
	}
	return !slices.ContainsFunc(rec.needs, func(id string) bool {
		return st.byID[id].task.Status != taskstore.StatusClosed
	})
}

// snapshot returns a copy of rec's task that shares no memory with the store.
func (st *state) snapshot(rec *record) taskstore.Task {
	task := rec.task
	task.Labels = slices.Clone(task.Labels)
	task.Metadata = maps.Clone(task.Metadata)
	task.CreatedAt = cloneTime(task.CreatedAt)
	task.UpdatedAt = cloneTime(task.UpdatedAt)
	task.ClosedAt = cloneTime(task.ClosedAt)
	task.DeferUntil = cloneTime(task.DeferUntil)
	for _, id := range rec.needs {
		task.BlockedBy = append(task.BlockedBy, taskstore.DependencyRef{
			ID:    id,
			Title: st.byID[id].task.Title,
			Type:  "blocks",
		})
	}
	return task
}

func (st *state) checkDependencyInput(dependsOnID string) error {
	if !st.caps.Dependencies {
		return unsupported("dependency editing")
	}
	if strings.TrimSpace(dependsOnID) == "" {
		return fmt.Errorf("%w: dependsOnID is required", taskstore.ErrInvalidConfig)
	}
	return nil
}

// checkLabelInput returns label without surrounding whitespace.
func (st *state) checkLabelInput(label string) (string, error) {
	if !st.caps.MutableLabels {
		return "", unsupported("label editing")
	}
	label = strings.TrimSpace(label)
	if label == "" {
		return "", fmt.Errorf("%w: label must not be empty", taskstore.ErrInvalidConfig)
	}
	return label, nil
}

func matches(task taskstore.Task, query taskstore.ListQuery) bool {
	includeClosed := query.IncludeClosed || slices.Contains(query.Statuses, taskstore.StatusClosed)
	if task.Status == taskstore.StatusClosed && !includeClosed {
		return false
	}
	if len(query.Statuses) > 0 && !slices.Contains(query.Statuses, task.Status) {
		return false
	}
	if len(query.IDs) > 0 && !slices.Contains(query.IDs, task.ID) {
		return false
	}
	for _, label := range normalizeLabels(query.Labels) {
		if !slices.Contains(task.Labels, label) {
			return false
		}
	}
	for key, value := range query.Metadata {
		if task.Metadata[key] != value {
			return false
		}
	}
	return true
}

func isKnownStatus(status taskstore.Status) bool {
	switch status {
	case taskstore.StatusOpen, taskstore.StatusInProgress, taskstore.StatusBlocked,
		taskstore.StatusDeferred, taskstore.StatusClosed, taskstore.StatusNeedsHuman:
		return true
	default:
		return false
	}
}

func validateMetadataKey(key string) error {
	if strings.TrimSpace(key) == "" {
		return fmt.Errorf("%w: metadata key must not be empty", taskstore.ErrInvalidConfig)
	}
	return nil
}

// normalizeLabels trims labels and drops blanks and duplicates.
func normalizeLabels(labels []string) []string {
	var out []string
	for _, label := range labels {
		label = strings.TrimSpace(label)
		if label != "" && !slices.Contains(out, label) {
			out = append(out, label)
		}
	}
	return out
}

func cloneComments(comments []taskstore.Comment) []taskstore.Comment {
	out := slices.Clone(comments)
	for i := range out {
		out[i].CreatedAt = cloneTime(out[i].CreatedAt)
	}
	return out
}

func cloneTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	c := *t
	return &c
}

func unsupported(feature string) error {
	return fmt.Errorf("%w: memstore capability for %s is off", taskstore.ErrUnsupported, feature)
}
