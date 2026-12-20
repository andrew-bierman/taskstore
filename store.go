package taskstore

import (
	"context"
	"slices"
	"time"
)

// Status represents a normalized task lifecycle state.
type Status string

const (
	// StatusOpen indicates a task is ready to be claimed or worked on.
	StatusOpen Status = "open"
	// StatusInProgress indicates a task is actively claimed and being worked on.
	StatusInProgress Status = "in_progress"
	// StatusBlocked indicates a task cannot proceed until dependencies or blockers clear.
	StatusBlocked Status = "blocked"
	// StatusDeferred indicates a task is postponed until a future time or condition.
	StatusDeferred Status = "deferred"
	// StatusClosed indicates a task has been completed or otherwise closed.
	StatusClosed Status = "closed"
	// StatusNeedsHuman indicates a task requires human review or intervention.
	StatusNeedsHuman Status = "needs-human"
)

// Capabilities describes optional adapter features discovered at runtime.
type Capabilities struct {
	// RenameTask reports whether the adapter supports updating a task's title.
	RenameTask bool `json:"rename_task"`
	// MoveTask reports whether the adapter supports protocol-level task moves or queue label transitions.
	MoveTask bool `json:"move_task"`
	// DeleteTask reports whether the adapter supports deleting tasks.
	DeleteTask bool `json:"delete_task"`
	// AtomicClaim reports that Claim is decided by the backend in one
	// step, so two concurrent claimers cannot both win.
	AtomicClaim bool `json:"atomic_claim"`
	// CrossHostClaim reports that AtomicClaim holds for claimers on
	// different machines, not only for processes sharing one workspace.
	CrossHostClaim bool `json:"cross_host_claim"`
	// Metadata reports whether GetMetadata, SetMetadata, and CreateInput.Metadata are supported.
	Metadata bool `json:"metadata"`
	// MutableLabels reports whether AddLabel and RemoveLabel are supported post-create.
	MutableLabels bool `json:"mutable_labels"`
	// Dependencies reports whether AddDependency and RemoveDependency are supported.
	Dependencies bool `json:"dependencies"`
	// ListComments reports whether Comments returns existing comments.
	ListComments bool `json:"list_comments"`
	// BulkComments reports whether List with ListQuery.IncludeComments can
	// hydrate Task.Comments in bulk without issuing additional per-task comment calls.
	BulkComments bool `json:"bulk_comments"`
	// Revision reports whether the adapter implements [Revisioner] and can
	// compute a cheap store-level revision token without a full List.
	Revision bool `json:"revision"`
}

// DependencyRef describes a directed dependency edge pointing to a blocking task.
type DependencyRef struct {
	// ID is the identifier of the task this task depends on.
	ID string `json:"id"`
	// Title is the optional title of the referenced task when supplied by the backend.
	Title string `json:"title,omitempty"`
	// Type is the optional dependency relation kind (for example, "blocks").
	Type string `json:"type,omitempty"`
}

// Task is the backend-neutral representation of an issue or work item.
type Task struct {
	// ID uniquely identifies the task within its store.
	ID string `json:"id"`
	// Title is the short human-readable summary of the task.
	Title string `json:"title"`
	// Description is the optional longer body or specification of the task.
	Description string `json:"description,omitempty"`
	// Design is the optional design notes or architectural plan for the task.
	Design string `json:"design,omitempty"`
	// Notes is the optional supplemental working notes for the task.
	Notes string `json:"notes,omitempty"`
	// AcceptanceCriteria is the optional acceptance criteria or checklist for the task.
	AcceptanceCriteria string `json:"acceptance_criteria,omitempty"`
	// Status is the normalized lifecycle state of the task.
	Status Status `json:"status"`
	// State is the raw backend-specific status string prior to normalization.
	State string `json:"state,omitempty"`
	// Type is the optional work item category (for example, "task", "bug", or "feature").
	Type string `json:"type,omitempty"`
	// Priority is the numeric task priority where lower numbers typically indicate higher urgency.
	Priority int `json:"priority"`
	// Assignee is the actor currently assigned to or holding the claim on the task.
	Assignee string `json:"assignee,omitempty"`
	// Owner is the optional backend-reported owner distinct from Assignee.
	Owner string `json:"owner,omitempty"`
	// Labels are the deduplicated tags attached to the task.
	Labels []string `json:"labels,omitempty"`
	// BlockedBy lists tasks that must complete before this task is unblocked.
	BlockedBy []DependencyRef `json:"blocked_by,omitempty"`
	// Comments holds the task's comments when populated (for example, via List
	// with ListQuery.IncludeComments set, or Get when returned by the backend).
	Comments []Comment `json:"comments,omitempty"`
	// Metadata holds arbitrary key-value attributes stored on the task.
	Metadata map[string]string `json:"metadata,omitempty"`
	// Revision is an optional backend-supplied version or concurrency token.
	Revision string `json:"revision,omitempty"`
	// CloseReason records why the task was closed, when provided.
	CloseReason string `json:"close_reason,omitempty"`
	// CreatedAt is the UTC timestamp when the task was created, if reported by the backend.
	CreatedAt *time.Time `json:"created_at,omitempty"`
	// UpdatedAt is the UTC timestamp of the last task update, if reported by the backend.
	UpdatedAt *time.Time `json:"updated_at,omitempty"`
	// ClosedAt is the UTC timestamp when the task was closed, if reported by the backend.
	ClosedAt *time.Time `json:"closed_at,omitempty"`
	// DeferUntil is the UTC timestamp until which the task is deferred, if set.
	DeferUntil *time.Time `json:"defer_until,omitempty"`
}

// Comment is a note attached to a task.
type Comment struct {
	// ID uniquely identifies the comment when assigned by the backend.
	ID string `json:"id,omitempty"`
	// IssueID is the ID of the task this comment belongs to.
	IssueID string `json:"issue_id"`
	// Author is the actor who created the comment, if recorded by the backend.
	Author string `json:"author,omitempty"`
	// Body is the text content of the comment.
	Body string `json:"body"`
	// CreatedAt is the UTC timestamp when the comment was created, if reported by the backend.
	CreatedAt *time.Time `json:"created_at,omitempty"`
}

// ListQuery filters tasks returned by List or Ready on a [TaskStore].
type ListQuery struct {
	// Statuses restricts results to tasks whose normalized status is in this slice.
	// Including StatusClosed automatically includes closed tasks even when IncludeClosed is false.
	Statuses []Status `json:"statuses,omitempty"`
	// IDs restricts results to tasks whose ID is in this slice.
	IDs []string `json:"ids,omitempty"`
	// Labels restricts results to tasks that contain every label in this slice.
	Labels []string `json:"labels,omitempty"`
	// Metadata restricts results to tasks whose metadata matches every key-value pair in this map.
	Metadata map[string]string `json:"metadata,omitempty"`
	// IncludeClosed includes closed tasks when true; otherwise closed tasks are excluded unless StatusClosed is in Statuses.
	IncludeClosed bool `json:"include_closed,omitempty"`
	// IncludeComments populates Task.Comments on tasks returned by List or Ready when true.
	// Adapters without comment listing return ErrUnsupported.
	IncludeComments bool `json:"include_comments,omitempty"`
	// Limit caps the maximum number of returned tasks when greater than zero.
	Limit int `json:"limit,omitempty"`
}

func (q ListQuery) includesClosed() bool {
	return q.IncludeClosed || slices.Contains(q.Statuses, StatusClosed)
}

// CreateInput defines fields for creating a new task.
type CreateInput struct {
	// Title is the required non-blank summary of the new task.
	Title string `json:"title"`
	// Description is the optional body text of the new task.
	Description string `json:"description,omitempty"`
	// Type is the optional backend task type (for example, "task" or "bug").
	Type string `json:"type,omitempty"`
	// Priority sets an explicit priority when non-nil; nil lets the backend choose its default.
	Priority *int `json:"priority,omitempty"`
	// Assignee sets the initial assignee when non-empty.
	Assignee string `json:"assignee,omitempty"`
	// Labels attaches initial tags to the new task.
	Labels []string `json:"labels,omitempty"`
	// Metadata attaches initial key-value attributes; adapters without metadata support return ErrUnsupported when non-empty.
	Metadata map[string]string `json:"metadata,omitempty"`
}

// UpdateInput defines mutable task fields; nil pointers leave fields unchanged.
type UpdateInput struct {
	// Title replaces the task title when non-nil.
	Title *string `json:"title,omitempty"`
	// Description replaces the task description when non-nil.
	Description *string `json:"description,omitempty"`
	// Status transitions the task status when non-nil.
	Status *Status `json:"status,omitempty"`
	// Priority updates the task priority when non-nil.
	Priority *int `json:"priority,omitempty"`
	// Assignee updates the task assignee when non-nil (an empty string clears it where supported).
	Assignee *string `json:"assignee,omitempty"`
	// DeferUntil defers the task until the specified timestamp when non-nil and ClearDefer is false.
	DeferUntil *time.Time `json:"defer_until,omitempty"`
	// ClearDefer clears any active defer timestamp when true, taking precedence over DeferUntil.
	ClearDefer bool `json:"clear_defer,omitempty"`
}

// CloseInput defines options for closing a task.
type CloseInput struct {
	// Reason records an optional explanation for closing the task.
	Reason string `json:"reason,omitempty"`
	// IfAssignee guards the close so it fails with ErrLostRace if the current assignee does not match.
	IfAssignee string `json:"if_assignee,omitempty"`
	// Force bypasses backend close guards such as open dependencies where supported.
	Force bool `json:"force,omitempty"`
}

// TaskStore is the backend-neutral interface for task management across beads, br, tk, and custom command adapters.
type TaskStore interface {
	// Capabilities reports the optional features supported by this adapter.
	Capabilities(ctx context.Context) (Capabilities, error)
	// List returns tasks matching query.
	List(ctx context.Context, query ListQuery) ([]Task, error)
	// Ready returns unblocked, actionable tasks matching query.
	Ready(ctx context.Context, query ListQuery) ([]Task, error)
	// Get retrieves a single task by ID, returning ErrNotFound if it does not exist.
	Get(ctx context.Context, id string) (Task, error)
	// Create creates a new task and returns its persisted representation.
	Create(ctx context.Context, input CreateInput) (Task, error)
	// Update applies the non-nil fields in input to the task and returns the updated task.
	Update(ctx context.Context, id string, input UpdateInput) (Task, error)
	// Claim assigns and transitions a task to in-progress for the configured actor, returning ErrLostRace if not claimable.
	Claim(ctx context.Context, id string) (Task, error)
	// Release relinquishes a claimed task back to open, returning ErrNotOwner if held by another actor.
	Release(ctx context.Context, id string) error
	// Heartbeat verifies or renews the configured actor's active claim on a task, returning ErrNotOwner if not held.
	Heartbeat(ctx context.Context, id string) error
	// Close marks a task closed according to input.
	Close(ctx context.Context, id string, input CloseInput) error

	// AddDependency records that task id depends on dependsOnID.
	AddDependency(ctx context.Context, id, dependsOnID string) error
	// RemoveDependency removes the dependency edge from task id to dependsOnID.
	RemoveDependency(ctx context.Context, id, dependsOnID string) error
	// Dependencies returns the tasks that task id depends on.
	Dependencies(ctx context.Context, id string) ([]DependencyRef, error)

	// AddLabel attaches label to task id.
	AddLabel(ctx context.Context, id, label string) error
	// RemoveLabel detaches label from task id.
	RemoveLabel(ctx context.Context, id, label string) error

	// AddComment appends a comment with body to task id.
	AddComment(ctx context.Context, id, body string) error
	// Comments returns the comments attached to task id.
	Comments(ctx context.Context, id string) ([]Comment, error)

	// GetMetadata retrieves the value for key on task id, returning an empty string if the key is unset.
	GetMetadata(ctx context.Context, id, key string) (string, error)
	// SetMetadata sets key to value on task id.
	SetMetadata(ctx context.Context, id, key, value string) error
}

// Revisioner is an optional interface implemented by [TaskStore] adapters that
// can compute a cheap store-level revision token without running a full List.
//
// Callers may discover support via [Capabilities.Revision] or type-assert a
// [TaskStore] to Revisioner and fall back to List when [ErrUnsupported] is
// returned.
//
// An equal non-empty token across two calls indicates that no tracked task
// state changed between them; any differing token or error should trigger a
// re-read via List. Occasional false positives (a changed token when no
// user-visible task changed) are safe; false negatives are bugs.
type Revisioner interface {
	// Revision returns an opaque token that changes whenever any task changes.
	// Implementations should be substantially cheaper than List (avoiding
	// subprocesses whenever the backend allows direct metadata inspection).
	Revision(ctx context.Context) (string, error)
}
