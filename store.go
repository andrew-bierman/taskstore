package taskstore

import (
	"context"
	"time"
)

// Status represents a normalized task lifecycle state.
type Status string

const (
	StatusOpen       Status = "open"
	StatusInProgress Status = "in_progress"
	StatusBlocked    Status = "blocked"
	StatusDeferred   Status = "deferred"
	StatusClosed     Status = "closed"
	StatusNeedsHuman Status = "needs-human"
)

// Capabilities describes optional adapter features discovered at runtime.
type Capabilities struct {
	RenameTask bool `json:"rename_task"`
	MoveTask   bool `json:"move_task"`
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
}

// DependencyRef describes an edge between two tasks.
type DependencyRef struct {
	ID    string `json:"id"`
	Title string `json:"title,omitempty"`
	Type  string `json:"type,omitempty"`
}

// Task is the backend-neutral representation of an issue or work item.
type Task struct {
	ID          string            `json:"id"`
	Title       string            `json:"title"`
	Description string            `json:"description,omitempty"`
	Status      Status            `json:"status"`
	State       string            `json:"state,omitempty"`
	Type        string            `json:"type,omitempty"`
	Priority    int               `json:"priority"`
	Assignee    string            `json:"assignee,omitempty"`
	Owner       string            `json:"owner,omitempty"`
	Labels      []string          `json:"labels,omitempty"`
	BlockedBy   []DependencyRef   `json:"blocked_by,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
	Revision    string            `json:"revision,omitempty"`
	CloseReason string            `json:"close_reason,omitempty"`
	CreatedAt   *time.Time        `json:"created_at,omitempty"`
	UpdatedAt   *time.Time        `json:"updated_at,omitempty"`
	ClosedAt    *time.Time        `json:"closed_at,omitempty"`
	DeferUntil  *time.Time        `json:"defer_until,omitempty"`
}

// Comment is a note attached to a task.
type Comment struct {
	ID        string     `json:"id,omitempty"`
	IssueID   string     `json:"issue_id"`
	Author    string     `json:"author,omitempty"`
	Body      string     `json:"body"`
	CreatedAt *time.Time `json:"created_at,omitempty"`
}

// ListQuery filters tasks returned by List or Ready.
type ListQuery struct {
	Statuses      []Status          `json:"statuses,omitempty"`
	IDs           []string          `json:"ids,omitempty"`
	Labels        []string          `json:"labels,omitempty"`
	Metadata      map[string]string `json:"metadata,omitempty"`
	IncludeClosed bool              `json:"include_closed,omitempty"`
	Limit         int               `json:"limit,omitempty"`
}

// CreateInput defines fields for creating a new task.
type CreateInput struct {
	Title       string            `json:"title"`
	Description string            `json:"description,omitempty"`
	Type        string            `json:"type,omitempty"`
	Priority    *int              `json:"priority,omitempty"`
	Assignee    string            `json:"assignee,omitempty"`
	Labels      []string          `json:"labels,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// UpdateInput defines mutable task fields; nil pointers leave fields unchanged.
type UpdateInput struct {
	Title       *string    `json:"title,omitempty"`
	Description *string    `json:"description,omitempty"`
	Status      *Status    `json:"status,omitempty"`
	Priority    *int       `json:"priority,omitempty"`
	Assignee    *string    `json:"assignee,omitempty"`
	DeferUntil  *time.Time `json:"defer_until,omitempty"`
	ClearDefer  bool       `json:"clear_defer,omitempty"`
}

// CloseInput defines options for closing a task.
type CloseInput struct {
	Reason     string `json:"reason,omitempty"`
	IfAssignee string `json:"if_assignee,omitempty"`
	Force      bool   `json:"force,omitempty"`
}

// TaskStore is the backend-neutral interface for task management across beads, br, tk, and custom adapters.
type TaskStore interface {
	Capabilities(ctx context.Context) (Capabilities, error)
	List(ctx context.Context, query ListQuery) ([]Task, error)
	Ready(ctx context.Context, query ListQuery) ([]Task, error)
	Get(ctx context.Context, id string) (Task, error)
	Create(ctx context.Context, input CreateInput) (Task, error)
	Update(ctx context.Context, id string, input UpdateInput) (Task, error)
	Claim(ctx context.Context, id string) (Task, error)
	Release(ctx context.Context, id string) error
	Heartbeat(ctx context.Context, id string) error
	Close(ctx context.Context, id string, input CloseInput) error

	AddDependency(ctx context.Context, id, dependsOnID string) error
	RemoveDependency(ctx context.Context, id, dependsOnID string) error
	Dependencies(ctx context.Context, id string) ([]DependencyRef, error)

	AddLabel(ctx context.Context, id, label string) error
	RemoveLabel(ctx context.Context, id, label string) error

	AddComment(ctx context.Context, id, body string) error
	Comments(ctx context.Context, id string) ([]Comment, error)

	GetMetadata(ctx context.Context, id, key string) (string, error)
	SetMetadata(ctx context.Context, id, key, value string) error
}
