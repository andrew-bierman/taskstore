package taskstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"
)

// BRSQLite implements TaskStore by shelling out to the beads_rust (br) CLI.
// It never opens SQLite directly, letting br own .write.lock and all mutations.
type BRSQLite struct {
	bin     string
	dir     string
	actor   string
	timeout time.Duration
}

// NewBRSQLite constructs a BRSQLite adapter after locating the br executable.
func NewBRSQLite(cfg Config) (*BRSQLite, error) {
	resolved := ResolveConfig(cfg)
	bin, err := resolveBinary(resolved.Binary, "br")
	if err != nil {
		return nil, err
	}
	return &BRSQLite{
		bin:     bin,
		dir:     resolved.Path,
		actor:   resolved.Actor,
		timeout: resolved.Timeout,
	}, nil
}

func (b *BRSQLite) run(ctx context.Context, args ...string) ([]byte, error) {
	fullArgs := make([]string, 0, len(args)+5)
	fullArgs = append(fullArgs, args...)
	if b.actor != "" {
		fullArgs = append(fullArgs, "--actor", b.actor)
	}
	fullArgs = append(fullArgs, "--lock-timeout", "5000", "--json")

	const maxAttempts = 6
	for attempt := 0; attempt < maxAttempts; attempt++ {
		stdout, stderr, _, err := runSubprocess(ctx, b.dir, b.bin, fullArgs, nil, b.timeout)
		if err == nil {
			return stdout, nil
		}
		if ctx.Err() != nil {
			return nil, &AdapterError{Category: "br_cli", Cause: ctx.Err()}
		}
		msg := strings.ToLower(strings.TrimSpace(string(stderr) + " " + string(stdout) + " " + err.Error()))
		if isTransientBRLock(msg) && attempt < maxAttempts-1 {
			backoff := time.Duration(30*(1<<attempt)+rand.IntN(40)) * time.Millisecond
			select {
			case <-ctx.Done():
				return nil, &AdapterError{Category: "br_cli", Cause: ctx.Err()}
			case <-time.After(backoff):
				continue
			}
		}
		return nil, mapBRError(msg, err)
	}
	return nil, context.DeadlineExceeded
}

func isTransientBRLock(msg string) bool {
	return strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "sqlite_busy") ||
		strings.Contains(msg, "write.lock") ||
		strings.Contains(msg, "temporarily unavailable")
}

func mapBRError(msg string, err error) error {
	switch {
	case strings.Contains(msg, "not found") || strings.Contains(msg, "no issue"):
		return fmt.Errorf("%w: %s", ErrNotFound, msg)
	case strings.Contains(msg, "already claimed") || strings.Contains(msg, "lost_race"):
		return fmt.Errorf("%w: %s", ErrLostRace, msg)
	case strings.Contains(msg, "not owner") || (strings.Contains(msg, "cannot close") && strings.Contains(msg, "assignee")):
		return fmt.Errorf("%w: %s", ErrNotOwner, msg)
	default:
		return &AdapterError{Category: "br_cli", Cause: fmt.Errorf("%w: %s", err, strings.TrimSpace(msg))}
	}
}

// Capabilities reports supported optional operations for br-sqlite.
func (b *BRSQLite) Capabilities(ctx context.Context) (Capabilities, error) {
	if _, _, _, err := runSubprocess(ctx, b.dir, b.bin, []string{"--version"}, nil, b.timeout); err != nil {
		return Capabilities{}, &AdapterError{Category: "br_cli", Cause: err}
	}
	return Capabilities{
		RenameTask:    true,
		AtomicClaim:   true,
		MutableLabels: true,
		Dependencies:  true,
		ListComments:  true,
	}, nil
}

// List returns tasks matching query from br list --json. Closed tasks are
// fetched when query.IncludeClosed is true or query.Statuses contains StatusClosed.
func (b *BRSQLite) List(ctx context.Context, query ListQuery) ([]Task, error) {
	args := []string{"list", "--limit", "0"}
	if query.includesClosed() {
		args = append(args, "--all")
	}
	out, err := b.run(ctx, args...)
	if err != nil {
		return nil, err
	}
	tasks, err := parseSingleOrSliceIssues(out)
	if err != nil {
		return nil, fmt.Errorf("parse br list: %w", err)
	}
	return filterTasks(tasks, query), nil
}

// Ready returns unblocked open tasks from br ready --json.
func (b *BRSQLite) Ready(ctx context.Context, query ListQuery) ([]Task, error) {
	out, err := b.run(ctx, "ready")
	if err != nil {
		return nil, err
	}
	tasks, err := parseSingleOrSliceIssues(out)
	if err != nil {
		return nil, fmt.Errorf("parse br ready: %w", err)
	}
	return filterTasks(tasks, query), nil
}

// Get retrieves a single task by ID via br show --json.
func (b *BRSQLite) Get(ctx context.Context, id string) (Task, error) {
	out, err := b.run(ctx, "show", id)
	if err != nil {
		return Task{}, err
	}
	tasks, err := parseSingleOrSliceIssues(out)
	if err != nil {
		return Task{}, fmt.Errorf("parse br show: %w", err)
	}
	if len(tasks) == 0 {
		return Task{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return tasks[0], nil
}

// Create creates a new task via br create --json. It returns ErrUnsupported if
// input.Metadata is non-empty because br does not expose task metadata via CLI.
func (b *BRSQLite) Create(ctx context.Context, input CreateInput) (Task, error) {
	if strings.TrimSpace(input.Title) == "" {
		return Task{}, fmt.Errorf("%w: title is required", ErrInvalidConfig)
	}
	if len(input.Metadata) > 0 {
		return Task{}, fmt.Errorf("%w: br-sqlite CLI does not support task metadata", ErrUnsupported)
	}
	args := []string{"create", input.Title}
	if input.Description != "" {
		args = append(args, "-d", input.Description)
	}
	if input.Type != "" {
		args = append(args, "-t", input.Type)
	}
	if input.Priority != nil {
		args = append(args, "-p", formatPriority(*input.Priority))
	}
	if input.Assignee != "" {
		args = append(args, "-a", input.Assignee)
	}
	if len(input.Labels) > 0 {
		args = append(args, "-l", strings.Join(input.Labels, ","))
	}
	out, err := b.run(ctx, args...)
	if err != nil {
		return Task{}, err
	}
	tasks, err := parseSingleOrSliceIssues(out)
	if err != nil {
		return Task{}, fmt.Errorf("parse br create: %w", err)
	}
	if len(tasks) == 0 {
		return Task{}, errors.New("br create returned no issue")
	}
	return tasks[0], nil
}

// Update modifies mutable task fields via br update --json. If no mutable field
// is set in input, it returns the current task via Get without invoking br update.
func (b *BRSQLite) Update(ctx context.Context, id string, input UpdateInput) (Task, error) {
	args := []string{"update", id}
	if input.Title != nil {
		args = append(args, "--title", *input.Title)
	}
	if input.Description != nil {
		args = append(args, "-d", *input.Description)
	}
	if input.Status != nil {
		args = append(args, "-s", string(*input.Status))
	}
	if input.Priority != nil {
		args = append(args, "-p", formatPriority(*input.Priority))
	}
	if input.Assignee != nil {
		args = append(args, "--assignee", *input.Assignee)
	}
	if input.ClearDefer {
		args = append(args, "--defer", "")
	} else if input.DeferUntil != nil {
		args = append(args, "--defer", input.DeferUntil.UTC().Format(time.RFC3339))
	}
	if len(args) == 2 {
		return b.Get(ctx, id)
	}
	out, err := b.run(ctx, args...)
	if err != nil {
		return Task{}, err
	}
	tasks, err := parseSingleOrSliceIssues(out)
	if err != nil {
		return Task{}, fmt.Errorf("parse br update: %w", err)
	}
	if len(tasks) == 0 {
		return b.Get(ctx, id)
	}
	return tasks[0], nil
}

// Claim atomically claims a task for the configured actor.
func (b *BRSQLite) Claim(ctx context.Context, id string) (Task, error) {
	cur, err := b.Get(ctx, id)
	if err != nil {
		return Task{}, err
	}
	if cur.Status == StatusClosed || (cur.Assignee != "" && b.actor != "" && cur.Assignee != b.actor) {
		return Task{}, &LostRaceError{ID: id, Owner: cur.Assignee}
	}
	out, err := b.run(ctx, "update", id, "--claim")
	if err != nil {
		return Task{}, err
	}
	tasks, err := parseSingleOrSliceIssues(out)
	if err != nil {
		return Task{}, fmt.Errorf("parse br claim: %w", err)
	}
	if len(tasks) == 0 {
		return b.Get(ctx, id)
	}
	return tasks[0], nil
}

// Release releases a claimed task back to open if owned by the configured actor.
func (b *BRSQLite) Release(ctx context.Context, id string) error {
	cur, err := b.Get(ctx, id)
	if err != nil {
		return err
	}
	if b.actor != "" && cur.Assignee != "" && cur.Assignee != b.actor {
		return fmt.Errorf("%w: task %s owned by %q", ErrNotOwner, id, cur.Assignee)
	}
	_, err = b.run(ctx, "update", id, "--status", "open", "--assignee", "")
	return err
}

// Heartbeat verifies the task is still claimed by the configured actor.
func (b *BRSQLite) Heartbeat(ctx context.Context, id string) error {
	cur, err := b.Get(ctx, id)
	if err != nil {
		return err
	}
	if cur.Status != StatusInProgress {
		return fmt.Errorf("%w: task %s is %s", ErrNotOwner, id, cur.Status)
	}
	if b.actor != "" && cur.Assignee != b.actor {
		return fmt.Errorf("%w: task %s owned by %q", ErrNotOwner, id, cur.Assignee)
	}
	return nil
}

// Close closes a task via br close --json.
func (b *BRSQLite) Close(ctx context.Context, id string, input CloseInput) error {
	if input.IfAssignee != "" {
		cur, err := b.Get(ctx, id)
		if err != nil {
			return err
		}
		if cur.Assignee != input.IfAssignee {
			return fmt.Errorf("%w: assignee %q != %q", ErrLostRace, cur.Assignee, input.IfAssignee)
		}
	}
	args := []string{"close", id}
	if input.Reason != "" {
		args = append(args, "--reason", input.Reason)
	}
	if input.Force {
		args = append(args, "--force")
	}
	_, err := b.run(ctx, args...)
	return err
}

// AddDependency records that id depends on dependsOnID.
func (b *BRSQLite) AddDependency(ctx context.Context, id, dependsOnID string) error {
	_, err := b.run(ctx, "dep", "add", id, dependsOnID)
	return err
}

// RemoveDependency removes a dependency edge between id and dependsOnID.
func (b *BRSQLite) RemoveDependency(ctx context.Context, id, dependsOnID string) error {
	_, err := b.run(ctx, "dep", "remove", id, dependsOnID)
	return err
}

// Dependencies lists dependencies for id.
func (b *BRSQLite) Dependencies(ctx context.Context, id string) ([]DependencyRef, error) {
	out, err := b.run(ctx, "dep", "list", id)
	if err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(out)
	if len(trimmed) == 0 {
		return nil, nil
	}
	var raws []rawBeadsDep
	if err := json.Unmarshal(trimmed, &raws); err != nil {
		return nil, fmt.Errorf("parse br dep list: %w", err)
	}
	refs := make([]DependencyRef, 0, len(raws))
	for _, d := range raws {
		depID := d.DependsOnID
		if depID == "" {
			depID = d.ID
		}
		if depID == "" {
			continue
		}
		typ := d.DepType
		if typ == "" {
			typ = d.Type
		}
		refs = append(refs, DependencyRef{ID: depID, Title: d.Title, Type: typ})
	}
	return refs, nil
}

// AddLabel attaches a label to a task.
func (b *BRSQLite) AddLabel(ctx context.Context, id, label string) error {
	_, err := b.run(ctx, "label", "add", id, label)
	return err
}

// RemoveLabel detaches a label from a task.
func (b *BRSQLite) RemoveLabel(ctx context.Context, id, label string) error {
	_, err := b.run(ctx, "label", "remove", id, label)
	return err
}

// AddComment appends a comment to a task.
func (b *BRSQLite) AddComment(ctx context.Context, id, body string) error {
	args := []string{"comments", "add", id, body}
	_, err := b.run(ctx, args...)
	return err
}

// Comments lists comments on a task.
func (b *BRSQLite) Comments(ctx context.Context, id string) ([]Comment, error) {
	out, err := b.run(ctx, "comments", "list", id)
	if err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(out)
	if len(trimmed) == 0 {
		return nil, nil
	}
	var raws []rawBeadsComment
	if err := json.Unmarshal(trimmed, &raws); err != nil {
		return nil, fmt.Errorf("parse br comments: %w", err)
	}
	outComments := make([]Comment, 0, len(raws))
	for _, c := range raws {
		outComments = append(outComments, c.toComment(id))
	}
	return outComments, nil
}

// GetMetadata returns ErrUnsupported because br CLI does not expose custom KV metadata.
func (b *BRSQLite) GetMetadata(ctx context.Context, id, key string) (string, error) {
	return "", fmt.Errorf("%w: br-sqlite CLI does not expose task metadata", ErrUnsupported)
}

// SetMetadata returns ErrUnsupported because br CLI does not expose custom KV metadata.
func (b *BRSQLite) SetMetadata(ctx context.Context, id, key, value string) error {
	return fmt.Errorf("%w: br-sqlite CLI does not expose task metadata", ErrUnsupported)
}
