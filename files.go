package taskstore

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// FilesConfig configures the files adapter.
type FilesConfig struct {
	// Dir is the directory holding one <id>.json file per task. When empty,
	// NewFiles uses filepath.Join(Config.Path, ".tasks").
	Dir string `yaml:"dir,omitempty" json:"dir,omitempty"`
}

// Files implements TaskStore by storing one JSON file per task in a
// directory. It has no dependencies and no daemon: every mutation is a
// read-modify-write under an exclusive directory lock, written atomically
// via a temporary file in the same directory followed by rename, so
// concurrent claimers (in-process or across processes) see exactly one
// winner. The on-disk record is the Task model itself, with no extra
// fields.
type Files struct {
	dir      string
	actor    string
	readOnly bool
	mu       sync.Mutex // serialises in-process callers; the file lock covers other processes
}

var (
	_ TaskStore  = (*Files)(nil)
	_ Revisioner = (*Files)(nil)
)

// NewFiles constructs a Files adapter, creating the task directory if needed.
func NewFiles(cfg Config) (*Files, error) {
	resolved := ResolveConfig(cfg)
	dir := ""
	if resolved.Files != nil {
		dir = strings.TrimSpace(resolved.Files.Dir)
	}
	if dir == "" {
		dir = filepath.Join(resolved.Path, ".tasks")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("%w: create files dir %s: %v", ErrInvalidConfig, dir, err)
	}
	return &Files{dir: dir, actor: resolved.Actor, readOnly: resolved.ReadOnly}, nil
}

func (f *Files) checkReadOnly(op string) error {
	if f.readOnly {
		return fmt.Errorf("%w: %s", ErrReadOnly, op)
	}
	return nil
}

func (f *Files) path(id string) string { return filepath.Join(f.dir, id+".json") }

func validFilesID(id string) bool {
	return id != "" && id != "." && id != ".." && !strings.ContainsAny(id, "/\\\x00")
}

func (f *Files) readTask(id string) (Task, error) {
	if !validFilesID(id) {
		return Task{}, fmt.Errorf("%w: %q", ErrNotFound, id)
	}
	data, err := os.ReadFile(f.path(id))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Task{}, fmt.Errorf("%w: %s", ErrNotFound, id)
		}
		return Task{}, &AdapterError{Category: "files", Cause: err}
	}
	var task Task
	if err := json.Unmarshal(data, &task); err != nil {
		return Task{}, &AdapterError{Category: "files", Cause: fmt.Errorf("parse %s: %w", f.path(id), err)}
	}
	if task.ID != id {
		return Task{}, fmt.Errorf("%w: %q", ErrNotFound, id)
	}
	return task, nil
}

// writeTask atomically replaces the task file: write a temp file in the
// same directory, fsync, rename over the target, then fsync the directory.
// Callers must hold the directory lock.
func (f *Files) writeTask(task Task) error {
	data, err := json.MarshalIndent(task, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	tmp, err := os.CreateTemp(f.dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, f.path(task.ID)); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if d, err := os.Open(f.dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func bumpRevision(task *Task) {
	n, _ := strconv.Atoi(task.Revision)
	task.Revision = strconv.Itoa(n + 1)
	now := time.Now().UTC()
	task.UpdatedAt = &now
}

// mutate runs fn against the current on-disk task under the directory lock
// and writes the result back atomically. fn returns a non-nil error to abort
// without writing.
func (f *Files) mutate(ctx context.Context, id string, fn func(*Task) error) (Task, error) {
	if err := ctx.Err(); err != nil {
		return Task{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	unlock, err := lockFilesDir(f.dir)
	if err != nil {
		return Task{}, &AdapterError{Category: "files", Cause: err}
	}
	defer unlock()
	task, err := f.readTask(id)
	if err != nil {
		return Task{}, err
	}
	if err := fn(&task); err != nil {
		return Task{}, err
	}
	bumpRevision(&task)
	if err := f.writeTask(task); err != nil {
		return Task{}, &AdapterError{Category: "files", Cause: err}
	}
	return task, nil
}

func (f *Files) Capabilities(ctx context.Context) (Capabilities, error) {
	if err := ctx.Err(); err != nil {
		return Capabilities{}, err
	}
	return Capabilities{
		RenameTask:     true,
		MoveTask:       true,
		DeleteTask:     false,
		AtomicClaim:    true,
		CrossHostClaim: false,
		Metadata:       true,
		MutableLabels:  true,
		Dependencies:   true,
		ListComments:   true,
		BulkComments:   true,
		Revision:       true,
	}, nil
}

func (f *Files) listAll(ctx context.Context) ([]Task, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(f.dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, &AdapterError{Category: "files", Cause: err}
	}
	var tasks []Task
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		id := strings.TrimSuffix(e.Name(), ".json")
		if !validFilesID(id) {
			continue
		}
		task, err := f.readTask(id)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].ID < tasks[j].ID })
	// Fill in blocker titles from the loaded set.
	byID := make(map[string]Task, len(tasks))
	for _, t := range tasks {
		byID[t.ID] = t
	}
	for i := range tasks {
		for j := range tasks[i].BlockedBy {
			if tasks[i].BlockedBy[j].Title == "" {
				if b, ok := byID[tasks[i].BlockedBy[j].ID]; ok {
					tasks[i].BlockedBy[j].Title = b.Title
				}
			}
		}
	}
	return tasks, nil
}

func (f *Files) List(ctx context.Context, query ListQuery) ([]Task, error) {
	tasks, err := f.listAll(ctx)
	if err != nil {
		return nil, err
	}
	out := filterTasks(tasks, query)
	if query.IncludeComments {
		// Comments are stored in the task file itself, so they are already
		// present; nothing extra to hydrate.
		return out, nil
	}
	for i := range out {
		out[i].Comments = nil
	}
	return out, nil
}

func (f *Files) Ready(ctx context.Context, query ListQuery) ([]Task, error) {
	if len(query.Statuses) == 0 {
		query.Statuses = []Status{StatusOpen}
	}
	tasks, err := f.listAll(ctx)
	if err != nil {
		return nil, err
	}
	out := filterTasks(tasks, query)
	byID := make(map[string]Task, len(tasks))
	for _, t := range tasks {
		byID[t.ID] = t
	}
	ready := out[:0]
	for _, t := range out {
		blocked := false
		for _, dep := range t.BlockedBy {
			if b, ok := byID[dep.ID]; ok && b.Status != StatusClosed {
				blocked = true
				break
			}
		}
		if !blocked {
			ready = append(ready, t)
		}
	}
	if query.IncludeComments {
		return ready, nil
	}
	for i := range ready {
		ready[i].Comments = nil
	}
	return ready, nil
}

func (f *Files) Get(ctx context.Context, id string) (Task, error) {
	if err := ctx.Err(); err != nil {
		return Task{}, err
	}
	task, err := f.readTask(id)
	if err != nil {
		return Task{}, err
	}
	// Enrich blocker titles when the stored ref lacks one.
	for i := range task.BlockedBy {
		if task.BlockedBy[i].Title == "" {
			if b, err := f.readTask(task.BlockedBy[i].ID); err == nil {
				task.BlockedBy[i].Title = b.Title
			}
		}
	}
	return task, nil
}

func (f *Files) Create(ctx context.Context, input CreateInput) (Task, error) {
	if err := f.checkReadOnly("Create"); err != nil {
		return Task{}, err
	}
	if strings.TrimSpace(input.Title) == "" {
		return Task{}, fmt.Errorf("%w: title is required", ErrInvalidConfig)
	}
	now := time.Now().UTC()
	f.mu.Lock()
	defer f.mu.Unlock()
	unlock, err := lockFilesDir(f.dir)
	if err != nil {
		return Task{}, &AdapterError{Category: "files", Cause: err}
	}
	defer unlock()
	var id string
	for {
		id = newFilesID(now)
		if _, err := os.Stat(f.path(id)); errors.Is(err, os.ErrNotExist) {
			break
		}
	}
	priority := 0
	if input.Priority != nil {
		priority = *input.Priority
	}
	task := Task{
		ID:          id,
		Title:       input.Title,
		Description: input.Description,
		Type:        input.Type,
		Priority:    priority,
		Assignee:    input.Assignee,
		Labels:      normalizeLabels(input.Labels),
		Status:      StatusOpen,
		Revision:    "1",
		CreatedAt:   &now,
		UpdatedAt:   &now,
	}
	if len(input.Metadata) > 0 {
		task.Metadata = make(map[string]string, len(input.Metadata))
		for k, v := range input.Metadata {
			task.Metadata[k] = v
		}
	}
	if err := f.writeTask(task); err != nil {
		return Task{}, &AdapterError{Category: "files", Cause: err}
	}
	return task, nil
}

func newFilesID(now time.Time) string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err == nil {
		return fmt.Sprintf("task-%d-%s", now.UnixNano(), hex.EncodeToString(b[:]))
	}
	return fmt.Sprintf("task-%d-%d", now.UnixNano(), os.Getpid())
}

func (f *Files) Update(ctx context.Context, id string, input UpdateInput) (Task, error) {
	if err := f.checkReadOnly("Update"); err != nil {
		return Task{}, err
	}
	if input.Status != nil {
		if err := validateStatusInput(*input.Status); err != nil {
			return Task{}, err
		}
	}
	if input.Title != nil && strings.TrimSpace(*input.Title) == "" {
		return Task{}, fmt.Errorf("%w: title must not be empty", ErrInvalidConfig)
	}
	if input.Title == nil && input.Description == nil && input.Status == nil &&
		input.Priority == nil && input.Assignee == nil && !input.ClearDefer && input.DeferUntil == nil {
		return f.Get(ctx, id)
	}
	return f.mutate(ctx, id, func(task *Task) error {
		if input.Title != nil {
			task.Title = *input.Title
		}
		if input.Description != nil {
			task.Description = *input.Description
		}
		if input.Status != nil {
			task.Status = *input.Status
		}
		if input.Priority != nil {
			task.Priority = *input.Priority
		}
		if input.Assignee != nil {
			task.Assignee = *input.Assignee
		}
		if input.ClearDefer {
			task.DeferUntil = nil
		} else if input.DeferUntil != nil {
			t := input.DeferUntil.UTC()
			task.DeferUntil = &t
		}
		return nil
	})
}

func (f *Files) Claim(ctx context.Context, id string) (Task, error) {
	if err := f.checkReadOnly("Claim"); err != nil {
		return Task{}, err
	}
	return f.mutate(ctx, id, func(task *Task) error {
		if task.Status != StatusOpen {
			return &LostRaceError{ID: id, Owner: task.Assignee}
		}
		task.Status = StatusInProgress
		task.Assignee = f.actor
		return nil
	})
}

func (f *Files) Release(ctx context.Context, id string) error {
	if err := f.checkReadOnly("Release"); err != nil {
		return err
	}
	_, err := f.mutate(ctx, id, func(task *Task) error {
		if task.Status != StatusInProgress || task.Assignee != f.actor {
			return fmt.Errorf("%w: task %s is %s (assignee %q)", ErrNotOwner, id, task.Status, task.Assignee)
		}
		task.Status = StatusOpen
		task.Assignee = ""
		return nil
	})
	return err
}

func (f *Files) Heartbeat(ctx context.Context, id string) error {
	if err := f.checkReadOnly("Heartbeat"); err != nil {
		return err
	}
	_, err := f.mutate(ctx, id, func(task *Task) error {
		if task.Status != StatusInProgress || task.Assignee != f.actor {
			return fmt.Errorf("%w: task %s is %s (assignee %q)", ErrNotOwner, id, task.Status, task.Assignee)
		}
		return nil // mutate bumps UpdatedAt/Revision
	})
	return err
}

func (f *Files) Close(ctx context.Context, id string, input CloseInput) error {
	if err := f.checkReadOnly("Close"); err != nil {
		return err
	}
	_, err := f.mutate(ctx, id, func(task *Task) error {
		if input.IfAssignee != "" && task.Assignee != input.IfAssignee {
			return &LostRaceError{ID: id, Owner: task.Assignee}
		}
		if task.Status == StatusClosed {
			return errAlreadyClosed
		}
		task.Status = StatusClosed
		task.CloseReason = input.Reason
		now := time.Now().UTC()
		task.ClosedAt = &now
		return nil
	})
	if errors.Is(err, errAlreadyClosed) {
		return nil
	}
	return err
}

var errAlreadyClosed = errors.New("already closed")

func (f *Files) AddDependency(ctx context.Context, id, dependsOnID string) error {
	if err := f.checkReadOnly("AddDependency"); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	unlock, err := lockFilesDir(f.dir)
	if err != nil {
		return &AdapterError{Category: "files", Cause: err}
	}
	defer unlock()
	task, err := f.readTask(id)
	if err != nil {
		return err
	}
	blocker, err := f.readTask(dependsOnID)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(task.BlockedBy, func(d DependencyRef) bool { return d.ID == dependsOnID }) {
		return nil
	}
	task.BlockedBy = append(task.BlockedBy, DependencyRef{ID: dependsOnID, Title: blocker.Title, Type: "blocks"})
	bumpRevision(&task)
	return f.writeTask(task)
}

func (f *Files) RemoveDependency(ctx context.Context, id, dependsOnID string) error {
	if err := f.checkReadOnly("RemoveDependency"); err != nil {
		return err
	}
	_, err := f.mutate(ctx, id, func(task *Task) error {
		idx := slices.IndexFunc(task.BlockedBy, func(d DependencyRef) bool { return d.ID == dependsOnID })
		if idx < 0 {
			return fmt.Errorf("%w: %s does not depend on %s", ErrNotFound, id, dependsOnID)
		}
		task.BlockedBy = slices.Delete(task.BlockedBy, idx, idx+1)
		return nil
	})
	return err
}

func (f *Files) Dependencies(ctx context.Context, id string) ([]DependencyRef, error) {
	task, err := f.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return task.BlockedBy, nil
}

func (f *Files) AddLabel(ctx context.Context, id, label string) error {
	if err := f.checkReadOnly("AddLabel"); err != nil {
		return err
	}
	if err := validateLabelArg(label); err != nil {
		return err
	}
	_, err := f.mutate(ctx, id, func(task *Task) error {
		if !slices.Contains(task.Labels, label) {
			task.Labels = append(task.Labels, label)
		}
		return nil
	})
	return err
}

func (f *Files) RemoveLabel(ctx context.Context, id, label string) error {
	if err := f.checkReadOnly("RemoveLabel"); err != nil {
		return err
	}
	if err := validateLabelArg(label); err != nil {
		return err
	}
	_, err := f.mutate(ctx, id, func(task *Task) error {
		task.Labels = slices.DeleteFunc(task.Labels, func(s string) bool { return s == label })
		return nil
	})
	return err
}

func (f *Files) AddComment(ctx context.Context, id, body string) error {
	if err := f.checkReadOnly("AddComment"); err != nil {
		return err
	}
	if err := validateCommentBody(body); err != nil {
		return err
	}
	_, err := f.mutate(ctx, id, func(task *Task) error {
		task.Comments = append(task.Comments, Comment{
			IssueID:   id,
			Author:    f.actor,
			Body:      body,
			CreatedAt: func() *time.Time { t := time.Now().UTC(); return &t }(),
		})
		return nil
	})
	return err
}

func (f *Files) Comments(ctx context.Context, id string) ([]Comment, error) {
	task, err := f.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return task.Comments, nil
}

func (f *Files) GetMetadata(ctx context.Context, id, key string) (string, error) {
	task, err := f.Get(ctx, id)
	if err != nil {
		return "", err
	}
	return task.Metadata[key], nil
}

func (f *Files) SetMetadata(ctx context.Context, id, key, value string) error {
	if err := f.checkReadOnly("SetMetadata"); err != nil {
		return err
	}
	_, err := f.mutate(ctx, id, func(task *Task) error {
		if task.Metadata == nil {
			task.Metadata = map[string]string{}
		}
		task.Metadata[key] = value
		return nil
	})
	return err
}

func (f *Files) Revision(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	entries, err := os.ReadDir(f.dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "empty", nil
		}
		return "", &AdapterError{Category: "files", Cause: err}
	}
	h := sha256.New()
	var names []string
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		names = append(names, e.Name())
	}
	sort.Strings(names)
	for _, name := range names {
		data, err := os.ReadFile(filepath.Join(f.dir, name))
		if err != nil {
			return "", &AdapterError{Category: "files", Cause: err}
		}
		_, _ = h.Write([]byte(name))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write(data)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
