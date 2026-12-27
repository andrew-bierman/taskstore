package taskstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"
)

const commandProtocolVersion = 1

// Command implements TaskStore over taskstore command protocol v1 (JSON over stdio).
type Command struct {
	argv           []string
	dir            string
	actor          string
	timeout        time.Duration
	readOnly       bool
	env            envPolicy
	maxOutputBytes int
}

var (
	_ TaskStore  = (*Command)(nil)
	_ Revisioner = (*Command)(nil)
)

// NewCommand validates and resolves the configured command executable without invoking it.
func NewCommand(cfg Config) (*Command, error) {
	resolved := ResolveConfig(cfg)
	env, err := newEnvPolicy(resolved)
	if err != nil {
		return nil, err
	}
	if len(resolved.Command) == 0 || strings.TrimSpace(resolved.Command[0]) == "" {
		return nil, fmt.Errorf("%w: command adapter requires non-empty command", ErrInvalidConfig)
	}
	for _, arg := range resolved.Command {
		if strings.ContainsRune(arg, 0) {
			return nil, fmt.Errorf("%w: command arguments must not contain NUL", ErrInvalidConfig)
		}
	}
	exe := resolved.Command[0]
	if strings.ContainsRune(exe, filepath.Separator) && !filepath.IsAbs(exe) {
		abs, err := filepath.Abs(filepath.Join(resolved.Path, exe))
		if err != nil {
			return nil, fmt.Errorf("%w: resolve command %q: %v", ErrInvalidConfig, exe, err)
		}
		exe = abs
	}
	bin, err := resolveBinaryWithEnv(exe, exe, env)
	if err != nil {
		return nil, err
	}
	argv := append([]string{bin}, resolved.Command[1:]...)
	return &Command{
		argv:           argv,
		dir:            resolved.Path,
		actor:          resolved.Actor,
		timeout:        resolved.Timeout,
		readOnly:       resolved.ReadOnly,
		env:            env,
		maxOutputBytes: resolved.MaxOutputBytes,
	}, nil
}

func isCommandReadOnlyMethod(method string) bool {
	switch method {
	case "capabilities", "dispatchable", "get_metadata", "revision":
		return true
	default:
		return false
	}
}

type rpcRequest[P any] struct {
	Version int    `json:"version"`
	Method  string `json:"method"`
	Actor   string `json:"actor"`
	Params  P      `json:"params"`
}

type rpcError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	Version int             `json:"version"`
	Result  json.RawMessage `json:"result"`
	Error   *rpcError       `json:"error"`
}

type rpcIssue struct {
	ID                 string            `json:"ID"`
	Title              string            `json:"Title"`
	Description        string            `json:"Description"`
	Design             string            `json:"Design"`
	Notes              string            `json:"Notes"`
	AcceptanceCriteria string            `json:"AcceptanceCriteria"`
	Status             string            `json:"Status"`
	State              string            `json:"State"`
	Type               string            `json:"Type"`
	Priority           int               `json:"Priority"`
	Assignee           string            `json:"Assignee"`
	Labels             []string          `json:"Labels"`
	Metadata           map[string]string `json:"Metadata"`
	Revision           string            `json:"Revision"`
	CreatedAt          string            `json:"CreatedAt"`
	UpdatedAt          string            `json:"UpdatedAt"`
	BlockedBy          []struct {
		ID    string `json:"ID"`
		Title string `json:"Title"`
	} `json:"BlockedBy"`
}

func (r rpcIssue) toTask() Task {
	t := Task{
		ID:                 r.ID,
		Title:              r.Title,
		Description:        r.Description,
		Design:             r.Design,
		Notes:              r.Notes,
		AcceptanceCriteria: r.AcceptanceCriteria,
		Status:             normalizeStatus(r.Status),
		State:              r.State,
		Type:               r.Type,
		Priority:           r.Priority,
		Assignee:           r.Assignee,
		Labels:             normalizeLabels(r.Labels),
		Metadata:           r.Metadata,
		Revision:           r.Revision,
		CreatedAt:          parseFlexibleTime(r.CreatedAt),
		UpdatedAt:          parseFlexibleTime(r.UpdatedAt),
	}
	for _, b := range r.BlockedBy {
		if b.ID != "" {
			t.BlockedBy = append(t.BlockedBy, DependencyRef{ID: b.ID, Title: b.Title, Type: "blocks"})
		}
	}
	return t
}

func rpcCall[R, P any](ctx context.Context, c *Command, method string, params P) (R, error) {
	var out R
	if c.readOnly && !isCommandReadOnlyMethod(method) {
		return out, fmt.Errorf("%w: command %s", ErrReadOnly, method)
	}
	payload, err := json.Marshal(rpcRequest[P]{
		Version: commandProtocolVersion,
		Method:  method,
		Actor:   c.actor,
		Params:  params,
	})
	if err != nil {
		return out, err
	}
	stdout, stderr, _, err := runSubprocessWithOptions(ctx, subprocessOptions{
		dir:            c.dir,
		env:            c.env,
		maxOutputBytes: c.maxOutputBytes,
		timeout:        c.timeout,
	}, c.argv[0], c.argv[1:], append(payload, '\n'))
	if err != nil {
		return out, &AdapterError{
			Category: "tracker_request",
			Cause:    fmt.Errorf("command %s: %w (%s)", method, err, strings.TrimSpace(string(stderr))),
		}
	}
	var resp rpcResponse
	if err := json.Unmarshal(bytes.TrimSpace(stdout), &resp); err != nil {
		return out, &AdapterError{Category: "tracker_response", Cause: fmt.Errorf("decode %s response: %w", method, err)}
	}
	if resp.Version != commandProtocolVersion {
		return out, &AdapterError{
			Category: "tracker_response",
			Cause:    fmt.Errorf("command %s: protocol version %d, expected %d", method, resp.Version, commandProtocolVersion),
		}
	}
	if resp.Error != nil {
		return out, mapProtocolError(resp.Error.Code, resp.Error.Message)
	}
	if len(resp.Result) == 0 {
		return out, nil
	}
	if err := json.Unmarshal(resp.Result, &out); err != nil {
		return out, &AdapterError{Category: "tracker_response", Cause: fmt.Errorf("decode %s result: %w", method, err)}
	}
	return out, nil
}

// rpcIssueCall runs a method whose result must be an Issue. A response without
// an ID is a protocol violation, not an open, unclaimed task.
func rpcIssueCall(ctx context.Context, c *Command, method string, params any) (Task, error) {
	raw, err := rpcCall[rpcIssue](ctx, c, method, params)
	if err != nil {
		return Task{}, err
	}
	if strings.TrimSpace(raw.ID) == "" {
		return Task{}, &AdapterError{Category: "tracker_response", Cause: fmt.Errorf("command %s returned an issue without an ID", method)}
	}
	return raw.toTask(), nil
}

// dispatchable runs the dispatchable method. A null result is an empty list; an
// omitted one is a protocol violation, not an empty store.
func (c *Command) dispatchable(ctx context.Context, query rpcQuery) ([]rpcIssue, error) {
	raw, err := rpcCall[json.RawMessage](ctx, c, "dispatchable", map[string]any{"query": query})
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, &AdapterError{Category: "tracker_response", Cause: errors.New("command dispatchable response has no result")}
	}
	var issues []rpcIssue
	if err := json.Unmarshal(raw, &issues); err != nil {
		return nil, &AdapterError{Category: "tracker_response", Cause: fmt.Errorf("decode dispatchable result: %w", err)}
	}
	return issues, nil
}

type rpcQuery struct {
	Statuses      []string          `json:"Statuses,omitempty"`
	IDs           []string          `json:"IDs,omitempty"`
	Metadata      map[string]string `json:"Metadata,omitempty"`
	Labels        []string          `json:"Labels,omitempty"`
	Unlimited     bool              `json:"Unlimited,omitempty"`
	IncludeClosed bool              `json:"IncludeClosed,omitempty"`
}

func toRPCQuery(q ListQuery) rpcQuery {
	statuses := make([]string, 0, len(q.Statuses))
	for _, s := range q.Statuses {
		statuses = append(statuses, string(s))
	}
	return rpcQuery{
		Statuses:      statuses,
		IDs:           q.IDs,
		Metadata:      q.Metadata,
		Labels:        q.Labels,
		Unlimited:     q.Limit <= 0,
		IncludeClosed: q.includesClosed(),
	}
}

type rpcCapabilities struct {
	RenameTask     bool  `json:"rename_task"`
	MoveTask       bool  `json:"move_task"`
	DeleteTask     bool  `json:"delete_task"`
	AtomicClaim    bool  `json:"atomic_claim"`
	CrossHostClaim bool  `json:"cross_host_claim"`
	Metadata       *bool `json:"metadata"`
	MutableLabels  *bool `json:"mutable_labels"`
	Revision       bool  `json:"revision"`
}

// Capabilities queries the command adapter's capabilities method and clamps
// the result to taskstore command protocol v1 bounds: Dependencies,
// ListComments, and BulkComments are always false (protocol v1 does not define
// those RPCs), MutableLabels requires MoveTask (defaulting to MoveTask when
// omitted by a legacy 5-key v1 adapter), and Metadata defaults to true when omitted.
func (c *Command) Capabilities(ctx context.Context) (Capabilities, error) {
	raw, err := rpcCall[rpcCapabilities](ctx, c, "capabilities", struct{}{})
	if err != nil {
		return Capabilities{}, err
	}
	caps := Capabilities{
		RenameTask:     raw.RenameTask,
		MoveTask:       raw.MoveTask,
		DeleteTask:     raw.DeleteTask,
		AtomicClaim:    raw.AtomicClaim,
		CrossHostClaim: raw.CrossHostClaim,
		Metadata:       true,
		MutableLabels:  raw.MoveTask,
		Dependencies:   false,
		ListComments:   false,
		Revision:       raw.Revision,
	}
	if raw.Metadata != nil {
		caps.Metadata = *raw.Metadata
	}
	if raw.MutableLabels != nil {
		caps.MutableLabels = *raw.MutableLabels && caps.MoveTask
	}
	return caps, nil
}

// Revision queries the command adapter's optional "revision" RPC method.
// Adapters that do not implement revision return an "unsupported" protocol
// error, which maps to ErrUnsupported.
func (c *Command) Revision(ctx context.Context) (string, error) {
	raw, err := rpcCall[json.RawMessage](ctx, c, "revision", struct{}{})
	if err != nil {
		return "", err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", &AdapterError{
			Category: "tracker_response",
			Cause:    errors.New("command revision returned empty token"),
		}
	}
	var token string
	switch trimmed[0] {
	case '"':
		if err := json.Unmarshal(trimmed, &token); err != nil {
			return "", &AdapterError{Category: "tracker_response", Cause: fmt.Errorf("decode revision result: %w", err)}
		}
	case '{':
		var obj struct {
			Revision string `json:"revision"`
		}
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			return "", &AdapterError{Category: "tracker_response", Cause: fmt.Errorf("decode revision result: %w", err)}
		}
		token = obj.Revision
	default:
		return "", &AdapterError{Category: "tracker_response", Cause: errors.New("decode revision result: expected JSON string or object")}
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return "", &AdapterError{
			Category: "tracker_response",
			Cause:    errors.New("command revision returned empty token"),
		}
	}
	return token, nil
}

// List queries tasks via dispatchable. It returns ErrUnsupported when
// query.IncludeComments is true because protocol v1 does not support listing comments.
func (c *Command) List(ctx context.Context, query ListQuery) ([]Task, error) {
	if query.IncludeComments {
		return nil, fmt.Errorf("%w: command protocol v1 does not support listing comments", ErrUnsupported)
	}
	raws, err := c.dispatchable(ctx, toRPCQuery(query))
	if err != nil {
		return nil, err
	}
	tasks := make([]Task, 0, len(raws))
	for _, r := range raws {
		tasks = append(tasks, r.toTask())
	}
	return filterTasks(tasks, query), nil
}

// Ready queries ready tasks via dispatchable with StatusOpen.
func (c *Command) Ready(ctx context.Context, query ListQuery) ([]Task, error) {
	if len(query.Statuses) == 0 {
		query.Statuses = []Status{StatusOpen}
	}
	return c.List(ctx, query)
}

// Get fetches a single task by ID.
func (c *Command) Get(ctx context.Context, id string) (Task, error) {
	raws, err := c.dispatchable(ctx, rpcQuery{IDs: []string{id}, IncludeClosed: true, Unlimited: true})
	if err != nil {
		return Task{}, err
	}
	for _, r := range raws {
		if r.ID == id {
			return r.toTask(), nil
		}
	}
	return Task{}, fmt.Errorf("%w: %s", ErrNotFound, id)
}

// Create creates a task via create_task. Protocol v1 create_task accepts Title,
// Labels, and the optional Description, Type, Priority, and Assignee (each sent
// only when set), plus Metadata (written via put_metadata after creation).
func (c *Command) Create(ctx context.Context, input CreateInput) (Task, error) {
	if c.readOnly {
		return Task{}, fmt.Errorf("%w: Create", ErrReadOnly)
	}
	if strings.TrimSpace(input.Title) == "" {
		return Task{}, fmt.Errorf("%w: title is required", ErrInvalidConfig)
	}
	params := map[string]any{
		"title":  input.Title,
		"labels": input.Labels,
	}
	if input.Description != "" {
		params["description"] = input.Description
	}
	if input.Type != "" {
		params["type"] = input.Type
	}
	if input.Priority != nil {
		params["priority"] = *input.Priority
	}
	if input.Assignee != "" {
		params["assignee"] = input.Assignee
	}
	task, err := rpcIssueCall(ctx, c, "create_task", params)
	if err != nil {
		return Task{}, err
	}
	for k, v := range input.Metadata {
		if err := c.SetMetadata(ctx, task.ID, k, v); err != nil {
			return task, err
		}
		if task.Metadata == nil {
			task.Metadata = make(map[string]string, len(input.Metadata))
		}
		task.Metadata[k] = v
	}
	return task, nil
}

// currentGuards reads the task's current status and assignee so guarded
// mutations send the state the caller observed instead of a hardcoded
// invariant. The read is a dispatchable call; a failed read (for example
// ErrNotFound) propagates unchanged and no mutation is attempted.
func (c *Command) currentGuards(ctx context.Context, id string) (string, string, error) {
	cur, err := c.Get(ctx, id)
	if err != nil {
		return "", "", err
	}
	return string(cur.Status), cur.Assignee, nil
}

// Update applies supported protocol v1 mutations (title via rename_task and
// defer via defer). Setting unsupported fields (including ClearDefer) returns
// ErrUnsupported, and a no-op Update returns the current task via Get.
// rename_task is guarded with the task's current status and assignee, so it
// fails with ErrLostRace only when the task changed between the guard read and
// the write.
func (c *Command) Update(ctx context.Context, id string, input UpdateInput) (Task, error) {
	if c.readOnly {
		return Task{}, fmt.Errorf("%w: Update", ErrReadOnly)
	}
	if input.Description != nil || input.Status != nil || input.Priority != nil || input.Assignee != nil || input.ClearDefer {
		return Task{}, fmt.Errorf("%w: command protocol v1 only supports title and defer updates", ErrUnsupported)
	}
	if input.Title != nil && strings.TrimSpace(*input.Title) == "" {
		return Task{}, fmt.Errorf("%w: title must not be empty", ErrInvalidConfig)
	}
	if input.Title == nil && input.DeferUntil == nil {
		return c.Get(ctx, id)
	}
	if input.Title != nil {
		ifStatus, ifAssignee, err := c.currentGuards(ctx, id)
		if err != nil {
			return Task{}, err
		}
		if _, err := rpcCall[map[string]any](ctx, c, "rename_task", map[string]any{
			"id":          id,
			"title":       *input.Title,
			"if_status":   ifStatus,
			"if_assignee": ifAssignee,
		}); err != nil {
			return Task{}, err
		}
	}
	if input.DeferUntil != nil {
		if _, err := rpcCall[map[string]any](ctx, c, "defer", map[string]any{
			"id":     id,
			"until":  input.DeferUntil.UTC().Format(time.RFC3339),
			"reason": "deferred",
		}); err != nil {
			return Task{}, err
		}
	}
	return c.Get(ctx, id)
}

// Claim atomically claims a task via claim.
func (c *Command) Claim(ctx context.Context, id string) (Task, error) {
	if c.readOnly {
		return Task{}, fmt.Errorf("%w: Claim", ErrReadOnly)
	}
	return rpcIssueCall(ctx, c, "claim", map[string]any{"id": id})
}

// Release releases a claimed task via release.
func (c *Command) Release(ctx context.Context, id string) error {
	if c.readOnly {
		return fmt.Errorf("%w: Release", ErrReadOnly)
	}
	_, err := rpcCall[map[string]any](ctx, c, "release", map[string]any{"id": id})
	return err
}

// Heartbeat renews a claim lease via heartbeat.
func (c *Command) Heartbeat(ctx context.Context, id string) error {
	if c.readOnly {
		return fmt.Errorf("%w: Heartbeat", ErrReadOnly)
	}
	_, err := rpcCall[map[string]any](ctx, c, "heartbeat", map[string]any{"id": id})
	return err
}

// Close closes a task via close.
func (c *Command) Close(ctx context.Context, id string, input CloseInput) error {
	if c.readOnly {
		return fmt.Errorf("%w: Close", ErrReadOnly)
	}
	_, err := rpcCall[map[string]any](ctx, c, "close", map[string]any{
		"id":          id,
		"if_assignee": input.IfAssignee,
		"reason":      input.Reason,
	})
	return err
}

// AddDependency returns ErrUnsupported in protocol v1.
func (c *Command) AddDependency(ctx context.Context, id, dependsOnID string) error {
	if c.readOnly {
		return fmt.Errorf("%w: AddDependency", ErrReadOnly)
	}
	return fmt.Errorf("%w: add dependency", ErrUnsupported)
}

// RemoveDependency returns ErrUnsupported in protocol v1.
func (c *Command) RemoveDependency(ctx context.Context, id, dependsOnID string) error {
	if c.readOnly {
		return fmt.Errorf("%w: RemoveDependency", ErrReadOnly)
	}
	return fmt.Errorf("%w: remove dependency", ErrUnsupported)
}

// Dependencies returns BlockedBy references from Get.
func (c *Command) Dependencies(ctx context.Context, id string) ([]DependencyRef, error) {
	t, err := c.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return t.BlockedBy, nil
}

// AddLabel adds a label via move_task, guarded by the task's current status
// and assignee.
func (c *Command) AddLabel(ctx context.Context, id, label string) error {
	if c.readOnly {
		return fmt.Errorf("%w: AddLabel", ErrReadOnly)
	}
	if strings.TrimSpace(label) == "" {
		return fmt.Errorf("%w: label must not be empty", ErrInvalidConfig)
	}
	ifStatus, ifAssignee, err := c.currentGuards(ctx, id)
	if err != nil {
		return err
	}
	_, err = rpcCall[map[string]any](ctx, c, "move_task", map[string]any{
		"id":            id,
		"label":         label,
		"remove_labels": []string{},
		"if_status":     ifStatus,
		"if_assignee":   ifAssignee,
	})
	return err
}

// RemoveLabel removes a label via move_task, guarded by the task's current
// status and assignee.
func (c *Command) RemoveLabel(ctx context.Context, id, label string) error {
	if c.readOnly {
		return fmt.Errorf("%w: RemoveLabel", ErrReadOnly)
	}
	if strings.TrimSpace(label) == "" {
		return fmt.Errorf("%w: label must not be empty", ErrInvalidConfig)
	}
	ifStatus, ifAssignee, err := c.currentGuards(ctx, id)
	if err != nil {
		return err
	}
	_, err = rpcCall[map[string]any](ctx, c, "move_task", map[string]any{
		"id":            id,
		"label":         "",
		"remove_labels": []string{label},
		"if_status":     ifStatus,
		"if_assignee":   ifAssignee,
	})
	return err
}

// AddComment appends a comment via comment.
func (c *Command) AddComment(ctx context.Context, id, body string) error {
	if c.readOnly {
		return fmt.Errorf("%w: AddComment", ErrReadOnly)
	}
	if err := validateCommentBody(body); err != nil {
		return err
	}
	_, err := rpcCall[map[string]any](ctx, c, "comment", map[string]any{"id": id, "body": body})
	return err
}

// Comments returns ErrUnsupported because protocol v1 does not define a comment-list method.
func (c *Command) Comments(ctx context.Context, id string) ([]Comment, error) {
	return nil, fmt.Errorf("%w: list comments", ErrUnsupported)
}

// GetMetadata reads metadata via get_metadata.
func (c *Command) GetMetadata(ctx context.Context, id, key string) (string, error) {
	return rpcCall[string](ctx, c, "get_metadata", map[string]any{"id": id, "key": key})
}

// SetMetadata writes metadata via put_metadata.
func (c *Command) SetMetadata(ctx context.Context, id, key, value string) error {
	if c.readOnly {
		return fmt.Errorf("%w: SetMetadata", ErrReadOnly)
	}
	_, err := rpcCall[map[string]any](ctx, c, "put_metadata", map[string]any{"id": id, "key": key, "value": value})
	return err
}
