package taskstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// TK implements TaskStore by shelling out to the wedow/ticket (tk) CLI.
type TK struct {
	bin            string
	dir            string
	actor          string
	timeout        time.Duration
	readOnly       bool
	env            envPolicy
	maxOutputBytes int
	cliArgs        []string
}

var (
	_ TaskStore  = (*TK)(nil)
	_ Revisioner = (*TK)(nil)
)

// NewTK constructs a TK adapter after locating the tk executable.
func NewTK(cfg Config) (*TK, error) {
	resolved := ResolveConfig(cfg)
	if err := validateCLIArgs(resolved); err != nil {
		return nil, err
	}
	env, err := newEnvPolicy(resolved)
	if err != nil {
		return nil, err
	}
	bin, err := resolveBinaryWithEnv(resolved.Binary, "tk", env)
	if err != nil {
		return nil, err
	}
	return &TK{
		bin:            bin,
		dir:            resolved.Path,
		actor:          resolved.Actor,
		timeout:        resolved.Timeout,
		readOnly:       resolved.ReadOnly,
		env:            env,
		maxOutputBytes: resolved.MaxOutputBytes,
		cliArgs:        resolved.CLIArgs,
	}, nil
}

func (t *TK) subprocOpts() subprocessOptions {
	return subprocessOptions{
		dir:            t.dir,
		env:            t.env,
		maxOutputBytes: t.maxOutputBytes,
		timeout:        t.timeout,
	}
}

func isTKReadOnlyArgs(args []string) bool {
	if len(args) == 0 {
		return false
	}
	switch args[0] {
	case "help", "ready", "blocked", "closed", "show":
		return true
	default:
		return false
	}
}

func (t *TK) run(ctx context.Context, args ...string) (string, error) {
	if t.readOnly && !isTKReadOnlyArgs(args) {
		return "", fmt.Errorf("%w: tk %s", ErrReadOnly, strings.Join(args, " "))
	}
	// Config.CLIArgs is applied here, at final argv assembly, so the read-only
	// allow-list above keeps inspecting the adapter's own args only. tk passes
	// no adapter-owned flags, so the extra arguments are appended at the end.
	fullArgs := args
	if len(t.cliArgs) > 0 {
		fullArgs = make([]string, 0, len(args)+len(t.cliArgs))
		fullArgs = append(fullArgs, args...)
		fullArgs = append(fullArgs, t.cliArgs...)
	}
	stdout, stderr, exitCode, err := runSubprocessWithOptions(ctx, t.subprocOpts(), t.bin, fullArgs, nil)
	if err == nil {
		return string(stdout), nil
	}
	if ctx.Err() != nil {
		return "", &AdapterError{Category: "tk_cli", Cause: ctx.Err()}
	}
	if errors.Is(err, context.DeadlineExceeded) || exitCode < 0 {
		return "", &AdapterError{Category: "tk_cli", Cause: err}
	}
	msg := strings.ToLower(strings.TrimSpace(string(stderr) + " " + string(stdout) + " " + err.Error()))
	if strings.Contains(msg, "not found") || strings.Contains(msg, "no ticket") {
		return "", fmt.Errorf("%w: %s", ErrNotFound, msg)
	}
	return "", &AdapterError{Category: "tk_cli", Cause: fmt.Errorf("%w: %s", err, strings.TrimSpace(msg))}
}

type tkFrontmatter struct {
	ID       string   `yaml:"id"`
	Status   string   `yaml:"status"`
	Deps     []string `yaml:"deps"`
	Links    []string `yaml:"links"`
	Created  string   `yaml:"created"`
	Type     string   `yaml:"type"`
	Priority int      `yaml:"priority"`
	Assignee string   `yaml:"assignee"`
	Tags     []string `yaml:"tags"`
}

func parseTKShow(raw string) (Task, []Comment, error) {
	raw = strings.ReplaceAll(raw, "\r\n", "\n")
	const sep = "---\n"
	idx := strings.Index(raw, sep)
	if idx == -1 {
		return Task{}, nil, fmt.Errorf("tk show output missing frontmatter")
	}
	rest := raw[idx+len(sep):]
	end := strings.Index(rest, "\n---\n")
	if end == -1 {
		return Task{}, nil, fmt.Errorf("tk show output missing closing frontmatter")
	}
	fmText := rest[:end]
	body := strings.TrimSpace(rest[end+len("\n---\n"):])

	var fm tkFrontmatter
	if err := yaml.Unmarshal([]byte(fmText), &fm); err != nil {
		return Task{}, nil, fmt.Errorf("parse tk frontmatter: %w", err)
	}

	title := ""
	desc := body
	var comments []Comment

	if strings.HasPrefix(body, "# ") {
		if nl := strings.IndexByte(body, '\n'); nl != -1 {
			title = strings.TrimSpace(body[2:nl])
			desc = strings.TrimSpace(body[nl+1:])
		} else {
			title = strings.TrimSpace(body[2:])
			desc = ""
		}
	}

	if notesIdx := strings.Index(desc, "\n## Notes\n"); notesIdx != -1 || strings.HasPrefix(desc, "## Notes\n") {
		var notesSection string
		if strings.HasPrefix(desc, "## Notes\n") {
			notesSection = strings.TrimSpace(desc[len("## Notes\n"):])
			desc = ""
		} else {
			notesSection = strings.TrimSpace(desc[notesIdx+len("\n## Notes\n"):])
			desc = strings.TrimSpace(desc[:notesIdx])
		}
		for _, chunk := range strings.Split(notesSection, "\n\n") {
			chunk = strings.TrimSpace(chunk)
			if chunk == "" {
				continue
			}
			comments = append(comments, Comment{IssueID: fm.ID, Body: chunk})
		}
	}

	deps := make([]DependencyRef, 0, len(fm.Deps))
	for _, d := range fm.Deps {
		if d = strings.TrimSpace(d); d != "" {
			deps = append(deps, DependencyRef{ID: d, Type: "blocks"})
		}
	}

	task := Task{
		ID:          fm.ID,
		Title:       title,
		Description: desc,
		Status:      normalizeStatus(fm.Status),
		State:       fm.Status,
		Type:        fm.Type,
		Priority:    fm.Priority,
		Assignee:    fm.Assignee,
		Labels:      normalizeLabels(fm.Tags),
		BlockedBy:   deps,
		CreatedAt:   parseFlexibleTime(fm.Created),
	}
	return task, comments, nil
}

func parseTKListingIDs(out string) []string {
	var ids []string
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		id := strings.TrimSpace(fields[0])
		if id != "" && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	return ids
}

// Capabilities reports supported optional operations for tk.
func (t *TK) Capabilities(ctx context.Context) (Capabilities, error) {
	if _, _, _, err := runSubprocessWithOptions(ctx, t.subprocOpts(), t.bin, []string{"help"}, nil); err != nil {
		return Capabilities{}, &AdapterError{Category: "tk_cli", Cause: err}
	}
	return Capabilities{
		Dependencies: true,
		ListComments: true,
		BulkComments: true,
		Revision:     true,
	}, nil
}

// Revision returns a cheap store-level revision fingerprint derived directly
// from ticket Markdown file sizes and modification times in .tickets without
// spawning a subprocess.
func (t *TK) Revision(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", &AdapterError{Category: "tk_cli", Cause: err}
	}
	rev, err := computeTKRevisionWithEnv(t.dir, t.env)
	if err != nil {
		return "", &AdapterError{Category: "tk_cli", Cause: err}
	}
	return rev, nil
}

// List returns tasks across ready, blocked, and (when query.IncludeClosed is
// true or query.Statuses contains StatusClosed) closed tickets.
func (t *TK) List(ctx context.Context, query ListQuery) ([]Task, error) {
	cmds := [][]string{{"ready"}, {"blocked"}}
	if query.includesClosed() {
		cmds = append(cmds, []string{"closed", "--limit=1000"})
	}
	var ids []string
	for _, args := range cmds {
		out, err := t.run(ctx, args...)
		if err != nil {
			return nil, err
		}
		for _, id := range parseTKListingIDs(out) {
			if !slices.Contains(ids, id) {
				ids = append(ids, id)
			}
		}
	}
	tasks := make([]Task, 0, len(ids))
	for _, id := range ids {
		task, comments, err := t.getWithComments(ctx, id)
		if err != nil {
			return nil, err
		}
		if query.IncludeComments {
			task.Comments = comments
		}
		tasks = append(tasks, task)
	}
	return filterTasks(tasks, query), nil
}

// Ready returns unblocked tickets from tk ready.
func (t *TK) Ready(ctx context.Context, query ListQuery) ([]Task, error) {
	out, err := t.run(ctx, "ready")
	if err != nil {
		return nil, err
	}
	ids := parseTKListingIDs(out)
	tasks := make([]Task, 0, len(ids))
	for _, id := range ids {
		task, comments, err := t.getWithComments(ctx, id)
		if err != nil {
			return nil, err
		}
		if query.IncludeComments {
			task.Comments = comments
		}
		tasks = append(tasks, task)
	}
	return filterTasks(tasks, query), nil
}

func (t *TK) getWithComments(ctx context.Context, id string) (Task, []Comment, error) {
	out, err := t.run(ctx, "show", id)
	if err != nil {
		return Task{}, nil, err
	}
	return parseTKShow(out)
}

// Get retrieves a ticket via tk show.
func (t *TK) Get(ctx context.Context, id string) (Task, error) {
	task, comments, err := t.getWithComments(ctx, id)
	if err != nil {
		return Task{}, err
	}
	task.Comments = comments
	return task, nil
}

// Create creates a ticket via tk create. It returns ErrUnsupported if
// input.Metadata is non-empty because tk does not support key-value metadata.
func (t *TK) Create(ctx context.Context, input CreateInput) (Task, error) {
	if t.readOnly {
		return Task{}, fmt.Errorf("%w: Create", ErrReadOnly)
	}
	if strings.TrimSpace(input.Title) == "" {
		return Task{}, fmt.Errorf("%w: title is required", ErrInvalidConfig)
	}
	if len(input.Metadata) > 0 {
		return Task{}, fmt.Errorf("%w: tk CLI does not support metadata", ErrUnsupported)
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
		args = append(args, "--tags", strings.Join(input.Labels, ","))
	}
	out, err := t.run(ctx, args...)
	if err != nil {
		return Task{}, err
	}
	id := strings.TrimSpace(out)
	if id == "" {
		return Task{}, fmt.Errorf("tk create returned empty id")
	}
	return t.Get(ctx, id)
}

// Update supports status transitions via tk status; other field edits return ErrUnsupported.
func (t *TK) Update(ctx context.Context, id string, input UpdateInput) (Task, error) {
	if t.readOnly {
		return Task{}, fmt.Errorf("%w: Update", ErrReadOnly)
	}
	if input.Status != nil {
		if err := validateStatusInput(*input.Status); err != nil {
			return Task{}, err
		}
	}
	if input.Title != nil || input.Description != nil || input.Priority != nil || input.Assignee != nil || input.DeferUntil != nil || input.ClearDefer {
		return Task{}, fmt.Errorf("%w: tk CLI only supports status updates", ErrUnsupported)
	}
	if input.Status != nil {
		if _, err := t.run(ctx, "status", id, string(*input.Status)); err != nil {
			return Task{}, err
		}
	}
	return t.Get(ctx, id)
}

// Claim transitions a ticket to in_progress via tk start if it is not already closed or in_progress.
func (t *TK) Claim(ctx context.Context, id string) (Task, error) {
	if t.readOnly {
		return Task{}, fmt.Errorf("%w: Claim", ErrReadOnly)
	}
	cur, err := t.Get(ctx, id)
	if err != nil {
		return Task{}, err
	}
	if cur.Status != StatusOpen {
		return Task{}, &LostRaceError{ID: id, Owner: cur.Assignee}
	}
	if _, err := t.run(ctx, "start", id); err != nil {
		return Task{}, err
	}
	return t.Get(ctx, id)
}

// Release transitions an in_progress ticket back to open via tk reopen.
func (t *TK) Release(ctx context.Context, id string) error {
	if t.readOnly {
		return fmt.Errorf("%w: Release", ErrReadOnly)
	}
	cur, err := t.Get(ctx, id)
	if err != nil {
		return err
	}
	if cur.Status != StatusInProgress {
		return fmt.Errorf("%w: ticket %s is %s", ErrNotOwner, id, cur.Status)
	}
	_, err = t.run(ctx, "reopen", id)
	return err
}

// Heartbeat verifies the ticket is currently in_progress.
func (t *TK) Heartbeat(ctx context.Context, id string) error {
	if t.readOnly {
		return fmt.Errorf("%w: Heartbeat", ErrReadOnly)
	}
	cur, err := t.Get(ctx, id)
	if err != nil {
		return err
	}
	if cur.Status != StatusInProgress {
		return fmt.Errorf("%w: ticket %s is %s", ErrNotOwner, id, cur.Status)
	}
	return nil
}

// Close closes a ticket via tk close.
func (t *TK) Close(ctx context.Context, id string, input CloseInput) error {
	if t.readOnly {
		return fmt.Errorf("%w: Close", ErrReadOnly)
	}
	if input.IfAssignee != "" {
		cur, err := t.Get(ctx, id)
		if err != nil {
			return err
		}
		if cur.Assignee != input.IfAssignee {
			return fmt.Errorf("%w: assignee %q != %q", ErrLostRace, cur.Assignee, input.IfAssignee)
		}
	}
	if input.Reason != "" {
		if _, err := t.run(ctx, "add-note", id, "Close reason: "+input.Reason); err != nil {
			return err
		}
	}
	_, err := t.run(ctx, "close", id)
	return err
}

// AddDependency records that id depends on dependsOnID via tk dep.
func (t *TK) AddDependency(ctx context.Context, id, dependsOnID string) error {
	if t.readOnly {
		return fmt.Errorf("%w: AddDependency", ErrReadOnly)
	}
	_, err := t.run(ctx, "dep", id, dependsOnID)
	return err
}

// RemoveDependency removes a dependency via tk undep.
func (t *TK) RemoveDependency(ctx context.Context, id, dependsOnID string) error {
	if t.readOnly {
		return fmt.Errorf("%w: RemoveDependency", ErrReadOnly)
	}
	_, err := t.run(ctx, "undep", id, dependsOnID)
	return err
}

// Dependencies returns dependencies parsed from tk show.
func (t *TK) Dependencies(ctx context.Context, id string) ([]DependencyRef, error) {
	task, err := t.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return task.BlockedBy, nil
}

// AddLabel returns ErrUnsupported because tk does not support post-create tag mutation via CLI.
func (t *TK) AddLabel(ctx context.Context, id, label string) error {
	if t.readOnly {
		return fmt.Errorf("%w: AddLabel", ErrReadOnly)
	}
	return fmt.Errorf("%w: tk CLI does not support adding tags post-create", ErrUnsupported)
}

// RemoveLabel returns ErrUnsupported because tk does not support post-create tag mutation via CLI.
func (t *TK) RemoveLabel(ctx context.Context, id, label string) error {
	if t.readOnly {
		return fmt.Errorf("%w: RemoveLabel", ErrReadOnly)
	}
	return fmt.Errorf("%w: tk CLI does not support removing tags post-create", ErrUnsupported)
}

// AddComment appends a timestamped note via tk add-note.
func (t *TK) AddComment(ctx context.Context, id, body string) error {
	if t.readOnly {
		return fmt.Errorf("%w: AddComment", ErrReadOnly)
	}
	_, err := t.run(ctx, "add-note", id, body)
	return err
}

// Comments parses notes from tk show.
func (t *TK) Comments(ctx context.Context, id string) ([]Comment, error) {
	out, err := t.run(ctx, "show", id)
	if err != nil {
		return nil, err
	}
	_, comments, err := parseTKShow(out)
	return comments, err
}

// GetMetadata returns ErrUnsupported because tk does not support key-value metadata.
func (t *TK) GetMetadata(ctx context.Context, id, key string) (string, error) {
	return "", fmt.Errorf("%w: tk CLI does not support metadata", ErrUnsupported)
}

// SetMetadata returns ErrUnsupported because tk does not support key-value metadata.
func (t *TK) SetMetadata(ctx context.Context, id, key, value string) error {
	if t.readOnly {
		return fmt.Errorf("%w: SetMetadata", ErrReadOnly)
	}
	return fmt.Errorf("%w: tk CLI does not support metadata", ErrUnsupported)
}
