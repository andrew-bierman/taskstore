package taskstore

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// BDDolt implements TaskStore by shelling out to the classic bd CLI against Dolt.
type BDDolt struct {
	bin            string
	dir            string
	actor          string
	timeout        time.Duration
	readOnly       bool
	env            envPolicy
	maxOutputBytes int
	maxParentWalk  int
	cliArgs        []string
}

var (
	_ TaskStore  = (*BDDolt)(nil)
	_ Revisioner = (*BDDolt)(nil)
)

// NewBDDolt constructs a BDDolt adapter after locating the bd executable.
func NewBDDolt(cfg Config) (*BDDolt, error) {
	resolved := ResolveConfig(cfg)
	if err := validateCLIArgs(resolved); err != nil {
		return nil, err
	}
	env, err := newEnvPolicy(resolved)
	if err != nil {
		return nil, err
	}
	bin, err := resolveBinaryWithEnv(resolved.Binary, "bd", env)
	if err != nil {
		return nil, err
	}
	return &BDDolt{
		bin:            bin,
		dir:            resolved.Path,
		actor:          resolved.Actor,
		timeout:        resolved.Timeout,
		readOnly:       resolved.ReadOnly,
		env:            env,
		maxOutputBytes: resolved.MaxOutputBytes,
		maxParentWalk:  resolved.MaxParentWalk,
		cliArgs:        resolved.CLIArgs,
	}, nil
}

func (b *BDDolt) subprocOpts() subprocessOptions {
	return subprocessOptions{
		dir:            b.dir,
		env:            b.env,
		maxOutputBytes: b.maxOutputBytes,
		timeout:        b.timeout,
	}
}

func isBDReadOnlyArgs(args []string) bool {
	if len(args) > 0 && args[0] == "--readonly" {
		args = args[1:]
	}
	if len(args) > 0 && args[len(args)-1] == "--json" {
		args = args[:len(args)-1]
	}
	if len(args) == 0 {
		return false
	}
	switch args[0] {
	case "list", "ready", "show":
		return true
	case "export":
		return len(args) == 1
	case "dep":
		return len(args) >= 2 && args[1] == "list"
	case "comments":
		return len(args) == 2 && args[1] != "add" && !strings.HasPrefix(args[1], "-")
	default:
		return false
	}
}

func (b *BDDolt) runRaw(ctx context.Context, args ...string) ([]byte, error) {
	return b.invoke(ctx, args, false)
}

// mapBDError classifies a bd CLI failure into a taskstore sentinel. Order
// matters: lost_race, not_found, and not_owner keep precedence over the
// status-rejection branch so existing callers are unaffected. A status bd
// refuses (for example a normalized status outside its built-in set) maps to
// [ErrUnsupported] with the CLI message preserved, so callers can branch on it
// and still read bd's list of built-in statuses.
func mapBDError(msg string, err error, exitCode int) error {
	switch {
	case exitCode == 13 || strings.Contains(msg, "already claimed") || strings.Contains(msg, "not claimable") || strings.Contains(msg, "precondition"):
		return fmt.Errorf("%w: %s", ErrLostRace, msg)
	case (strings.Contains(msg, "not found") || strings.Contains(msg, "no issue")) && !isBDStoreFailure(msg):
		return fmt.Errorf("%w: %s", ErrNotFound, msg)
	case strings.Contains(msg, "cannot close") && strings.Contains(msg, "assignee"):
		return fmt.Errorf("%w: %s", ErrNotOwner, msg)
	case strings.Contains(msg, "invalid status"):
		return fmt.Errorf("%w: %s", ErrUnsupported, msg)
	default:
		return &AdapterError{Category: "bd_cli", Cause: fmt.Errorf("%w: %s", err, strings.TrimSpace(msg))}
	}
}

// isBDStoreFailure reports whether a lowercased bd failure is about the store
// or the installation. Such a message can say "not found" too (`database "x"
// not found on Dolt server`, "dolt command not found in PATH") but says nothing
// about the task, which a caller would take to be deleted.
func isBDStoreFailure(msg string) bool {
	return strings.Contains(msg, "failed to open database") ||
		strings.Contains(msg, "fresh clone detected") ||
		strings.Contains(msg, "command not found")
}

func (b *BDDolt) run(ctx context.Context, args ...string) ([]byte, error) {
	return b.invoke(ctx, args, true)
}

// invoke assembles the final bd argv from the adapter's own args and spawns
// bd. appendJSON selects the JSON-output path used by run. Config.CLIArgs is
// applied only at final assembly, after the read-only allow-list has inspected
// the adapter's own args, so extra arguments can never widen that allow-list.
// On the JSON path they go immediately before the trailing --json; otherwise
// they are appended at the very end of argv.
func (b *BDDolt) invoke(ctx context.Context, args []string, appendJSON bool) ([]byte, error) {
	// The read-only allow-list sees exactly the args it saw before: the
	// adapter's own args plus the trailing --json on the run path.
	checked := args
	if appendJSON {
		checked = make([]string, 0, len(args)+1)
		checked = append(checked, args...)
		checked = append(checked, "--json")
	}
	readOnlyCall := isBDReadOnlyArgs(checked)
	if b.readOnly && !readOnlyCall {
		return nil, fmt.Errorf("%w: bd %s", ErrReadOnly, strings.Join(checked, " "))
	}
	fullArgs := make([]string, 0, len(args)+len(b.cliArgs)+4)
	// Read-only commands always run with --readonly, even on writable stores:
	// without it bd can migrate/back up its embedded Dolt database and rewrite
	// the noms manifest and journal during a read, changing Revision tokens.
	if readOnlyCall && (len(args) == 0 || args[0] != "--readonly") {
		fullArgs = append(fullArgs, "--readonly")
	}
	// Flags must precede the "--" that withPositional adds.
	var positional []string
	if i := slices.Index(args, "--"); i >= 0 {
		args, positional = args[:i], args[i:]
	}
	fullArgs = append(fullArgs, args...)
	if appendJSON {
		fullArgs = append(fullArgs, b.cliArgs...)
		fullArgs = append(fullArgs, "--json")
	}
	if b.actor != "" {
		fullArgs = append(fullArgs, "--actor", b.actor)
	}
	if !appendJSON {
		fullArgs = append(fullArgs, b.cliArgs...)
	}

	fullArgs = append(fullArgs, positional...)

	stdout, stderr, exitCode, err := runSubprocessWithOptions(ctx, b.subprocOpts(), b.bin, fullArgs, nil)
	if err == nil {
		return stdout, nil
	}
	if ctx.Err() != nil {
		return nil, &AdapterError{Category: "bd_cli", Cause: ctx.Err()}
	}
	if errors.Is(err, context.DeadlineExceeded) || exitCode < 0 {
		return nil, &AdapterError{Category: "bd_cli", Cause: err}
	}
	msg := strings.ToLower(strings.TrimSpace(string(stderr) + " " + string(stdout) + " " + err.Error()))
	return nil, mapBDError(msg, err, exitCode)
}

// withPositional appends value as the last positional argument, after "--" when
// it starts with "-" and bd would parse it as a flag.
func withPositional(args []string, value string) []string {
	if strings.HasPrefix(value, "-") {
		args = append(args, "--")
	}
	return append(args, value)
}

// encodeBDLabels joins labels for bd's --labels flag, which is parsed as CSV.
func encodeBDLabels(labels []string) (string, error) {
	var sb strings.Builder
	w := csv.NewWriter(&sb)
	if err := w.Write(labels); err != nil {
		return "", err
	}
	w.Flush()
	return strings.TrimSuffix(sb.String(), "\n"), w.Error()
}

// Capabilities reports supported optional operations for bd-dolt.
func (b *BDDolt) Capabilities(ctx context.Context) (Capabilities, error) {
	if _, _, _, err := runSubprocessWithOptions(ctx, b.subprocOpts(), b.bin, []string{"--version"}, nil); err != nil {
		return Capabilities{}, &AdapterError{Category: "bd_cli", Cause: err}
	}
	_, _, hasRevision := resolveBDDoltManifestsWithEnv(b.dir, b.env, b.maxParentWalk)
	return Capabilities{
		RenameTask:     true,
		AtomicClaim:    true,
		CrossHostClaim: true,
		Metadata:       true,
		MutableLabels:  true,
		Dependencies:   true,
		ListComments:   true,
		BulkComments:   true,
		Revision:       hasRevision,
	}, nil
}

// Revision returns a cheap store-level revision fingerprint derived directly
// from the local Dolt noms manifest and chunk-journal sizes without spawning a
// subprocess. It returns ErrUnsupported when the tracker uses a remote or
// shared Dolt server, or when no local manifest is found.
func (b *BDDolt) Revision(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", &AdapterError{Category: "bd_cli", Cause: err}
	}
	manifests, reason, ok := resolveBDDoltManifestsWithEnv(b.dir, b.env, b.maxParentWalk)
	if !ok {
		return "", fmt.Errorf("%w: %s", ErrUnsupported, reason)
	}
	rev, err := computeBDDoltRevision(manifests)
	if err != nil {
		return "", &AdapterError{Category: "bd_cli", Cause: err}
	}
	return rev, nil
}

// List returns tasks matching query from bd list --json, or via a single
// read-only `bd --readonly export` JSONL snapshot when query.IncludeComments
// is true so Task.Comments are hydrated in bulk. Closed tasks are included
// when query.IncludeClosed is true or query.Statuses contains StatusClosed.
func (b *BDDolt) List(ctx context.Context, query ListQuery) ([]Task, error) {
	if query.IncludeComments {
		out, err := b.runRaw(ctx, "--readonly", "export")
		if err != nil {
			return nil, err
		}
		tasks, err := parseJSONLIssues(out)
		if err != nil {
			return nil, fmt.Errorf("parse bd export: %w", err)
		}
		return filterTasks(tasks, query), nil
	}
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
		return nil, fmt.Errorf("parse bd list: %w", err)
	}
	return filterTasks(tasks, query), nil
}

// Ready returns unblocked open tasks from bd ready --json.
func (b *BDDolt) Ready(ctx context.Context, query ListQuery) ([]Task, error) {
	out, err := b.run(ctx, "ready", "--limit", "0")
	if err != nil {
		return nil, err
	}
	tasks, err := parseSingleOrSliceIssues(out)
	if err != nil {
		return nil, fmt.Errorf("parse bd ready: %w", err)
	}
	filtered := filterTasks(tasks, query)
	if query.IncludeComments && len(filtered) > 0 {
		exportOut, err := b.runRaw(ctx, "--readonly", "export")
		if err != nil {
			return nil, err
		}
		exported, err := parseJSONLIssues(exportOut)
		if err != nil {
			return nil, fmt.Errorf("parse bd export: %w", err)
		}
		commentsByID := make(map[string][]Comment, len(exported))
		for _, t := range exported {
			if len(t.Comments) > 0 {
				commentsByID[t.ID] = t.Comments
			}
		}
		for i := range filtered {
			if cs, ok := commentsByID[filtered[i].ID]; ok {
				filtered[i].Comments = cs
			}
		}
	}
	return filtered, nil
}

// Get retrieves a single task by ID via bd show --json.
func (b *BDDolt) Get(ctx context.Context, id string) (Task, error) {
	if err := validateTaskID(id); err != nil {
		return Task{}, err
	}
	out, err := b.run(ctx, "show", id)
	if err != nil {
		return Task{}, err
	}
	tasks, err := parseSingleOrSliceIssues(out)
	if err != nil {
		return Task{}, fmt.Errorf("parse bd show: %w", err)
	}
	if len(tasks) == 0 {
		return Task{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	if err := checkShownID(id, tasks[0]); err != nil {
		return Task{}, err
	}
	return tasks[0], nil
}

// Create creates a new task via bd create --json.
func (b *BDDolt) Create(ctx context.Context, input CreateInput) (Task, error) {
	if b.readOnly {
		return Task{}, fmt.Errorf("%w: Create", ErrReadOnly)
	}
	if strings.TrimSpace(input.Title) == "" {
		return Task{}, fmt.Errorf("%w: title is required", ErrInvalidConfig)
	}
	if err := validateBeadsLabels(input.Labels...); err != nil {
		return Task{}, err
	}
	args := []string{"create", createTitleArg(input.Title)}
	if input.Description != "" {
		args = appendFlag(args, "-d", "--description", input.Description)
	}
	if input.Type != "" {
		args = appendFlag(args, "-t", "--type", input.Type)
	}
	if input.Priority != nil {
		args = appendFlag(args, "-p", "--priority", formatPriority(*input.Priority))
	}
	if input.Assignee != "" {
		args = appendFlag(args, "-a", "--assignee", input.Assignee)
	}
	if len(input.Labels) > 0 {
		labels, err := encodeBDLabels(input.Labels)
		if err != nil {
			return Task{}, err
		}
		args = append(args, "-l", labels)
	}
	if len(input.Metadata) > 0 {
		metaJSON, err := json.Marshal(input.Metadata)
		if err != nil {
			return Task{}, err
		}
		args = append(args, "--metadata", string(metaJSON))
	}
	out, err := b.run(ctx, args...)
	if err != nil {
		return Task{}, err
	}
	tasks, err := parseSingleOrSliceIssues(out)
	if err != nil {
		return Task{}, fmt.Errorf("parse bd create: %w", err)
	}
	if len(tasks) == 0 {
		return Task{}, errors.New("bd create returned no issue")
	}
	return tasks[0], nil
}

// Update modifies mutable task fields via bd update --json. If no mutable field
// is set in input, it returns the current task via Get without invoking bd update.
func (b *BDDolt) Update(ctx context.Context, id string, input UpdateInput) (Task, error) {
	if b.readOnly {
		return Task{}, fmt.Errorf("%w: Update", ErrReadOnly)
	}
	if input.Status != nil {
		if err := validateStatusInput(*input.Status); err != nil {
			return Task{}, err
		}
	}
	if input.Title != nil && strings.TrimSpace(*input.Title) == "" {
		return Task{}, fmt.Errorf("%w: title must not be empty", ErrInvalidConfig)
	}
	if err := validateTaskID(id); err != nil {
		return Task{}, err
	}
	args := []string{"update", id}
	if input.Title != nil {
		args = appendFlag(args, "--title", "--title", *input.Title)
	}
	if input.Description != nil {
		args = appendFlag(args, "-d", "--description", *input.Description)
	}
	if input.Status != nil {
		args = append(args, "-s", string(*input.Status))
	}
	if input.Priority != nil {
		args = appendFlag(args, "-p", "--priority", formatPriority(*input.Priority))
	}
	if input.Assignee != nil {
		args = appendFlag(args, "-a", "--assignee", *input.Assignee)
	}
	if input.ClearDefer {
		args = append(args, "--defer", "")
	} else if input.DeferUntil != nil {
		args = append(args, "--defer", input.DeferUntil.UTC().Format(time.RFC3339))
	}
	if len(args) == 2 {
		return b.Get(ctx, id)
	}
	if err := rejectPartialIDs(ctx, b.Get, id); err != nil {
		return Task{}, err
	}
	out, err := b.run(ctx, args...)
	if err != nil {
		return Task{}, err
	}
	tasks, err := parseSingleOrSliceIssues(out)
	if err != nil {
		return Task{}, fmt.Errorf("parse bd update: %w", err)
	}
	if len(tasks) == 0 {
		return b.Get(ctx, id)
	}
	return tasks[0], nil
}

// Claim atomically claims a task via bd update --claim.
func (b *BDDolt) Claim(ctx context.Context, id string) (Task, error) {
	if b.readOnly {
		return Task{}, fmt.Errorf("%w: Claim", ErrReadOnly)
	}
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
		return Task{}, fmt.Errorf("parse bd claim: %w", err)
	}
	if len(tasks) == 0 {
		return b.Get(ctx, id)
	}
	return tasks[0], nil
}

// Release releases a claimed task back to open if owned by the configured actor.
func (b *BDDolt) Release(ctx context.Context, id string) error {
	if b.readOnly {
		return fmt.Errorf("%w: Release", ErrReadOnly)
	}
	cur, err := b.Get(ctx, id)
	if err != nil {
		return err
	}
	if cur.Status == StatusClosed {
		return fmt.Errorf("%w: task %s is closed", ErrNotOwner, id)
	}
	if b.actor != "" && cur.Assignee != "" && cur.Assignee != b.actor {
		return fmt.Errorf("%w: task %s owned by %q", ErrNotOwner, id, cur.Assignee)
	}
	// Nobody holds the task, and reopening it would lift a block or deferral.
	if cur.Assignee == "" && cur.Status != StatusInProgress {
		return fmt.Errorf("%w: task %s is %s and unclaimed", ErrNotOwner, id, cur.Status)
	}
	_, err = b.run(ctx, "update", id, "--status", "open", "--assignee", "", "--force")
	return err
}

// Heartbeat verifies the task is still claimed by the configured actor.
func (b *BDDolt) Heartbeat(ctx context.Context, id string) error {
	if b.readOnly {
		return fmt.Errorf("%w: Heartbeat", ErrReadOnly)
	}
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

// Close closes a task via bd close --json.
func (b *BDDolt) Close(ctx context.Context, id string, input CloseInput) error {
	if b.readOnly {
		return fmt.Errorf("%w: Close", ErrReadOnly)
	}
	if err := validateTaskID(id); err != nil {
		return err
	}
	if input.IfAssignee != "" {
		cur, err := b.Get(ctx, id)
		if err != nil {
			return err
		}
		if cur.Assignee != input.IfAssignee {
			return fmt.Errorf("%w: assignee %q != %q", ErrLostRace, cur.Assignee, input.IfAssignee)
		}
	} else if err := rejectPartialIDs(ctx, b.Get, id); err != nil {
		return err
	}
	args := []string{"close", id}
	if input.Reason != "" {
		args = appendFlag(args, "--reason", "--reason", input.Reason)
	}
	if input.Force {
		args = append(args, "--force")
	}
	_, err := b.run(ctx, args...)
	return err
}

// AddDependency records that id depends on dependsOnID.
func (b *BDDolt) AddDependency(ctx context.Context, id, dependsOnID string) error {
	if b.readOnly {
		return fmt.Errorf("%w: AddDependency", ErrReadOnly)
	}
	if err := validateTaskID(id, dependsOnID); err != nil {
		return err
	}
	if err := rejectPartialIDs(ctx, b.Get, id, dependsOnID); err != nil {
		return err
	}
	_, err := b.run(ctx, "dep", "add", id, dependsOnID)
	return err
}

// RemoveDependency removes a dependency edge between id and dependsOnID.
func (b *BDDolt) RemoveDependency(ctx context.Context, id, dependsOnID string) error {
	if b.readOnly {
		return fmt.Errorf("%w: RemoveDependency", ErrReadOnly)
	}
	if err := validateTaskID(id, dependsOnID); err != nil {
		return err
	}
	if err := rejectPartialIDs(ctx, b.Get, id, dependsOnID); err != nil {
		return err
	}
	_, err := b.run(ctx, "dep", "remove", id, dependsOnID)
	return err
}

// Dependencies lists dependencies for id.
func (b *BDDolt) Dependencies(ctx context.Context, id string) ([]DependencyRef, error) {
	if err := validateTaskID(id); err != nil {
		return nil, err
	}
	if err := rejectPartialIDs(ctx, b.Get, id); err != nil {
		return nil, err
	}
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
		return nil, fmt.Errorf("parse bd dep list: %w", err)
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
func (b *BDDolt) AddLabel(ctx context.Context, id, label string) error {
	if b.readOnly {
		return fmt.Errorf("%w: AddLabel", ErrReadOnly)
	}
	if err := validateTaskID(id); err != nil {
		return err
	}
	if err := validateLabelArg(label); err != nil {
		return err
	}
	if err := rejectPartialIDs(ctx, b.Get, id); err != nil {
		return err
	}
	_, err := b.run(ctx, withPositional([]string{"label", "add", id}, label)...)
	return err
}

// RemoveLabel detaches a label from a task.
func (b *BDDolt) RemoveLabel(ctx context.Context, id, label string) error {
	if b.readOnly {
		return fmt.Errorf("%w: RemoveLabel", ErrReadOnly)
	}
	if err := validateTaskID(id); err != nil {
		return err
	}
	if err := validateLabelArg(label); err != nil {
		return err
	}
	if err := rejectPartialIDs(ctx, b.Get, id); err != nil {
		return err
	}
	_, err := b.run(ctx, withPositional([]string{"label", "remove", id}, label)...)
	return err
}

// AddComment appends a comment to a task.
func (b *BDDolt) AddComment(ctx context.Context, id, body string) error {
	if b.readOnly {
		return fmt.Errorf("%w: AddComment", ErrReadOnly)
	}
	if err := validateCommentBody(body); err != nil {
		return err
	}
	if err := validateTaskID(id); err != nil {
		return err
	}
	if err := rejectPartialIDs(ctx, b.Get, id); err != nil {
		return err
	}
	_, err := b.run(ctx, withPositional([]string{"comments", "add", id}, body)...)
	return err
}

// Comments lists comments on a task.
func (b *BDDolt) Comments(ctx context.Context, id string) ([]Comment, error) {
	if err := validateTaskID(id); err != nil {
		return nil, err
	}
	if err := rejectPartialIDs(ctx, b.Get, id); err != nil {
		return nil, err
	}
	out, err := b.run(ctx, "comments", id)
	if err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(out)
	if len(trimmed) == 0 {
		return nil, nil
	}
	var raws []rawBeadsComment
	if err := json.Unmarshal(trimmed, &raws); err != nil {
		return nil, fmt.Errorf("parse bd comments: %w", err)
	}
	outComments := make([]Comment, 0, len(raws))
	for _, c := range raws {
		outComments = append(outComments, c.toComment(id))
	}
	return outComments, nil
}

// GetMetadata reads a metadata key from bd show --json.
func (b *BDDolt) GetMetadata(ctx context.Context, id, key string) (string, error) {
	t, err := b.Get(ctx, id)
	if err != nil {
		return "", err
	}
	if t.Metadata == nil {
		return "", nil
	}
	return t.Metadata[key], nil
}

// SetMetadata sets a metadata key=value via bd update --set-metadata. Keys that
// are blank or contain '=' fail with ErrInvalidConfig.
func (b *BDDolt) SetMetadata(ctx context.Context, id, key, value string) error {
	if b.readOnly {
		return fmt.Errorf("%w: SetMetadata", ErrReadOnly)
	}
	if strings.TrimSpace(key) == "" || strings.Contains(key, "=") {
		return fmt.Errorf("%w: metadata key must be non-empty and must not contain '='", ErrInvalidConfig)
	}
	if err := validateTaskID(id); err != nil {
		return err
	}
	if err := rejectPartialIDs(ctx, b.Get, id); err != nil {
		return err
	}
	args := []string{"update", id, "--set-metadata", key + "=" + value}
	if json.Valid([]byte(value)) {
		// --set-metadata turns 5.0 into the number 5 and null into nothing.
		// --metadata merges an object and keeps the string as it is.
		obj, err := json.Marshal(map[string]string{key: value})
		if err != nil {
			return err
		}
		args = []string{"update", id, "--metadata", string(obj)}
	}
	_, err := b.run(ctx, args...)
	return err
}
