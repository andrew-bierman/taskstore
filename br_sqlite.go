package taskstore

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// brShowDirectThreshold is the maximum number of tasks needing dependency
	// hydration before BRSQLite.List tries the read-only JSONL fast path.
	brShowDirectThreshold = 3
	// brShowBatchSize caps issue IDs per br show invocation.
	brShowBatchSize = 100
	// brDefaultLockTimeout is the SQLite busy/write-lock timeout br-sqlite
	// passes to br when Config.BRLockTimeout is unset or <= 0.
	brDefaultLockTimeout = 5 * time.Second
	// brMinLockTimeout is br's --lock-timeout granularity: the flag takes whole
	// milliseconds, so a positive value below 1ms cannot be expressed.
	brMinLockTimeout = time.Millisecond
	// brStatusTombstone is the status br gives a deleted issue.
	brStatusTombstone Status = "tombstone"
)

// BRSQLite implements TaskStore by shelling out to the beads_rust (br) CLI.
// It never opens SQLite directly, letting br own .write.lock and all mutations.
type BRSQLite struct {
	bin            string
	dir            string
	actor          string
	timeout        time.Duration
	readOnly       bool
	env            envPolicy
	maxOutputBytes int
	maxParentWalk  int
	cliArgs        []string
	lockTimeout    time.Duration

	jsonlMu   sync.Mutex
	jsonlEnv  string
	jsonlPath string
}

var (
	_ TaskStore  = (*BRSQLite)(nil)
	_ Revisioner = (*BRSQLite)(nil)
)

type brWhereResponse struct {
	JSONLPath string `json:"jsonl_path"`
}

type brSyncStatusResponse struct {
	DirtyCount    int  `json:"dirty_count"`
	JSONLExists   bool `json:"jsonl_exists"`
	JSONLNewer    bool `json:"jsonl_newer"`
	DBNewer       bool `json:"db_newer"`
	CoverageDrift bool `json:"coverage_drift"`
}

type brJSONLIssue struct {
	ID       string            `json:"id"`
	Title    string            `json:"title"`
	Deps     []rawBeadsDep     `json:"dependencies"`
	Comments []rawBeadsComment `json:"comments"`
}

type brHydratedFields struct {
	BlockedBy []DependencyRef
	Comments  []Comment
}

// NewBRSQLite constructs a BRSQLite adapter after locating the br executable.
func NewBRSQLite(cfg Config) (*BRSQLite, error) {
	resolved := ResolveConfig(cfg)
	if err := validateCLIArgs(resolved); err != nil {
		return nil, err
	}
	if err := validateBRLockTimeout(resolved.BRLockTimeout); err != nil {
		return nil, err
	}
	env, err := newEnvPolicy(resolved)
	if err != nil {
		return nil, err
	}
	bin, err := resolveBinaryWithEnv(resolved.Binary, "br", env)
	if err != nil {
		return nil, err
	}
	return &BRSQLite{
		bin:            bin,
		dir:            resolved.Path,
		actor:          resolved.Actor,
		timeout:        resolved.Timeout,
		readOnly:       resolved.ReadOnly,
		env:            env,
		maxOutputBytes: resolved.MaxOutputBytes,
		maxParentWalk:  resolved.MaxParentWalk,
		cliArgs:        resolved.CLIArgs,
		lockTimeout:    resolved.BRLockTimeout,
	}, nil
}

// validateBRLockTimeout rejects Config.BRLockTimeout values that br cannot
// express. Values <= 0 keep the brDefaultLockTimeout default applied in run.
func validateBRLockTimeout(d time.Duration) error {
	if d > 0 && d < brMinLockTimeout {
		return fmt.Errorf("%w: br_lock_timeout %s is below br's 1ms granularity; set at least 1ms or leave it unset for the %s default", ErrInvalidConfig, d, brDefaultLockTimeout)
	}
	return nil
}

func (b *BRSQLite) subprocOpts() subprocessOptions {
	return subprocessOptions{
		dir:            b.dir,
		env:            b.env,
		maxOutputBytes: b.maxOutputBytes,
		timeout:        b.timeout,
	}
}

func isBRReadOnlyArgs(args []string) bool {
	if len(args) == 0 {
		return false
	}
	switch args[0] {
	case "list", "ready", "show", "where":
		return true
	case "dep", "comments":
		return len(args) >= 2 && args[1] == "list"
	case "sync":
		return len(args) == 2 && args[1] == "--status"
	default:
		return false
	}
}

func (b *BRSQLite) run(ctx context.Context, args ...string) ([]byte, error) {
	if b.readOnly && !isBRReadOnlyArgs(args) {
		return nil, fmt.Errorf("%w: br %s", ErrReadOnly, strings.Join(args, " "))
	}
	fullArgs := make([]string, 0, len(args)+len(b.cliArgs)+6)
	fullArgs = append(fullArgs, args...)
	if b.actor != "" {
		fullArgs = append(fullArgs, "--actor", b.actor)
	}
	if b.readOnly {
		fullArgs = append(fullArgs, "--no-auto-import")
	}
	lockTimeout := b.lockTimeout
	if lockTimeout <= 0 {
		lockTimeout = brDefaultLockTimeout
	}
	fullArgs = append(fullArgs, "--lock-timeout", strconv.FormatInt(lockTimeout.Milliseconds(), 10))
	// Config.CLIArgs is applied here, at final argv assembly, so the read-only
	// allow-list above keeps inspecting the adapter's own args only, and
	// immediately before the trailing --json.
	fullArgs = append(fullArgs, b.cliArgs...)
	fullArgs = append(fullArgs, "--json")

	const maxAttempts = 6
	for attempt := 0; attempt < maxAttempts; attempt++ {
		stdout, stderr, exitCode, err := runSubprocessWithOptions(ctx, b.subprocOpts(), b.bin, fullArgs, nil)
		if err == nil {
			return stdout, nil
		}
		if ctx.Err() != nil {
			return nil, &AdapterError{Category: "br_cli", Cause: ctx.Err()}
		}
		if errors.Is(err, context.DeadlineExceeded) || exitCode < 0 {
			return nil, &AdapterError{Category: "br_cli", Cause: err}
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
	msg = strings.ToLower(msg)
	if isBRDatabaseFailure(msg) && !strings.Contains(msg, "sqlite_busy") &&
		!strings.Contains(msg, "sqlite_locked") && !strings.Contains(msg, "database is locked") &&
		!strings.Contains(msg, "database table is locked") {
		return false
	}
	return strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "database table is locked") ||
		strings.Contains(msg, "sqlite_busy") ||
		strings.Contains(msg, "sqlite_locked") ||
		strings.Contains(msg, "write.lock") ||
		strings.Contains(msg, "temporarily unavailable")
}

// isBRDatabaseFailure reports whether msg describes a damaged, closed, or
// read-only SQLite database/WAL/workspace rather than a missing task.
func isBRDatabaseFailure(msg string) bool {
	for _, marker := range []string{
		"sqlite_", "database", "readonly", "read-only", "malformed",
		"corrupt", "disk i/o", "disk image", "wal file", "wal ", "unable to open",
		"workspace", "beads_dir", "no workspace", "not a .beads",
	} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

// brErrorCodePattern extracts the code of br's structured error from a
// lowercased failure message, skipping any log lines around it.
var brErrorCodePattern = regexp.MustCompile(`"error"\s*:\s*\{\s*"code"\s*:\s*"([a-z_]+)"`)

func mapBRError(msg string, err error) error {
	lower := strings.ToLower(msg)
	trimmed := strings.TrimSpace(msg)
	code := ""
	if m := brErrorCodePattern.FindStringSubmatch(lower); m != nil {
		code = m[1]
	}
	// Without a structured code, fall back to the message. With one, "not
	// found" may only be hint text or describe the workspace, not the task.
	notFound := strings.Contains(lower, "not found") || strings.Contains(lower, "no issue")
	if code != "" {
		notFound = code == "issue_not_found" || code == "invalid_id" ||
			(code == "validation_failed" && strings.Contains(lower, " tombstone issue: ")) ||
			(code == "nothing_to_do" && strings.Contains(lower, "already tombstone"))
	} else if notFound && isBRDatabaseFailure(lower) {
		notFound = false
	}
	switch {
	case notFound:
		return fmt.Errorf("%w: %s", ErrNotFound, trimmed)
	case strings.Contains(lower, "already claimed") || strings.Contains(lower, "already assigned to") || strings.Contains(lower, "lost_race"):
		return fmt.Errorf("%w: %s", ErrLostRace, trimmed)
	case strings.Contains(lower, "not owner") || (strings.Contains(lower, "cannot close") && strings.Contains(lower, "assignee")):
		return fmt.Errorf("%w: %s", ErrNotOwner, trimmed)
	default:
		return &AdapterError{Category: "br_cli", Cause: fmt.Errorf("%w: %s", err, trimmed)}
	}
}

// appendPositionalFlag appends value as a positional argument, or as
// flag=value when it starts with "-" and br would parse it as a flag.
func appendPositionalFlag(args []string, flag, value string) []string {
	if strings.HasPrefix(value, "-") {
		return append(args, flag+"="+value)
	}
	return append(args, value)
}

// Capabilities reports supported optional operations for br-sqlite.
func (b *BRSQLite) Capabilities(ctx context.Context) (Capabilities, error) {
	if _, _, _, err := runSubprocessWithOptions(ctx, b.subprocOpts(), b.bin, []string{"--version"}, nil); err != nil {
		return Capabilities{}, &AdapterError{Category: "br_cli", Cause: err}
	}
	_, hasRevision := resolveBRRevisionPathsWithEnv(b.dir, b.env, b.maxParentWalk)
	return Capabilities{
		RenameTask:    true,
		AtomicClaim:   true,
		MutableLabels: true,
		Dependencies:  true,
		ListComments:  true,
		BulkComments:  true,
		Revision:      hasRevision,
	}, nil
}

// Revision returns a cheap store-level revision fingerprint derived directly
// from the local br SQLite database and WAL/sidecar metadata without spawning
// a subprocess. It returns ErrUnsupported if no local database file can be located.
func (b *BRSQLite) Revision(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", &AdapterError{Category: "br_cli", Cause: err}
	}
	paths, ok := resolveBRRevisionPathsWithEnv(b.dir, b.env, b.maxParentWalk)
	if !ok {
		return "", fmt.Errorf("%w: br-sqlite database not found on local disk", ErrUnsupported)
	}
	rev, err := computeBRSQLiteRevision(paths)
	if err != nil {
		return "", &AdapterError{Category: "br_cli", Cause: err}
	}
	return rev, nil
}

// List returns tasks matching query from br list --json, hydrating BlockedBy
// dependencies so returned tasks match Dependencies(id) and (when
// query.IncludeComments is true) hydrating Task.Comments in bulk without
// issuing one subprocess per task. Closed tasks are fetched when
// query.IncludeClosed is true or query.Statuses contains StatusClosed.
func (b *BRSQLite) List(ctx context.Context, query ListQuery) ([]Task, error) {
	if query.Limit < 0 {
		return nil, fmt.Errorf("%w: list limit must not be negative", ErrInvalidConfig)
	}
	args := []string{"list", "--limit", "0"}
	if query.includesClosed() {
		args = append(args, "--all")
	}
	out, err := b.run(ctx, args...)
	if err != nil {
		return nil, err
	}
	raws, err := parseSingleOrSliceRawIssues(out)
	if err != nil {
		return nil, fmt.Errorf("parse br list: %w", err)
	}
	tasks := make([]Task, 0, len(raws))
	depCounts := make(map[string]int)
	for _, r := range raws {
		t := r.toTask()
		if len(t.BlockedBy) == 0 && r.DependencyCount > 0 {
			depCounts[t.ID] = r.DependencyCount
		}
		tasks = append(tasks, t)
	}
	filtered := filterTasks(tasks, query)
	if len(filtered) == 0 || (len(depCounts) == 0 && !query.IncludeComments) {
		return filtered, nil
	}
	if err := b.hydrateListFields(ctx, filtered, depCounts, query.IncludeComments); err != nil {
		return nil, err
	}
	return filtered, nil
}

func (b *BRSQLite) hydrateListFields(ctx context.Context, tasks []Task, depCounts map[string]int, includeComments bool) error {
	needIdx := make(map[string][]int)
	needIDs := make([]string, 0, len(tasks))
	for i := range tasks {
		id := tasks[i].ID
		if !includeComments && depCounts[id] <= 0 {
			continue
		}
		if _, seen := needIdx[id]; !seen {
			needIDs = append(needIDs, id)
		}
		needIdx[id] = append(needIdx[id], i)
	}
	if len(needIDs) == 0 {
		return nil
	}

	remaining := needIDs
	if len(needIDs) > brShowDirectThreshold {
		if hydrated, ok := b.tryLoadFreshJSONLFields(ctx, needIDs, depCounts, includeComments); ok {
			var unresolved []string
			for _, id := range needIDs {
				if fields, found := hydrated[id]; found {
					for _, idx := range needIdx[id] {
						if depCounts[id] > 0 {
							tasks[idx].BlockedBy = slices.Clone(fields.BlockedBy)
						}
						if includeComments {
							tasks[idx].Comments = slices.Clone(fields.Comments)
						}
					}
				} else {
					unresolved = append(unresolved, id)
				}
			}
			remaining = unresolved
		}
	}

	if len(remaining) == 0 {
		return nil
	}
	if ctx.Err() != nil {
		return &AdapterError{Category: "br_cli", Cause: ctx.Err()}
	}
	hydrated, err := b.loadFieldsViaShow(ctx, remaining, depCounts, includeComments)
	if err != nil {
		return err
	}
	for _, id := range remaining {
		if fields, found := hydrated[id]; found {
			for _, idx := range needIdx[id] {
				if depCounts[id] > 0 {
					tasks[idx].BlockedBy = slices.Clone(fields.BlockedBy)
				}
				if includeComments {
					tasks[idx].Comments = slices.Clone(fields.Comments)
				}
			}
		}
	}
	return nil
}

func (b *BRSQLite) tryLoadFreshJSONLFields(ctx context.Context, needIDs []string, depCounts map[string]int, includeComments bool) (map[string]brHydratedFields, bool) {
	statusOut, err := b.run(ctx, "sync", "--status")
	if err != nil {
		return nil, false
	}
	var status brSyncStatusResponse
	if err := json.Unmarshal(bytes.TrimSpace(statusOut), &status); err != nil {
		return nil, false
	}
	if !status.JSONLExists || status.DirtyCount != 0 || status.DBNewer || status.JSONLNewer || status.CoverageDrift {
		return nil, false
	}

	jsonlPath, ok := b.resolveJSONLPath(ctx)
	if !ok {
		return nil, false
	}

	needDepCounts := make(map[string]int, len(needIDs))
	needSet := make(map[string]struct{}, len(needIDs))
	for _, id := range needIDs {
		needSet[id] = struct{}{}
		if depCounts[id] > 0 {
			needDepCounts[id] = depCounts[id]
		}
	}
	hydrated, err := readBRJSONLFields(jsonlPath, needSet, needDepCounts, includeComments)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			b.invalidateJSONLPath(jsonlPath)
		}
		return nil, false
	}
	return hydrated, true
}

func (b *BRSQLite) jsonlEnvKey() string {
	return b.env.getenv("BEADS_DB") + "\x00" + b.env.getenv("BEADS_DIR")
}

func (b *BRSQLite) resolveJSONLPath(ctx context.Context) (string, bool) {
	envKey := b.jsonlEnvKey()
	b.jsonlMu.Lock()
	if b.jsonlPath != "" && b.jsonlEnv == envKey {
		cached := b.jsonlPath
		b.jsonlMu.Unlock()
		return cached, true
	}
	b.jsonlMu.Unlock()

	whereOut, err := b.run(ctx, "where")
	if err != nil {
		return "", false
	}
	var where brWhereResponse
	if err := json.Unmarshal(bytes.TrimSpace(whereOut), &where); err != nil {
		return "", false
	}
	path := strings.TrimSpace(where.JSONLPath)
	if path == "" {
		return "", false
	}
	if !filepath.IsAbs(path) && b.dir != "" {
		path = filepath.Join(b.dir, path)
	}

	b.jsonlMu.Lock()
	b.jsonlEnv = envKey
	b.jsonlPath = path
	b.jsonlMu.Unlock()
	return path, true
}

func (b *BRSQLite) invalidateJSONLPath(path string) {
	b.jsonlMu.Lock()
	if b.jsonlPath == path {
		b.jsonlPath = ""
		b.jsonlEnv = ""
	}
	b.jsonlMu.Unlock()
}

func readBRJSONLDependencies(path string, needCounts map[string]int) (map[string][]DependencyRef, error) {
	needSet := make(map[string]struct{}, len(needCounts))
	for id := range needCounts {
		needSet[id] = struct{}{}
	}
	fields, err := readBRJSONLFields(path, needSet, needCounts, false)
	if err != nil {
		return nil, err
	}
	resolved := make(map[string][]DependencyRef, len(fields))
	for id, f := range fields {
		resolved[id] = f.BlockedBy
	}
	return resolved, nil
}

func readBRJSONLFields(path string, needIDs map[string]struct{}, needDepCounts map[string]int, includeComments bool) (map[string]brHydratedFields, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	reader := bufio.NewReaderSize(f, 64*1024)
	titleByID := make(map[string]string)
	rawMatched := make(map[string]brHydratedFields, len(needIDs))

	for {
		line, readErr := reader.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var item brJSONLIssue
			if err := json.Unmarshal(trimmed, &item); err == nil && item.ID != "" {
				titleByID[item.ID] = item.Title
				if _, needed := needIDs[item.ID]; needed {
					var hf brHydratedFields
					if _, checkDep := needDepCounts[item.ID]; checkDep {
						hf.BlockedBy = rawDepsToRefs(item.Deps)
					}
					if includeComments {
						hf.Comments = rawCommentsToComments(item.Comments, item.ID)
					}
					rawMatched[item.ID] = hf
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return nil, readErr
		}
	}

	resolved := make(map[string]brHydratedFields, len(needIDs))
	for id := range needIDs {
		hf, ok := rawMatched[id]
		if !ok {
			continue
		}
		if wantCount, checkDep := needDepCounts[id]; checkDep && len(hf.BlockedBy) != wantCount {
			continue
		}
		for i := range hf.BlockedBy {
			if hf.BlockedBy[i].Title == "" {
				hf.BlockedBy[i].Title = titleByID[hf.BlockedBy[i].ID]
			}
		}
		resolved[id] = hf
	}
	return resolved, nil
}

func (b *BRSQLite) loadFieldsViaShow(ctx context.Context, ids []string, depCounts map[string]int, includeComments bool) (map[string]brHydratedFields, error) {
	hydrated := make(map[string]brHydratedFields, len(ids))
	hydrateOne := func(id string) error {
		var hf brHydratedFields
		if depCounts[id] > 0 {
			refs, depErr := b.dependencies(ctx, id)
			if depErr != nil {
				if errors.Is(depErr, ErrNotFound) {
					return nil
				}
				return depErr
			}
			hf.BlockedBy = refs
		}
		if includeComments {
			comments, cErr := b.comments(ctx, id)
			if cErr != nil {
				if errors.Is(cErr, ErrNotFound) {
					return nil
				}
				return cErr
			}
			hf.Comments = comments
		}
		hydrated[id] = hf
		return nil
	}

	for start := 0; start < len(ids); start += brShowBatchSize {
		end := min(start+brShowBatchSize, len(ids))
		batch := ids[start:end]
		args := make([]string, 0, len(batch)+1)
		args = append(args, "show")
		args = append(args, batch...)
		out, err := b.run(ctx, args...)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				for _, id := range batch {
					if err := hydrateOne(id); err != nil {
						return nil, err
					}
				}
				continue
			}
			return nil, err
		}
		shown, err := parseSingleOrSliceIssues(out)
		if err != nil {
			return nil, fmt.Errorf("parse br show: %w", err)
		}
		for _, t := range shown {
			hydrated[t.ID] = brHydratedFields{
				BlockedBy: t.BlockedBy,
				Comments:  t.Comments,
			}
		}
		for _, id := range batch {
			if _, ok := hydrated[id]; ok {
				continue
			}
			if err := hydrateOne(id); err != nil {
				return nil, err
			}
		}
	}
	return hydrated, nil
}

// Ready returns unblocked open tasks from br ready --json.
func (b *BRSQLite) Ready(ctx context.Context, query ListQuery) ([]Task, error) {
	if query.Limit < 0 {
		return nil, fmt.Errorf("%w: list limit must not be negative", ErrInvalidConfig)
	}
	// br ready stops at 20 issues by default; 0 lifts the cap, as for list.
	out, err := b.run(ctx, "ready", "--limit", "0")
	if err != nil {
		return nil, err
	}
	tasks, err := parseSingleOrSliceIssues(out)
	if err != nil {
		return nil, fmt.Errorf("parse br ready: %w", err)
	}
	filtered := filterTasks(tasks, query)
	if query.IncludeComments && len(filtered) > 0 {
		if err := b.hydrateListFields(ctx, filtered, nil, true); err != nil {
			return nil, err
		}
	}
	return filtered, nil
}

// Get retrieves a single task by ID via br show --json.
func (b *BRSQLite) Get(ctx context.Context, id string) (Task, error) {
	if err := validateBeadsID(id); err != nil {
		return Task{}, err
	}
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
	if err := checkShownID(id, tasks[0]); err != nil {
		return Task{}, err
	}
	// br keeps a deleted issue as a tombstone that br show still returns.
	if tasks[0].Status == brStatusTombstone {
		return Task{}, fmt.Errorf("%w: %s is deleted", ErrNotFound, id)
	}
	return tasks[0], nil
}

// Create creates a new task via br create --json. It returns ErrUnsupported if
// input.Metadata is non-empty because br does not expose task metadata via CLI.
func (b *BRSQLite) Create(ctx context.Context, input CreateInput) (Task, error) {
	if b.readOnly {
		return Task{}, fmt.Errorf("%w: Create", ErrReadOnly)
	}
	if strings.TrimSpace(input.Title) == "" {
		return Task{}, fmt.Errorf("%w: title is required", ErrInvalidConfig)
	}
	if len(input.Metadata) > 0 {
		return Task{}, fmt.Errorf("%w: br-sqlite CLI does not support task metadata", ErrUnsupported)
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
		args = appendFlag(args, "-l", "--labels", strings.Join(input.Labels, ","))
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
	if err := validateBeadsID(id); err != nil {
		return Task{}, err
	}
	args := brUpdateArgs(id, input)
	if len(args) == 2 {
		return b.Get(ctx, id)
	}
	if err := rejectPartialIDs(ctx, b.Get, id); err != nil {
		return Task{}, err
	}
	out, err := b.run(ctx, args...)
	if err != nil && input.Description != nil && isBRDescriptionGuard(err) {
		out, err = b.replaceDescription(ctx, id, input)
	}
	if err != nil {
		return Task{}, err
	}
	written, err := parseSingleOrSliceIssues(out)
	if err != nil {
		return Task{}, fmt.Errorf("parse br update: %w", err)
	}
	// br update reports only a few fields, so read the rest back.
	task, err := b.Get(ctx, id)
	if err != nil {
		return Task{}, fmt.Errorf("br update applied, but reading %s back failed: %w", id, err)
	}
	if len(written) > 0 {
		task = overlayBRUpdate(task, written[0])
	}
	return task, nil
}

func brUpdateArgs(id string, input UpdateInput) []string {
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
		args = appendFlag(args, "--assignee", "--assignee", *input.Assignee)
	}
	if input.ClearDefer {
		args = append(args, "--defer", "")
	} else if input.DeferUntil != nil {
		args = append(args, "--defer", input.DeferUntil.UTC().Format(time.RFC3339))
	}
	return args
}

// isBRDescriptionGuard reports whether br refused an update because it clears
// the description or keeps less than half of it. br checks this before writing
// anything.
func isBRDescriptionGuard(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "refusing to overwrite") && strings.Contains(msg, "'description'")
}

// replaceDescription applies input after br's description guard refused it. The
// other fields go first and without --force, which would also let a blocked
// task start; only then is the description alone forced.
func (b *BRSQLite) replaceDescription(ctx context.Context, id string, input UpdateInput) ([]byte, error) {
	rest := input
	rest.Description = nil
	restArgs := brUpdateArgs(id, rest)
	if len(restArgs) > 2 {
		if _, err := b.run(ctx, restArgs...); err != nil {
			return nil, err
		}
	}
	args := append(brUpdateArgs(id, UpdateInput{Description: input.Description}), "--force")
	out, err := b.run(ctx, args...)
	if err != nil && len(restArgs) > 2 {
		return nil, fmt.Errorf("br updated the other fields of %s but not its description: %w", id, err)
	}
	return out, err
}

// overlayBRUpdate returns base with the fields that br update reports.
func overlayBRUpdate(base, written Task) Task {
	base.Title = written.Title
	base.Status = written.Status
	base.State = written.State
	base.Priority = written.Priority
	base.Assignee = written.Assignee
	if written.UpdatedAt != nil {
		base.UpdatedAt = written.UpdatedAt
	}
	return base
}

// Claim atomically claims a task for the configured actor.
func (b *BRSQLite) Claim(ctx context.Context, id string) (Task, error) {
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
		// The task was closed or blocked: not claimable, like the check above.
		if strings.Contains(err.Error(), "cannot claim ") {
			return Task{}, fmt.Errorf("%w: %w", ErrLostRace, err)
		}
		return Task{}, err
	}
	tasks, err := parseSingleOrSliceIssues(out)
	if err != nil {
		return Task{}, fmt.Errorf("parse br claim: %w", err)
	}
	if len(tasks) == 0 {
		return b.Get(ctx, id)
	}
	// br update reports only a few fields; the rest were just read.
	return overlayBRUpdate(cur, tasks[0]), nil
}

// Release releases a claimed task back to open if owned by the configured actor.
func (b *BRSQLite) Release(ctx context.Context, id string) error {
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
	_, err = b.run(ctx, "update", id, "--status", "open", "--assignee", "")
	return err
}

// Heartbeat verifies the task is still claimed by the configured actor.
func (b *BRSQLite) Heartbeat(ctx context.Context, id string) error {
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

// Close closes a task via br close --json.
func (b *BRSQLite) Close(ctx context.Context, id string, input CloseInput) error {
	if b.readOnly {
		return fmt.Errorf("%w: Close", ErrReadOnly)
	}
	if err := validateBeadsID(id); err != nil {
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
	if err != nil && !errors.Is(err, ErrNotFound) && strings.Contains(err.Error(), ": already closed") {
		return nil // closing a closed task is a no-op, as with bd
	}
	return err
}

// AddDependency records that id depends on dependsOnID.
func (b *BRSQLite) AddDependency(ctx context.Context, id, dependsOnID string) error {
	if b.readOnly {
		return fmt.Errorf("%w: AddDependency", ErrReadOnly)
	}
	if err := validateBeadsID(id, dependsOnID); err != nil {
		return err
	}
	if err := rejectPartialIDs(ctx, b.Get, id, dependsOnID); err != nil {
		return err
	}
	_, err := b.run(ctx, "dep", "add", id, dependsOnID)
	return err
}

// RemoveDependency removes a dependency edge between id and dependsOnID.
func (b *BRSQLite) RemoveDependency(ctx context.Context, id, dependsOnID string) error {
	if b.readOnly {
		return fmt.Errorf("%w: RemoveDependency", ErrReadOnly)
	}
	if err := validateBeadsID(id, dependsOnID); err != nil {
		return err
	}
	if err := rejectPartialIDs(ctx, b.Get, id, dependsOnID); err != nil {
		return err
	}
	_, err := b.run(ctx, "dep", "remove", id, dependsOnID)
	return err
}

// Dependencies lists dependencies for id.
func (b *BRSQLite) Dependencies(ctx context.Context, id string) ([]DependencyRef, error) {
	if err := validateBeadsID(id); err != nil {
		return nil, err
	}
	if err := rejectPartialIDs(ctx, b.Get, id); err != nil {
		return nil, err
	}
	return b.dependencies(ctx, id)
}

// dependencies is Dependencies for an ID br itself reported.
func (b *BRSQLite) dependencies(ctx context.Context, id string) ([]DependencyRef, error) {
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
	return rawDepsToRefs(raws), nil
}

// AddLabel attaches a label to a task.
func (b *BRSQLite) AddLabel(ctx context.Context, id, label string) error {
	if b.readOnly {
		return fmt.Errorf("%w: AddLabel", ErrReadOnly)
	}
	if err := validateBeadsID(id); err != nil {
		return err
	}
	if err := validateLabelArg(label); err != nil {
		return err
	}
	if err := rejectPartialIDs(ctx, b.Get, id); err != nil {
		return err
	}
	_, err := b.run(ctx, appendPositionalFlag([]string{"label", "add", id}, "--label", label)...)
	return err
}

// RemoveLabel detaches a label from a task.
func (b *BRSQLite) RemoveLabel(ctx context.Context, id, label string) error {
	if b.readOnly {
		return fmt.Errorf("%w: RemoveLabel", ErrReadOnly)
	}
	if err := validateBeadsID(id); err != nil {
		return err
	}
	if err := validateLabelArg(label); err != nil {
		return err
	}
	if err := rejectPartialIDs(ctx, b.Get, id); err != nil {
		return err
	}
	_, err := b.run(ctx, appendPositionalFlag([]string{"label", "remove", id}, "--label", label)...)
	return err
}

// AddComment appends a comment to a task.
func (b *BRSQLite) AddComment(ctx context.Context, id, body string) error {
	if b.readOnly {
		return fmt.Errorf("%w: AddComment", ErrReadOnly)
	}
	if err := validateCommentBody(body); err != nil {
		return err
	}
	if err := validateBeadsID(id); err != nil {
		return err
	}
	if err := rejectPartialIDs(ctx, b.Get, id); err != nil {
		return err
	}
	_, err := b.run(ctx, appendPositionalFlag([]string{"comments", "add", id}, "--message", body)...)
	return err
}

// Comments lists comments on a task.
func (b *BRSQLite) Comments(ctx context.Context, id string) ([]Comment, error) {
	if err := validateBeadsID(id); err != nil {
		return nil, err
	}
	if err := rejectPartialIDs(ctx, b.Get, id); err != nil {
		return nil, err
	}
	return b.comments(ctx, id)
}

// comments is Comments for an ID br itself reported.
func (b *BRSQLite) comments(ctx context.Context, id string) ([]Comment, error) {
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
	if b.readOnly {
		return fmt.Errorf("%w: SetMetadata", ErrReadOnly)
	}
	return fmt.Errorf("%w: br-sqlite CLI does not expose task metadata", ErrUnsupported)
}
