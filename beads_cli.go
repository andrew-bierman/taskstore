package taskstore

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
)

type rawBeadsIssue struct {
	RecordType         string            `json:"_type"`
	ID                 string            `json:"id"`
	Title              string            `json:"title"`
	Description        string            `json:"description"`
	Design             string            `json:"design"`
	Notes              string            `json:"notes"`
	AcceptanceCriteria string            `json:"acceptance_criteria"`
	Status             string            `json:"status"`
	IssueType          string            `json:"issue_type"`
	Priority           int               `json:"priority"`
	Assignee           string            `json:"assignee"`
	Owner              string            `json:"owner"`
	Labels             []string          `json:"labels"`
	Metadata           rawBeadsMetadata  `json:"metadata"`
	Revision           string            `json:"revision"`
	CloseReason        string            `json:"close_reason"`
	CreatedAt          string            `json:"created_at"`
	UpdatedAt          string            `json:"updated_at"`
	ClosedAt           string            `json:"closed_at"`
	DeferUntil         string            `json:"defer_until"`
	BlockedBy          []rawBeadsDep     `json:"blocked_by"`
	Deps               []rawBeadsDep     `json:"dependencies"`
	DependencyCount    int               `json:"dependency_count"`
	Comments           []rawBeadsComment `json:"comments"`
}

// rawBeadsMetadata decodes a metadata object whose values may be any JSON type:
// bd stores `--set-metadata n=5` as a number, and one such value must not fail
// the decoding of every task in the same response. Non-string values keep their
// JSON text.
type rawBeadsMetadata map[string]string

// UnmarshalJSON implements [json.Unmarshaler].
func (m *rawBeadsMetadata) UnmarshalJSON(data []byte) error {
	// A malformed or non-object metadata value must not fail decoding of every
	// task in the same response; treat it as absent metadata instead.
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil || raw == nil {
		*m = nil
		return nil
	}
	out := make(rawBeadsMetadata, len(raw))
	for k, v := range raw {
		var s string
		if err := json.Unmarshal(v, &s); err != nil { // null decodes to ""
			var compact bytes.Buffer
			if err := json.Compact(&compact, v); err != nil {
				continue
			}
			s = compact.String()
		}
		out[k] = s
	}
	*m = out
	return nil
}

type rawBeadsDep struct {
	ID          string `json:"id"`
	IssueID     string `json:"issue_id"`
	DependsOnID string `json:"depends_on_id"`
	Title       string `json:"title"`
	Type        string `json:"type"`
	DepType     string `json:"dependency_type"`
}

type rawBeadsComment struct {
	ID        json.RawMessage `json:"id"`
	IssueID   string          `json:"issue_id"`
	Author    string          `json:"author"`
	Text      string          `json:"text"`
	Body      string          `json:"body"`
	CreatedAt string          `json:"created_at"`
}

func resolveBinary(configured, fallback string) (string, error) {
	return resolveBinaryWithEnv(configured, fallback, envPolicy{})
}

func resolveBinaryWithEnv(configured, fallback string, env envPolicy) (string, error) {
	bin := strings.TrimSpace(configured)
	if bin == "" {
		bin = fallback
	}
	var (
		resolved string
		err      error
	)
	if env.isDefault() || hasPathSeparator(bin) {
		resolved, err = exec.LookPath(bin)
	} else {
		resolved, err = lookPathInEnv(bin, env)
	}
	if err != nil {
		return "", fmt.Errorf("%w: locate %q: %v", ErrInvalidConfig, bin, err)
	}
	// A relative result (a "./tool" Binary, a relative PATH entry) was located
	// against this process's working directory, but the subprocess runs in
	// Config.Path, which would resolve it to a different file or none.
	if !filepath.IsAbs(resolved) {
		abs, absErr := filepath.Abs(resolved)
		if absErr != nil {
			return "", fmt.Errorf("%w: locate %q: %v", ErrInvalidConfig, bin, absErr)
		}
		resolved = abs
	}
	return resolved, nil
}

func hasPathSeparator(p string) bool {
	if strings.ContainsRune(p, filepath.Separator) {
		return true
	}
	if runtime.GOOS == "windows" {
		return strings.ContainsAny(p, `/\:`)
	}
	return false
}

func lookPathInEnv(name string, env envPolicy) (string, error) {
	pathEnv := env.getenv("PATH")
	if pathEnv == "" {
		return "", fmt.Errorf("executable %q not found (PATH is empty in configured env)", name)
	}
	var exts []string
	if runtime.GOOS == "windows" {
		pathExt := env.getenv("PATHEXT")
		if pathExt == "" {
			pathExt = ".COM;.EXE;.BAT;.CMD"
		}
		for _, ext := range strings.Split(pathExt, ";") {
			ext = strings.TrimSpace(ext)
			if ext != "" {
				if ext[0] != '.' {
					ext = "." + ext
				}
				exts = append(exts, strings.ToLower(ext))
			}
		}
	}
	for _, dir := range filepath.SplitList(pathEnv) {
		if dir == "" {
			dir = "."
		}
		candidates := []string{filepath.Join(dir, name)}
		if runtime.GOOS == "windows" && filepath.Ext(name) == "" {
			candidates = make([]string, 0, len(exts))
			for _, ext := range exts {
				candidates = append(candidates, filepath.Join(dir, name+ext))
			}
		}
		for _, cand := range candidates {
			info, err := os.Stat(cand)
			if err != nil || !info.Mode().IsRegular() {
				continue
			}
			if runtime.GOOS == "windows" || info.Mode()&0o111 != 0 {
				return cand, nil
			}
		}
	}
	return "", fmt.Errorf("executable %q not found in configured PATH", name)
}

func parseFlexibleTime(s string) *time.Time {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05",
		"2006-01-02",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			u := t.UTC()
			return &u
		}
	}
	return nil
}

func normalizeStatus(s string) Status {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "open", "ready":
		return StatusOpen
	case "in_progress", "in-progress":
		return StatusInProgress
	case "blocked":
		return StatusBlocked
	case "deferred":
		return StatusDeferred
	case "closed":
		return StatusClosed
	case "needs-human", "needs_human":
		return StatusNeedsHuman
	default:
		return Status(strings.ToLower(strings.TrimSpace(s)))
	}
}

// maxStatusInputLen bounds a caller-supplied status value that is passed to a
// tracker CLI as a single argv element.
const maxStatusInputLen = 64

// validateStatusInput rejects status values that cannot be handed to a tracker
// CLI safely as one argv element: empty or whitespace-only values, values
// containing whitespace or control characters, values starting with "-" (the
// CLI parses those as a flag rather than a value), and values longer than
// maxStatusInputLen bytes. Rejections wrap [ErrInvalidConfig] and must be
// reported before any subprocess is spawned so a bad status never partially
// applies the other fields of an [UpdateInput].
//
// Well-formed unknown status names are deliberately accepted: bd supports
// user-configured statuses (`bd config set status.custom`) and br stores
// arbitrary status strings, so an allow-list would break existing callers. A
// tracker that refuses a well-formed status is surfaced by the adapter (for bd,
// as [ErrUnsupported]).
func validateStatusInput(s Status) error {
	raw := string(s)
	if strings.TrimSpace(raw) == "" {
		return fmt.Errorf("%w: status must not be empty", ErrInvalidConfig)
	}
	for _, r := range raw {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%w: status %q must not contain whitespace or control characters", ErrInvalidConfig, raw)
		}
	}
	if strings.HasPrefix(raw, "-") {
		return fmt.Errorf("%w: status %q must not start with '-'", ErrInvalidConfig, raw)
	}
	if len(raw) > maxStatusInputLen {
		return fmt.Errorf("%w: status is %d bytes, limit is %d", ErrInvalidConfig, len(raw), maxStatusInputLen)
	}
	return nil
}

// cliArgsOwnedFlags are the flags the br and bd adapters append to every
// invocation that Config.CLIArgs can reach, so repeating one would leave the
// CLI with two occurrences whose precedence is not guaranteed. Config.CLIArgs
// rejects them at construction time instead.
//
// Only flags the adapters can actually duplicate are listed. `--readonly` (bd)
// and `--no-auto-import` (br) are added solely when Config.ReadOnly is true,
// and a non-empty CLIArgs is already rejected in that mode, so they can never
// collide with the adapter's own argument and callers may pass them freely.
var cliArgsOwnedFlags = []string{"--json", "--actor", "--lock-timeout"}

// cliArgsOwnedFlagPrefixes are the `--flag=value` spellings of
// cliArgsOwnedFlags that must be rejected for the same reason. Only
// `--lock-timeout` has one: br always appends `--lock-timeout` itself (5
// seconds by default, configurable via [Config.BRLockTimeout]), and which
// occurrence a clap-based CLI honours is unverified.
var cliArgsOwnedFlagPrefixes = []string{"--lock-timeout="}

// validateCLIArgs rejects Config.CLIArgs values the CLI adapters cannot pass
// through safely, before any subprocess is spawned: a non-empty CLIArgs when
// Config.ReadOnly is true (arbitrary flags could make a read-only invocation
// mutate the workspace), any element containing a NUL byte (which cannot cross
// the process boundary), and any element equal to a flag the adapter appends
// itself — `--json` (br run and bd run always append it), `--actor` (br and bd
// append it whenever Config.Actor is set; rejected unconditionally for
// simplicity, because the adapter's own value would then be ambiguous), and
// `--lock-timeout` including its `--lock-timeout=VALUE` form (br always appends
// `--lock-timeout` itself: 5 seconds by default, configurable via
// [Config.BRLockTimeout]). `--readonly` and `--no-auto-import` are accepted:
// the adapters add them only in read-only mode, where CLIArgs is rejected
// anyway, so they cannot be duplicated. Rejections wrap [ErrInvalidConfig].
// Nil and empty CLIArgs are always valid.
func validateCLIArgs(cfg Config) error {
	if len(cfg.CLIArgs) == 0 {
		return nil
	}
	if cfg.ReadOnly {
		return fmt.Errorf("%w: cli_args is not allowed when read_only is true", ErrInvalidConfig)
	}
	for _, arg := range cfg.CLIArgs {
		if strings.ContainsRune(arg, 0) {
			return fmt.Errorf("%w: cli_args element must not contain a NUL byte", ErrInvalidConfig)
		}
		if slices.Contains(cliArgsOwnedFlags, arg) {
			return fmt.Errorf("%w: cli_args must not contain %q, which the adapter passes itself", ErrInvalidConfig, arg)
		}
		for _, prefix := range cliArgsOwnedFlagPrefixes {
			if strings.HasPrefix(arg, prefix) {
				return fmt.Errorf("%w: cli_args must not contain %q, which the adapter passes itself", ErrInvalidConfig, arg)
			}
		}
	}
	return nil
}

// validateCommentBody rejects a blank comment body so every adapter fails the
// same way before any subprocess or request is issued.
func validateCommentBody(body string) error {
	if strings.TrimSpace(body) == "" {
		return fmt.Errorf("%w: comment body must not be empty", ErrInvalidConfig)
	}
	return nil
}

// validateTaskID rejects IDs that are empty, contain whitespace or control
// characters, or would be parsed as a flag by the tracker CLI:
// `br show --help` prints usage and exits 0, for example.
func validateTaskID(ids ...string) error {
	for _, id := range ids {
		if id == "" || strings.TrimSpace(id) != id {
			return fmt.Errorf("%w: task id %q must not be empty or have surrounding whitespace", ErrInvalidConfig, id)
		}
		if strings.ContainsFunc(id, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
			return fmt.Errorf("%w: task id %q must not contain whitespace or control characters", ErrInvalidConfig, id)
		}
		if strings.HasPrefix(id, "-") {
			return fmt.Errorf("%w: task id %q must not start with '-'", ErrInvalidConfig, id)
		}
	}
	return nil
}

// validateBeadsID guards IDs passed through the Go API (for example Get and
// Update) as strictly as status input: no surrounding whitespace, path or
// control boundary violations, NUL bytes, or flag-like values. IDs returned
// by the backend are normalized before use, so callers cannot smuggle a
// whitespace-padded or path-traversing ID past the CLI's partial-ID lookup.
func validateBeadsID(ids ...string) error {
	for _, id := range ids {
		if err := validateTaskID(id); err != nil {
			return err
		}
		if strings.ContainsAny(id, "/\\?#") {
			return fmt.Errorf("%w: task id %q must not contain path or URL delimiters", ErrInvalidConfig, id)
		}
	}
	return nil
}

// errPartialTaskID marks an ID the tracker CLI expanded to a different task. It
// matches [ErrNotFound]: no task has that ID.
var errPartialTaskID = fmt.Errorf("%w: partial ID", ErrNotFound)

// checkShownID rejects a task the CLI found by expanding id. br and bd resolve
// "bd-a1" to "bd-a1f" when nothing matches exactly.
func checkShownID(id string, shown Task) error {
	if shown.ID != id {
		return fmt.Errorf("%w %q (the CLI resolved it to %q)", errPartialTaskID, id, shown.ID)
	}
	return nil
}

// rejectPartialIDs fails when the CLI would apply a command for one of ids to a
// different task. An ID that matches nothing passes, so the command itself
// reports it, or cleans up a dependency on a deleted task. External references
// name no local task.
func rejectPartialIDs(ctx context.Context, get func(context.Context, string) (Task, error), ids ...string) error {
	for _, id := range ids {
		if strings.HasPrefix(id, "external:") {
			continue
		}
		if _, err := get(ctx, id); err != nil && (!errors.Is(err, ErrNotFound) || errors.Is(err, errPartialTaskID)) {
			return err
		}
	}
	return nil
}

// validateLabelArg rejects a blank label passed to AddLabel or RemoveLabel, as
// every other adapter does, before any subprocess is spawned.
func validateLabelArg(label string) error {
	if strings.TrimSpace(label) == "" {
		return fmt.Errorf("%w: label must not be empty", ErrInvalidConfig)
	}
	return validateBeadsLabels(label)
}

// validateBeadsLabels rejects labels containing a comma, which br and bd both
// treat as a separator, so "a,b" would add (or remove) two other labels.
func validateBeadsLabels(labels ...string) error {
	for _, l := range labels {
		if strings.Contains(l, ",") {
			return fmt.Errorf("%w: label %q must not contain ','", ErrInvalidConfig, l)
		}
	}
	return nil
}

// appendFlag appends flag and value to args. A value starting with "-" is
// joined to the flag's long form, because the CLI could otherwise parse the
// value as another flag.
func appendFlag(args []string, flag, long, value string) []string {
	if strings.HasPrefix(value, "-") {
		return append(args, long+"="+value)
	}
	return append(args, flag, value)
}

// createTitleArg returns the title as the create command's positional argument,
// or as --title=VALUE when it starts with "-".
func createTitleArg(title string) string {
	if strings.HasPrefix(title, "-") {
		return "--title=" + title
	}
	return title
}

func normalizeLabels(labels []string) []string {
	if len(labels) == 0 {
		return nil
	}
	out := make([]string, 0, len(labels))
	for _, l := range labels {
		l = strings.TrimSpace(l)
		if l != "" && !slices.Contains(out, l) {
			out = append(out, l)
		}
	}
	return out
}

func (r rawBeadsIssue) toTask() Task {
	t := Task{
		ID:                 r.ID,
		Title:              r.Title,
		Description:        r.Description,
		Design:             r.Design,
		Notes:              r.Notes,
		AcceptanceCriteria: r.AcceptanceCriteria,
		Status:             normalizeStatus(r.Status),
		State:              r.Status,
		Type:               r.IssueType,
		Priority:           r.Priority,
		Assignee:           r.Assignee,
		Owner:              r.Owner,
		Labels:             normalizeLabels(r.Labels),
		Metadata:           r.Metadata,
		Revision:           r.Revision,
		CloseReason:        r.CloseReason,
		CreatedAt:          parseFlexibleTime(r.CreatedAt),
		UpdatedAt:          parseFlexibleTime(r.UpdatedAt),
		ClosedAt:           parseFlexibleTime(r.ClosedAt),
		DeferUntil:         parseFlexibleTime(r.DeferUntil),
	}
	deps := r.BlockedBy
	if len(deps) == 0 {
		deps = r.Deps
	}
	t.BlockedBy = rawDepsToRefs(deps)
	t.Comments = rawCommentsToComments(r.Comments, r.ID)
	return t
}

func rawCommentsToComments(raws []rawBeadsComment, defaultIssueID string) []Comment {
	if len(raws) == 0 {
		return nil
	}
	out := make([]Comment, 0, len(raws))
	for _, c := range raws {
		out = append(out, c.toComment(defaultIssueID))
	}
	return out
}

func rawDepsToRefs(deps []rawBeadsDep) []DependencyRef {
	if len(deps) == 0 {
		return nil
	}
	refs := make([]DependencyRef, 0, len(deps))
	for _, d := range deps {
		id := d.DependsOnID
		if id == "" {
			id = d.ID
		}
		if id == "" {
			continue
		}
		typ := d.DepType
		if typ == "" {
			typ = d.Type
		}
		refs = append(refs, DependencyRef{ID: id, Title: d.Title, Type: typ})
	}
	return refs
}

func (c rawBeadsComment) toComment(defaultIssueID string) Comment {
	id := strings.TrimSpace(string(c.ID))
	var str string
	if json.Unmarshal([]byte(id), &str) == nil {
		// A JSON string, or null (which decodes to ""); numbers keep their text.
		id = str
	}
	body := c.Text
	if body == "" {
		body = c.Body
	}
	issueID := c.IssueID
	if issueID == "" {
		issueID = defaultIssueID
	}
	return Comment{
		ID:        id,
		IssueID:   issueID,
		Author:    c.Author,
		Body:      body,
		CreatedAt: parseFlexibleTime(c.CreatedAt),
	}
}

func parseSingleOrSliceRawIssues(data []byte) ([]rawBeadsIssue, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	if trimmed[0] == '[' {
		var raws []rawBeadsIssue
		if err := json.Unmarshal(trimmed, &raws); err != nil {
			return nil, err
		}
		return raws, nil
	}
	if trimmed[0] == '{' {
		var env struct {
			Issues []rawBeadsIssue `json:"issues"`
		}
		if err := json.Unmarshal(trimmed, &env); err == nil && env.Issues != nil {
			return env.Issues, nil
		}
		var single rawBeadsIssue
		if err := json.Unmarshal(trimmed, &single); err != nil {
			return nil, err
		}
		if single.ID == "" {
			return nil, nil
		}
		return []rawBeadsIssue{single}, nil
	}
	return nil, fmt.Errorf("unexpected JSON payload")
}

func parseSingleOrSliceIssues(data []byte) ([]Task, error) {
	raws, err := parseSingleOrSliceRawIssues(data)
	if err != nil {
		return nil, err
	}
	if raws == nil {
		return nil, nil
	}
	out := make([]Task, 0, len(raws))
	for _, r := range raws {
		out = append(out, r.toTask())
	}
	return out, nil
}

// parseJSONLIssues decodes newline-delimited Beads issue records (such as
// `bd export` output), skipping non-issue records when `_type` is set to
// another type and filling missing DependencyRef titles from the parsed set.
func parseJSONLIssues(data []byte) ([]Task, error) {
	reader := bufio.NewReader(bytes.NewReader(data))
	var tasks []Task
	titleByID := make(map[string]string)

	for {
		line, readErr := reader.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var header struct {
				RecordType string `json:"_type"`
			}
			if err := json.Unmarshal(trimmed, &header); err != nil {
				return nil, err
			}
			if header.RecordType == "" || header.RecordType == "issue" {
				var raw rawBeadsIssue
				if err := json.Unmarshal(trimmed, &raw); err != nil {
					return nil, err
				}
				if raw.ID != "" {
					t := raw.toTask()
					titleByID[t.ID] = t.Title
					tasks = append(tasks, t)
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

	for i := range tasks {
		for j := range tasks[i].BlockedBy {
			if tasks[i].BlockedBy[j].Title == "" {
				tasks[i].BlockedBy[j].Title = titleByID[tasks[i].BlockedBy[j].ID]
			}
		}
	}
	return tasks, nil
}

func filterTasks(tasks []Task, q ListQuery) []Task {
	includeClosed := q.includesClosed()
	out := make([]Task, 0, len(tasks))
	for _, t := range tasks {
		if !includeClosed && t.Status == StatusClosed {
			continue
		}
		if len(q.IDs) > 0 && !slices.Contains(q.IDs, t.ID) {
			continue
		}
		if len(q.Statuses) > 0 && !slices.Contains(q.Statuses, t.Status) {
			continue
		}
		if !hasAllLabels(t.Labels, q.Labels) {
			continue
		}
		if !matchesMetadata(t.Metadata, q.Metadata) {
			continue
		}
		out = append(out, t)
		if q.Limit > 0 && len(out) >= q.Limit {
			break
		}
	}
	return out
}

func hasAllLabels(have, want []string) bool {
	if len(want) == 0 {
		return true
	}
	for _, w := range want {
		w = strings.TrimSpace(w)
		if w == "" {
			continue
		}
		if !slices.Contains(have, w) {
			return false
		}
	}
	return true
}

func matchesMetadata(have, want map[string]string) bool {
	if len(want) == 0 {
		return true
	}
	for k, v := range want {
		if have == nil || have[k] != v {
			return false
		}
	}
	return true
}

func formatPriority(p int) string {
	return strconv.Itoa(p)
}
