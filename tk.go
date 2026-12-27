package taskstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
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
	// "command not found" is a shell complaining about a missing tool.
	if (strings.Contains(msg, "not found") && !strings.Contains(msg, "command not found")) || strings.Contains(msg, "no ticket") {
		return "", fmt.Errorf("%w: %s", ErrNotFound, msg)
	}
	if strings.Contains(msg, "error: invalid status") {
		return "", fmt.Errorf("%w: %s", ErrUnsupported, msg)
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

	fm, err := parseTKFrontmatter(fmText)
	if err != nil {
		return Task{}, nil, fmt.Errorf("parse tk frontmatter: %w", err)
	}
	body = stripTKShowSections(body, fm)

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

	desc, comments = splitTKNotes(fm.ID, desc)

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

// parseTKFrontmatter decodes a ticket's frontmatter. tk writes values verbatim,
// without YAML quoting, so a value such as "@octocat" or "Team: Core" is not
// valid YAML. Such lines are read the way tk reads them: as raw text.
func parseTKFrontmatter(text string) (tkFrontmatter, error) {
	var fm tkFrontmatter
	yamlErr := yaml.Unmarshal([]byte(text), &fm)
	if yamlErr == nil {
		return fm, nil
	}
	fm = tkFrontmatter{}
	// Group each top-level key with its indented or list continuation lines.
	var blocks []string
	for _, line := range strings.Split(text, "\n") {
		if len(blocks) > 0 && (line == "" || strings.ContainsAny(line[:1], " \t-#")) {
			blocks[len(blocks)-1] += "\n" + line
			continue
		}
		blocks = append(blocks, line)
	}
	for _, block := range blocks {
		next := fm
		if yaml.Unmarshal([]byte(block), &next) == nil {
			fm = next
			continue
		}
		key, value, _ := strings.Cut(block, ":")
		value = strings.TrimSpace(value)
		if strings.Contains(value, "\n") {
			return tkFrontmatter{}, yamlErr
		}
		switch key {
		case "id":
			fm.ID = value
		case "status":
			fm.Status = value
		case "created":
			fm.Created = value
		case "type":
			fm.Type = value
		case "assignee":
			fm.Assignee = value
		case "deps":
			fm.Deps = splitTKList(value)
		case "links":
			fm.Links = splitTKList(value)
		case "tags":
			fm.Tags = splitTKList(value)
		case "priority":
			return tkFrontmatter{}, yamlErr
		}
	}
	return fm, nil
}

func splitTKList(value string) []string {
	value = strings.TrimSuffix(strings.TrimPrefix(value, "["), "]")
	return normalizeLabels(strings.Split(value, ","))
}

var tkRelationLine = regexp.MustCompile(`^- (\S+) \[[^\]]*\]( .*)?$`)

// stripTKShowSections removes the relationship sections `tk show` appends after
// the ticket file's own content, in this order: Blockers, Blocking, Children,
// Linked. Only trailing sections in tk's exact format are removed, so the same
// headings written by a user survive.
func stripTKShowSections(body string, fm tkFrontmatter) string {
	for _, section := range []struct {
		name string
		ids  []string // when non-nil, the only IDs the section can list
	}{
		{"Linked", append([]string{}, fm.Links...)},
		{"Children", nil},
		{"Blocking", nil},
		{"Blockers", append([]string{}, fm.Deps...)},
	} {
		text := "\n" + body
		heading := "\n## " + section.name + "\n\n"
		idx := strings.LastIndex(text, heading)
		if idx == -1 {
			continue
		}
		generated := true
		for _, line := range strings.Split(text[idx+len(heading):], "\n") {
			m := tkRelationLine.FindStringSubmatch(line)
			if m == nil || (section.ids != nil && !slices.Contains(section.ids, m[1])) {
				generated = false
				break
			}
		}
		if generated {
			body = strings.TrimSpace(text[:idx])
		}
	}
	return body
}

var (
	tkNotesHeading = regexp.MustCompile(`(?m)^## Notes.*$`)
	// tk add-note writes "\n**<timestamp>**\n\n<text>\n".
	tkNoteStamp = regexp.MustCompile(`(?m)(?:\A|\n)\*\*(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ)\*\*(?:\n\n|\s*\z)`)
)

// splitTKNotes separates a ticket body into its description and notes. Each
// timestamped entry is one comment, whatever paragraphs it holds. Text under a
// "## Notes" heading without a timestamp is one comment per paragraph.
func splitTKNotes(id, body string) (string, []Comment) {
	heading := tkNotesHeading.FindStringIndex(body)
	if heading == nil {
		return body, nil
	}
	first := len(body)
	stamps := tkNoteStamp.FindAllStringSubmatchIndex(body[heading[0]:], -1)
	if len(stamps) > 0 {
		first = heading[0] + stamps[0][0]
	}

	// tk appends to any section whose heading starts with "## Notes", so a
	// heading such as "## Notes about scope" belongs to the description.
	desc := body[:first]
	var comments []Comment
	text := "\n" + desc + "\n"
	if idx := strings.Index(text, "\n## Notes\n"); idx != -1 {
		desc = text[:idx]
		for _, chunk := range strings.Split(text[idx+len("\n## Notes\n"):], "\n\n") {
			if chunk = strings.TrimSpace(chunk); chunk != "" {
				comments = append(comments, Comment{IssueID: id, Body: chunk})
			}
		}
	}
	for i, m := range stamps {
		end := len(body)
		if i+1 < len(stamps) {
			end = heading[0] + stamps[i+1][0]
		}
		if text := strings.TrimSpace(body[heading[0]+m[1] : end]); text != "" {
			comments = append(comments, Comment{
				IssueID:   id,
				Body:      text,
				CreatedAt: parseFlexibleTime(body[heading[0]+m[2] : heading[0]+m[3]]),
			})
		}
	}
	return strings.TrimSpace(desc), comments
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

// tkTicketFile is the part of a ticket file needed to list it.
type tkTicketFile struct {
	id, status string
	modTime    time.Time
}

// ticketFiles scans the tickets directory the way tk does (`*.md` files, raw
// id and status lines). ok is false when there is no readable directory, in
// which case the caller leaves the outcome to tk itself.
func (t *TK) ticketFiles() (files []tkTicketFile, ok bool, err error) {
	dir := resolveTKTicketsDirWithEnv(t.dir, t.env)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, false, nil
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".md") || strings.HasPrefix(name, ".") {
			continue
		}
		path := filepath.Join(dir, name)
		info, err := os.Stat(path)
		if err == nil && info.IsDir() {
			continue
		}
		var data []byte
		if err == nil {
			data, err = os.ReadFile(path)
		}
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, false, err
		}
		file := tkTicketFile{modTime: info.ModTime()}
		inFront := false
		for _, line := range strings.Split(string(data), "\n") {
			line = strings.TrimSuffix(line, "\r")
			if line == "---" {
				if inFront {
					break
				}
				inFront = true
				continue
			}
			if !inFront {
				continue
			}
			if value, found := strings.CutPrefix(line, "id:"); found {
				file.id = strings.TrimSpace(value)
			} else if value, found := strings.CutPrefix(line, "status:"); found {
				file.status = strings.TrimSpace(value)
			}
		}
		files = append(files, file)
	}
	return files, true, nil
}

// listIDs returns the ticket IDs tk reports for ready, blocked and, when
// requested, closed tickets.
func (t *TK) listIDs(ctx context.Context, blocked, closed bool) ([]string, error) {
	files, scanned, err := t.ticketFiles()
	if err != nil {
		return nil, &AdapterError{Category: "tk_cli", Cause: err}
	}
	if scanned && len(files) == 0 {
		// tk hands awk an unmatched glob here and exits non-zero.
		return nil, nil
	}
	cmds := [][]string{{"ready"}}
	if blocked {
		cmds = append(cmds, []string{"blocked"})
	}
	if closed && !scanned {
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
	if closed && scanned {
		// `tk closed` only considers the 100 most recently modified files,
		// whatever its --limit, so closed tickets come from the scan, in the
		// same newest-first order.
		slices.SortStableFunc(files, func(a, b tkTicketFile) int { return b.modTime.Compare(a.modTime) })
		for _, file := range files {
			if file.id != "" && (file.status == "closed" || file.status == "done") && !slices.Contains(ids, file.id) {
				ids = append(ids, file.id)
			}
		}
	}
	return ids, nil
}

// ticketGone reports whether no ticket file carries id any more, so a ticket
// deleted after it was listed can be told from one tk cannot show.
func (t *TK) ticketGone(id string) bool {
	files, scanned, err := t.ticketFiles()
	return err == nil && scanned && !slices.ContainsFunc(files, func(f tkTicketFile) bool { return f.id == id })
}

func (t *TK) hydrate(ctx context.Context, ids []string, query ListQuery) ([]Task, error) {
	tasks := make([]Task, 0, len(ids))
	for _, id := range ids {
		task, comments, err := t.getWithComments(ctx, id)
		if errors.Is(err, ErrNotFound) && t.ticketGone(id) {
			continue
		}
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

// List returns tasks across ready, blocked, and (when query.IncludeClosed is
// true or query.Statuses contains StatusClosed) closed tickets.
func (t *TK) List(ctx context.Context, query ListQuery) ([]Task, error) {
	ids, err := t.listIDs(ctx, true, query.includesClosed())
	if err != nil {
		return nil, err
	}
	return t.hydrate(ctx, ids, query)
}

// Ready returns unblocked open tickets from tk ready. tk also reports tickets
// already in progress, which Claim refuses, so those are returned only when
// query.Statuses asks for them.
func (t *TK) Ready(ctx context.Context, query ListQuery) ([]Task, error) {
	if len(query.Statuses) == 0 {
		query.Statuses = []Status{StatusOpen}
	}
	ids, err := t.listIDs(ctx, false, false)
	if err != nil {
		return nil, err
	}
	return t.hydrate(ctx, ids, query)
}

// getWithComments shows exactly the ticket named id. tk resolves partial IDs,
// glob patterns and relative paths to whatever single file matches, so an ID
// that is not the shown ticket's own is ErrNotFound.
func (t *TK) getWithComments(ctx context.Context, id string) (Task, []Comment, error) {
	if id == "" || strings.ContainsAny(id, "/\\\x00") {
		return Task{}, nil, fmt.Errorf("%w: invalid tk ticket ID %q", ErrNotFound, id)
	}
	// tk has no "--" separator, so `tk show --help` would print usage and exit 0.
	if err := validateTaskID(id); err != nil {
		return Task{}, nil, err
	}
	out, err := t.run(ctx, "show", id)
	if err != nil {
		return Task{}, nil, err
	}
	task, comments, err := parseTKShow(out)
	if err != nil {
		return Task{}, nil, err
	}
	if task.ID != id {
		return Task{}, nil, fmt.Errorf("%w: %q (tk resolved it to %q)", ErrNotFound, id, task.ID)
	}
	return task, comments, nil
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

// validateTKCreate rejects values that would not read back as given. tk writes
// them verbatim into a line-based file, so a newline could inject frontmatter
// and a comma in a label would split it.
func validateTKCreate(input CreateInput, labels []string) error {
	if strings.ContainsAny(strings.TrimSpace(input.Title), "\r\n") {
		return fmt.Errorf("%w: tk title must be a single line", ErrInvalidConfig)
	}
	for _, field := range []struct{ name, value string }{{"type", input.Type}, {"assignee", input.Assignee}} {
		fm, err := parseTKFrontmatter("assignee: " + field.value)
		if err != nil || strings.ContainsAny(field.value, "\r\n") || fm.Assignee != strings.TrimSpace(field.value) {
			return fmt.Errorf("%w: tk cannot store %s %q", ErrInvalidConfig, field.name, field.value)
		}
	}
	for _, label := range labels {
		fm, err := parseTKFrontmatter("tags: [" + label + "]")
		if err != nil || strings.ContainsAny(label, ",[]\r\n") || !slices.Equal(fm.Tags, []string{label}) {
			return fmt.Errorf("%w: tk cannot store label %q", ErrInvalidConfig, label)
		}
	}
	fm, err := parseTKFrontmatter("tags: [" + strings.Join(labels, ", ") + "]")
	if err != nil || !slices.Equal(normalizeLabels(fm.Tags), labels) {
		return fmt.Errorf("%w: tk cannot store labels %q", ErrInvalidConfig, labels)
	}
	return nil
}

// Create creates a ticket via tk create. It returns ErrUnsupported if
// input.Metadata is non-empty because tk does not support key-value metadata,
// and ErrInvalidConfig for a multi-line title or a type, assignee or label that
// tk's file format cannot represent.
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
	labels := normalizeLabels(input.Labels)
	if err := validateTKCreate(input, labels); err != nil {
		return Task{}, err
	}
	title := input.Title
	if strings.HasPrefix(title, "-") {
		// tk has no "--" separator; a leading space keeps the title from being
		// parsed as an option and is trimmed when the ticket is read.
		title = " " + title
	}
	args := []string{"create", title}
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
	if len(labels) > 0 {
		args = append(args, "--tags", strings.Join(labels, ","))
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

// Update supports status transitions via tk status. Other field edits, and
// statuses tk does not store (it accepts open, in_progress and closed), return
// ErrUnsupported without writing anything.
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
		if _, err := t.Get(ctx, id); err != nil {
			return Task{}, err
		}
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
	cur, err := t.Get(ctx, id)
	if err != nil {
		return err
	}
	if input.IfAssignee != "" && cur.Assignee != input.IfAssignee {
		return fmt.Errorf("%w: assignee %q != %q", ErrLostRace, cur.Assignee, input.IfAssignee)
	}
	if cur.Status == StatusClosed {
		// Closing a closed ticket is a no-op, as with br and bd; without this
		// every repeat would append another "Close reason" note.
		return nil
	}
	if input.Reason != "" {
		if _, err := t.run(ctx, "add-note", id, "Close reason: "+input.Reason); err != nil {
			return err
		}
	}
	_, err = t.run(ctx, "close", id)
	return err
}

// dependencyEdge resolves both tickets exactly and reports whether id already
// depends on dependsOnID. tk edits the deps line by substring, so it mistakes
// "a-12" for "a-1"; clash is non-nil when another dependency contains
// dependsOnID, which makes any edit unsafe.
func (t *TK) dependencyEdge(ctx context.Context, id, dependsOnID string) (exists bool, clash, err error) {
	cur, err := t.Get(ctx, id)
	if err != nil {
		return false, nil, err
	}
	if _, err := t.Get(ctx, dependsOnID); err != nil {
		return false, nil, err
	}
	for _, dep := range cur.BlockedBy {
		if dep.ID == dependsOnID {
			exists = true
		} else if strings.Contains(dep.ID, dependsOnID) {
			clash = &AdapterError{
				Category: "tk_cli",
				Cause:    fmt.Errorf("tk cannot edit dependency %q of %s: it is part of existing dependency %q", dependsOnID, id, dep.ID),
			}
		}
	}
	return exists, clash, nil
}

// AddDependency records that id depends on dependsOnID via tk dep.
func (t *TK) AddDependency(ctx context.Context, id, dependsOnID string) error {
	if t.readOnly {
		return fmt.Errorf("%w: AddDependency", ErrReadOnly)
	}
	exists, clash, err := t.dependencyEdge(ctx, id, dependsOnID)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	if clash != nil {
		return clash
	}
	_, err = t.run(ctx, "dep", id, dependsOnID)
	return err
}

// RemoveDependency removes a dependency via tk undep.
func (t *TK) RemoveDependency(ctx context.Context, id, dependsOnID string) error {
	if t.readOnly {
		return fmt.Errorf("%w: RemoveDependency", ErrReadOnly)
	}
	exists, clash, err := t.dependencyEdge(ctx, id, dependsOnID)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("%w: %s does not depend on %s", ErrNotFound, id, dependsOnID)
	}
	if clash != nil {
		return clash
	}
	_, err = t.run(ctx, "undep", id, dependsOnID)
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
	if strings.TrimSpace(body) == "" {
		// tk would store a bare timestamp, which reads back as no comment.
		return fmt.Errorf("%w: comment body must not be empty", ErrInvalidConfig)
	}
	if _, err := t.Get(ctx, id); err != nil {
		return err
	}
	_, err := t.run(ctx, "add-note", id, body)
	return err
}

// Comments parses notes from tk show.
func (t *TK) Comments(ctx context.Context, id string) ([]Comment, error) {
	_, comments, err := t.getWithComments(ctx, id)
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
