package taskstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultGHProjectsBinary        = "gh"
	defaultGHProjectsStatusField   = "Status"
	defaultGHProjectsPriorityField = "Priority"
	ghProjectsPageLimit            = 100
	maxGHProjectsPages             = 100
)

// ghRepoPart matches one half of an owner/repo slug. Anything else could
// redirect the REST path, and gh expands {owner}/{repo} placeholders itself.
var ghRepoPart = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

// ghLeadingPriority matches descriptive option names such as "P2 - Low".
var ghLeadingPriority = regexp.MustCompile(`^[Pp]?(\d+)\b`)

// errGHRateLimited marks primary/secondary rate-limit and abuse-detection
// failures so callers neither classify them as ownership errors nor retry them
// as stale field metadata.
var errGHRateLimited = errors.New("github rate limited")

// ghProjectsRunner abstracts subprocess execution for the GitHub Projects v2 adapter.
type ghProjectsRunner interface {
	Run(ctx context.Context, args []string, stdin []byte) ([]byte, []byte, int, error)
}

type ghCLIRunner struct {
	bin  string
	opts subprocessOptions
}

func (r *ghCLIRunner) Run(ctx context.Context, args []string, stdin []byte) ([]byte, []byte, int, error) {
	return runSubprocessWithOptions(ctx, r.opts, r.bin, args, stdin)
}

// GHProjectsConfig configures the GitHub Projects v2 adapter.
//
// Authentication is delegated entirely to the gh CLI (for example via keyring
// or GH_TOKEN in the process environment); GHProjectsConfig never stores tokens.
type GHProjectsConfig struct {
	// Owner is the GitHub user or organization login owning the project
	// (for example, "andrew-bierman"). Falls back to GH_PROJECT_OWNER.
	Owner string `yaml:"owner,omitempty" json:"owner,omitempty"`
	// ProjectNumber is the GitHub Projects v2 number (for example, 5).
	ProjectNumber int `yaml:"project_number,omitempty" json:"project_number,omitempty"`
	// Repo is the optional default "owner/repo" slug used when creating
	// repository issues (for example, "andrew-bierman/taskstore"). When empty,
	// Create creates a DraftIssue directly on the project.
	Repo string `yaml:"repo,omitempty" json:"repo,omitempty"`
	// StatusField overrides the single-select field name used for task status
	// (defaults to "Status").
	StatusField string `yaml:"status_field,omitempty" json:"status_field,omitempty"`
	// PriorityField overrides the single-select field name used for task
	// priority (defaults to "Priority").
	PriorityField string `yaml:"priority_field,omitempty" json:"priority_field,omitempty"`
	// StatusMap optionally overrides or extends the mapping from Project v2
	// Status option names (case-insensitive) to normalized [Status] values.
	StatusMap map[string]Status `yaml:"status_map,omitempty" json:"status_map,omitempty"`
	// Query, when set, is a project filter (for example
	// "repo:andrew-bierman/hare is:issue") and switches every read to the REST
	// API, which costs no GraphQL quota. It requires [Config.ReadOnly].
	Query string `yaml:"query,omitempty" json:"query,omitempty"`
	// Runner optionally overrides gh CLI execution for testing.
	Runner ghProjectsRunner `yaml:"-" json:"-"`
}

// GHProjects implements [TaskStore] against a GitHub Projects v2 board (for example,
// Project #5) via the gh CLI's GraphQL and REST APIs.
type GHProjects struct {
	owner         string
	projectNumber int
	repo          string
	statusField   string
	priorityField string
	statusMap     map[string]Status
	query         string
	runner        ghProjectsRunner
	actor         string
	readOnly      bool

	mu   sync.Mutex
	meta *ghProjectsMeta
}

var _ TaskStore = (*GHProjects)(nil)

// NewGHProjects validates cfg and constructs a [GHProjects] adapter.
func NewGHProjects(cfg Config) (*GHProjects, error) {
	resolved := ResolveConfig(cfg)
	env, err := newEnvPolicy(resolved)
	if err != nil {
		return nil, err
	}
	var hc GHProjectsConfig
	if resolved.GHProjects != nil {
		hc = *resolved.GHProjects
	}

	owner := firstNonEmpty(hc.Owner, env.getenv("GH_PROJECT_OWNER"))
	if owner == "" {
		return nil, fmt.Errorf("%w: gh-projects owner is required", ErrInvalidConfig)
	}
	if strings.ContainsAny(owner, "/?# \t\n") {
		return nil, fmt.Errorf("%w: invalid gh-projects owner %q", ErrInvalidConfig, owner)
	}
	if hc.ProjectNumber <= 0 {
		return nil, fmt.Errorf("%w: gh-projects project_number must be > 0", ErrInvalidConfig)
	}
	repo := strings.TrimSpace(hc.Repo)
	if repo != "" {
		parts := strings.Split(repo, "/")
		valid := len(parts) == 2
		for _, part := range parts {
			valid = valid && ghRepoPart.MatchString(part) && part != "." && part != ".."
		}
		if !valid {
			return nil, fmt.Errorf("%w: invalid gh-projects repo %q (expected owner/repo)", ErrInvalidConfig, repo)
		}
	}

	query := strings.TrimSpace(hc.Query)
	if query != "" {
		if !resolved.ReadOnly {
			return nil, fmt.Errorf("%w: gh-projects query requires read_only", ErrInvalidConfig)
		}
		if !ghRepoPart.MatchString(owner) || owner == "." || owner == ".." {
			return nil, fmt.Errorf("%w: invalid gh-projects owner %q", ErrInvalidConfig, owner)
		}
	}

	statusField := firstNonEmpty(hc.StatusField, defaultGHProjectsStatusField)
	priorityField := firstNonEmpty(hc.PriorityField, defaultGHProjectsPriorityField)

	statusMap := defaultGHProjectsStatusMap()
	for k, v := range hc.StatusMap {
		name := strings.ToLower(strings.TrimSpace(k))
		switch v {
		case StatusOpen, StatusInProgress, StatusBlocked, StatusDeferred, StatusClosed, StatusNeedsHuman:
		default:
			// An unknown status matches no filter and is never treated as closed.
			return nil, fmt.Errorf("%w: gh-projects status_map %q has unknown status %q", ErrInvalidConfig, k, v)
		}
		if name == "" {
			return nil, fmt.Errorf("%w: gh-projects status_map has an empty option name", ErrInvalidConfig)
		}
		statusMap[name] = v
	}

	runner := hc.Runner
	if runner == nil {
		bin, err := resolveBinaryWithEnv(resolved.Binary, defaultGHProjectsBinary, env)
		if err != nil {
			return nil, err
		}
		// Either variable makes gh color its JSON even when stdout is a pipe.
		env.scrub = append(slices.Clone(env.scrub), "CLICOLOR_FORCE", "GH_FORCE_TTY")
		runner = &ghCLIRunner{
			bin: bin,
			opts: subprocessOptions{
				dir:            resolved.Path,
				env:            env,
				maxOutputBytes: resolved.MaxOutputBytes,
				timeout:        resolved.Timeout,
			},
		}
	}

	return &GHProjects{
		owner:         owner,
		projectNumber: hc.ProjectNumber,
		repo:          repo,
		statusField:   statusField,
		priorityField: priorityField,
		statusMap:     statusMap,
		query:         query,
		runner:        runner,
		actor:         strings.TrimSpace(resolved.Actor),
		readOnly:      resolved.ReadOnly,
	}, nil
}

type ghProjectsFieldOption struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type ghProjectsMeta struct {
	ProjectID       string
	StatusFieldID   string
	StatusOptions   map[string]ghProjectsFieldOption // lowercase name -> option
	PriorityFieldID string
	PriorityOptions map[string]ghProjectsFieldOption // lowercase name -> option
}

type ghProjectsGraphQLRequest struct {
	Query     string         `json:"query"`
	Variables map[string]any `json:"variables,omitempty"`
}

type ghProjectsGraphQLError struct {
	Message string `json:"message"`
	Type    string `json:"type,omitempty"`
}

type ghProjectsGraphQLResponse struct {
	Data   json.RawMessage          `json:"data"`
	Errors []ghProjectsGraphQLError `json:"errors,omitempty"`
}

type ghProjectsItem struct {
	ID        string `json:"id"`
	Type      string `json:"type"`
	CreatedAt string `json:"createdAt"`
	UpdatedAt string `json:"updatedAt"`
	Project   *struct {
		ID string `json:"id"`
	} `json:"project"`
	FieldValues struct {
		Nodes []*struct {
			Name     string `json:"name"`
			OptionID string `json:"optionId"`
			Field    *struct {
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"field"`
		} `json:"nodes"`
	} `json:"fieldValues"`
	Content *ghProjectsItemContent `json:"content"`
}

type ghProjectsItemContent struct {
	TypeName   string `json:"__typename"`
	ID         string `json:"id"`
	Number     int    `json:"number"`
	Title      string `json:"title"`
	Body       string `json:"body"`
	State      string `json:"state"`
	CreatedAt  string `json:"createdAt"`
	UpdatedAt  string `json:"updatedAt"`
	ClosedAt   string `json:"closedAt"`
	Repository *struct {
		NameWithOwner string `json:"nameWithOwner"`
	} `json:"repository"`
	Assignees struct {
		Nodes []*struct {
			Login string `json:"login"`
		} `json:"nodes"`
	} `json:"assignees"`
	Labels struct {
		Nodes []*struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"nodes"`
	} `json:"labels"`
	Comments struct {
		TotalCount int `json:"totalCount"`
	} `json:"comments"`
}

// Capabilities probes the GitHub Project v2 board and caches its field metadata.
func (h *GHProjects) Capabilities(ctx context.Context) (Capabilities, error) {
	if h.query != "" {
		if _, _, err := h.restFields(ctx); err != nil {
			return Capabilities{}, err
		}
		return Capabilities{}, nil
	}
	if _, err := h.ensureProjectMeta(ctx); err != nil {
		return Capabilities{}, err
	}
	return Capabilities{
		RenameTask:    true,
		MoveTask:      true,
		MutableLabels: true,
		ListComments:  true,
	}, nil
}

// List returns tasks matching query from the GitHub Project v2 board.
func (h *GHProjects) List(ctx context.Context, query ListQuery) ([]Task, error) {
	items, err := h.listItems(ctx)
	if err != nil {
		return nil, err
	}
	tasks := make([]Task, 0, len(items))
	commentCounts := make(map[string]int, len(items))
	for _, item := range items {
		if ghProjectsRedacted(item) {
			continue
		}
		t := h.itemToTask(item)
		tasks = append(tasks, t)
		if item.Content != nil {
			commentCounts[item.ID] = item.Content.Comments.TotalCount
		}
	}
	filtered := filterTasks(tasks, query)
	if query.IncludeComments {
		if err := h.hydrateComments(ctx, filtered, commentCounts); err != nil {
			return nil, err
		}
	}
	return filtered, nil
}

// Ready returns open, unblocked, non-deferred, unclaimed tasks matching query.
func (h *GHProjects) Ready(ctx context.Context, query ListQuery) ([]Task, error) {
	items, err := h.listItems(ctx)
	if err != nil {
		return nil, err
	}
	ready := make([]Task, 0, len(items))
	commentCounts := make(map[string]int, len(items))
	for _, item := range items {
		if ghProjectsRedacted(item) {
			continue
		}
		t := h.itemToTask(item)
		if t.Status != StatusOpen || strings.TrimSpace(t.Assignee) != "" {
			continue
		}
		ready = append(ready, t)
		if item.Content != nil {
			commentCounts[item.ID] = item.Content.Comments.TotalCount
		}
	}
	filtered := filterTasks(ready, query)
	if query.IncludeComments {
		if err := h.hydrateComments(ctx, filtered, commentCounts); err != nil {
			return nil, err
		}
	}
	return filtered, nil
}

// Get retrieves a single Project v2 item by its node ID.
func (h *GHProjects) Get(ctx context.Context, id string) (Task, error) {
	item, err := h.getItem(ctx, id)
	if err != nil {
		return Task{}, err
	}
	return h.itemToTask(item), nil
}

// Create creates a new issue in GHProjectsConfig.Repo (or a DraftIssue when Repo is empty)
// and adds it to the Project v2 board.
func (h *GHProjects) Create(ctx context.Context, input CreateInput) (Task, error) {
	if h.readOnly {
		return Task{}, fmt.Errorf("%w: Create", ErrReadOnly)
	}
	if strings.TrimSpace(input.Title) == "" {
		return Task{}, fmt.Errorf("%w: title is required", ErrInvalidConfig)
	}
	if len(input.Metadata) > 0 {
		return Task{}, fmt.Errorf("%w: gh-projects adapter does not support task metadata", ErrUnsupported)
	}

	if h.repo == "" && (len(input.Labels) > 0 || strings.TrimSpace(input.Assignee) != "") {
		return Task{}, fmt.Errorf("%w: draft items do not support labels or assignees (set gh_projects.repo)", ErrUnsupported)
	}
	if strings.TrimSpace(input.Type) != "" {
		return Task{}, fmt.Errorf("%w: gh-projects adapter does not support setting a task type", ErrUnsupported)
	}

	// Resolve field options before creating anything, so a bad request
	// cannot leave a half-configured item behind.
	open := StatusOpen
	meta, err := h.metaFor(ctx, &open, input.Priority)
	if err != nil {
		return Task{}, err
	}

	var itemID string
	if h.repo != "" {
		itemID, err = h.createRepoIssueItem(ctx, meta.ProjectID, input)
	} else {
		itemID, err = h.createDraftIssueItem(ctx, meta.ProjectID, input)
	}
	if err != nil {
		return Task{}, err
	}
	if itemID == "" {
		return Task{}, &AdapterError{Category: "gh_projects_response", Cause: errors.New("created project item has no id")}
	}

	// The item exists from here on: name it in every error, because a blind
	// retry files a duplicate.
	if err := h.setStatusOption(ctx, meta, itemID, StatusOpen); err != nil {
		return Task{}, fmt.Errorf("created project item %s but could not set its status: %w", itemID, err)
	}
	if input.Priority != nil {
		if err := h.setPriorityOption(ctx, meta, itemID, *input.Priority); err != nil {
			return Task{}, fmt.Errorf("created project item %s but could not set its priority: %w", itemID, err)
		}
	}
	created, err := h.Get(ctx, itemID)
	if err != nil {
		return Task{}, fmt.Errorf("created project item %s but could not read it back: %w", itemID, err)
	}
	return created, nil
}

// Update modifies mutable fields on a Project v2 item and its underlying issue.
func (h *GHProjects) Update(ctx context.Context, id string, input UpdateInput) (Task, error) {
	if h.readOnly {
		return Task{}, fmt.Errorf("%w: Update", ErrReadOnly)
	}
	if strings.TrimSpace(id) == "" {
		return Task{}, fmt.Errorf("%w: task id is required", ErrInvalidConfig)
	}
	if input.DeferUntil != nil || input.ClearDefer {
		return Task{}, fmt.Errorf("%w: gh-projects adapter does not support defer timestamps", ErrUnsupported)
	}
	if input.Title == nil && input.Description == nil && input.Status == nil &&
		input.Priority == nil && input.Assignee == nil {
		return h.Get(ctx, id)
	}
	if input.Title != nil && strings.TrimSpace(*input.Title) == "" {
		return Task{}, fmt.Errorf("%w: title must not be empty", ErrInvalidConfig)
	}

	item, err := h.getItem(ctx, id)
	if err != nil {
		return Task{}, err
	}

	// Validate every requested field before the first mutation.
	meta, err := h.metaFor(ctx, input.Status, input.Priority)
	if err != nil {
		return Task{}, err
	}
	if input.Status != nil && meta.StatusFieldID == "" {
		return Task{}, h.errNoStatusField()
	}
	if (input.Title != nil || input.Description != nil) &&
		(item.Content == nil || (item.Content.TypeName != "Issue" && item.Content.TypeName != "DraftIssue")) {
		return Task{}, fmt.Errorf("%w: title and description can only be changed on issue and draft items", ErrUnsupported)
	}
	// A closed pull request reads as closed whatever column its card is in.
	if input.Status != nil && *input.Status != StatusClosed && item.Content != nil &&
		item.Content.TypeName == "PullRequest" && ghContentClosed(item.Content) {
		return Task{}, fmt.Errorf("%w: cannot reopen a closed pull request item", ErrUnsupported)
	}
	if input.Assignee != nil && !strings.EqualFold(h.itemToTask(item).Assignee, strings.TrimSpace(*input.Assignee)) &&
		(item.Content == nil || item.Content.TypeName != "Issue" || item.Content.Repository == nil) {
		return Task{}, fmt.Errorf("%w: assignees can only be changed on repository issue items", ErrUnsupported)
	}

	if input.Title != nil || input.Description != nil || input.Status != nil {
		if err := h.updateItemContent(ctx, item, input); err != nil {
			return Task{}, err
		}
	}
	if input.Status != nil {
		if err := h.setStatusOption(ctx, meta, id, *input.Status); err != nil {
			return Task{}, err
		}
	}
	if input.Priority != nil {
		if err := h.setPriorityOption(ctx, meta, id, *input.Priority); err != nil {
			return Task{}, err
		}
	}
	if input.Assignee != nil {
		if err := h.updateIssueAssignees(ctx, item, strings.TrimSpace(*input.Assignee)); err != nil {
			return Task{}, err
		}
	}
	return h.Get(ctx, id)
}

// Claim transitions an item to In progress for the configured actor.
func (h *GHProjects) Claim(ctx context.Context, id string) (Task, error) {
	if h.readOnly {
		return Task{}, fmt.Errorf("%w: Claim", ErrReadOnly)
	}
	if h.actor == "" {
		return Task{}, fmt.Errorf("%w: actor is required for Claim", ErrInvalidConfig)
	}
	cur, err := h.Get(ctx, id)
	if err != nil {
		return Task{}, err
	}
	if cur.Status == StatusClosed {
		return Task{}, &LostRaceError{ID: id}
	}
	if cur.Assignee != "" && !strings.EqualFold(cur.Assignee, h.actor) {
		return Task{}, &LostRaceError{ID: id, Owner: cur.Assignee}
	}
	if cur.Status == StatusInProgress && strings.EqualFold(cur.Assignee, h.actor) {
		return cur, nil
	}
	// Check the card can be moved before assigning anyone, so a board with
	// no in-progress option does not end up with an assigned, unmoved card.
	status := StatusInProgress
	meta, err := h.metaFor(ctx, &status, nil)
	if err != nil {
		return Task{}, err
	}
	if meta.StatusFieldID == "" {
		return Task{}, h.errNoStatusField()
	}
	// Assign before moving the card: GitHub silently ignores logins that
	// cannot be assigned, and a card moved first would be left in progress
	// with no owner, hidden from Ready.
	if !strings.EqualFold(cur.Assignee, h.actor) {
		assignee := h.actor
		assigned, err := h.Update(ctx, id, UpdateInput{Assignee: &assignee})
		if err != nil {
			return Task{}, err
		}
		if !strings.EqualFold(assigned.Assignee, h.actor) {
			return Task{}, &LostRaceError{ID: id, Owner: assigned.Assignee}
		}
	}
	claimed, err := h.Update(ctx, id, UpdateInput{Status: &status})
	if err != nil {
		return Task{}, err
	}
	// Another claimer may have replaced the assignee before the card moved.
	if !strings.EqualFold(claimed.Assignee, h.actor) {
		return Task{}, &LostRaceError{ID: id, Owner: claimed.Assignee}
	}
	return claimed, nil
}

// Release transitions a claimed item back to open.
func (h *GHProjects) Release(ctx context.Context, id string) error {
	if h.readOnly {
		return fmt.Errorf("%w: Release", ErrReadOnly)
	}
	if h.actor == "" {
		return fmt.Errorf("%w: actor is required for Release", ErrInvalidConfig)
	}
	item, err := h.getItem(ctx, id)
	if err != nil {
		return err
	}
	cur := h.itemToTask(item)
	if !strings.EqualFold(cur.Assignee, h.actor) {
		return fmt.Errorf("%w: task %s is assigned to %q", ErrNotOwner, id, cur.Assignee)
	}
	// Close keeps the assignee; releasing would reopen the issue.
	if cur.Status == StatusClosed {
		return fmt.Errorf("%w: task %s is closed and has no active claim", ErrNotOwner, id)
	}
	if item.Content == nil || item.Content.TypeName != "Issue" || item.Content.Repository == nil {
		return fmt.Errorf("%w: assignees can only be changed on repository issue items", ErrUnsupported)
	}
	status := StatusOpen
	if _, err := h.Update(ctx, id, UpdateInput{Status: &status}); err != nil {
		return err
	}
	// Remove only this actor: an issue can have other assignees, and writing
	// an empty list would drop them too.
	endpoint := fmt.Sprintf("repos/%s/issues/%d/assignees", item.Content.Repository.NameWithOwner, item.Content.Number)
	body, _ := json.Marshal(map[string][]string{"assignees": {cur.Assignee}})
	_, err = h.runGH(ctx, []string{"api", endpoint, "--method", "DELETE", "--input", "-"}, body)
	return err
}

// Heartbeat verifies that the configured actor still holds the claim.
func (h *GHProjects) Heartbeat(ctx context.Context, id string) error {
	if h.readOnly {
		return fmt.Errorf("%w: Heartbeat", ErrReadOnly)
	}
	if h.actor == "" {
		return fmt.Errorf("%w: actor is required for Heartbeat", ErrInvalidConfig)
	}
	cur, err := h.Get(ctx, id)
	if err != nil {
		return err
	}
	if cur.Status != StatusInProgress || !strings.EqualFold(cur.Assignee, h.actor) {
		return fmt.Errorf("%w: task %s is not actively claimed by %q", ErrNotOwner, id, h.actor)
	}
	return nil
}

// Close marks an item Done and closes its underlying GitHub issue when present.
func (h *GHProjects) Close(ctx context.Context, id string, input CloseInput) error {
	if h.readOnly {
		return fmt.Errorf("%w: Close", ErrReadOnly)
	}
	item, err := h.getItem(ctx, id)
	if err != nil {
		return err
	}
	cur := h.itemToTask(item)
	if strings.TrimSpace(input.IfAssignee) != "" && !strings.EqualFold(cur.Assignee, strings.TrimSpace(input.IfAssignee)) {
		return fmt.Errorf("%w: task %s assignee is %q, expected %q", ErrLostRace, id, cur.Assignee, input.IfAssignee)
	}
	closed := StatusClosed
	meta, err := h.metaFor(ctx, &closed, nil)
	if err != nil {
		return err
	}
	isIssue := item.Content != nil && item.Content.TypeName == "Issue"
	if !isIssue && meta.StatusFieldID == "" {
		// Nothing records the closure, so do not report success.
		return h.errNoStatusField()
	}
	if isIssue && strings.ToUpper(item.Content.State) != "CLOSED" {
		if err := h.closeIssue(ctx, item.Content.ID); err != nil {
			return err
		}
	}
	if err := h.setStatusOption(ctx, meta, id, StatusClosed); err != nil {
		return err
	}
	// The comment goes last: closing and moving the card are idempotent, so a
	// retry after a failure above does not post the reason twice.
	if reason := strings.TrimSpace(input.Reason); reason != "" && isIssue {
		return h.addIssueComment(ctx, item.Content.ID, reason)
	}
	return nil
}

// AddDependency returns ErrUnsupported because GitHub Projects v2 does not expose
// a native blocking dependency edge API through taskstore.
func (h *GHProjects) AddDependency(context.Context, string, string) error {
	if h.readOnly {
		return fmt.Errorf("%w: AddDependency", ErrReadOnly)
	}
	return fmt.Errorf("%w: gh-projects adapter does not support dependencies", ErrUnsupported)
}

// RemoveDependency returns ErrUnsupported.
func (h *GHProjects) RemoveDependency(context.Context, string, string) error {
	if h.readOnly {
		return fmt.Errorf("%w: RemoveDependency", ErrReadOnly)
	}
	return fmt.Errorf("%w: gh-projects adapter does not support dependencies", ErrUnsupported)
}

// Dependencies returns ErrUnsupported.
func (h *GHProjects) Dependencies(context.Context, string) ([]DependencyRef, error) {
	return nil, fmt.Errorf("%w: gh-projects adapter does not support dependencies", ErrUnsupported)
}

// AddLabel attaches a label to an Issue-backed Project v2 item.
func (h *GHProjects) AddLabel(ctx context.Context, id, label string) error {
	if h.readOnly {
		return fmt.Errorf("%w: AddLabel", ErrReadOnly)
	}
	name := strings.TrimSpace(label)
	if name == "" {
		return fmt.Errorf("%w: label must not be empty", ErrInvalidConfig)
	}
	item, err := h.getItem(ctx, id)
	if err != nil {
		return err
	}
	if item.Content == nil || item.Content.TypeName != "Issue" || item.Content.Repository == nil {
		return fmt.Errorf("%w: labels are only supported on repository issue items", ErrUnsupported)
	}
	endpoint := fmt.Sprintf("repos/%s/issues/%d/labels", item.Content.Repository.NameWithOwner, item.Content.Number)
	body, _ := json.Marshal(map[string][]string{"labels": {name}})
	_, err = h.runGH(ctx, []string{"api", endpoint, "--method", "POST", "--input", "-"}, body)
	return err
}

// RemoveLabel removes a label from an Issue-backed Project v2 item.
func (h *GHProjects) RemoveLabel(ctx context.Context, id, label string) error {
	if h.readOnly {
		return fmt.Errorf("%w: RemoveLabel", ErrReadOnly)
	}
	name := strings.TrimSpace(label)
	if name == "" {
		return fmt.Errorf("%w: label must not be empty", ErrInvalidConfig)
	}
	item, err := h.getItem(ctx, id)
	if err != nil {
		return err
	}
	if item.Content == nil || item.Content.TypeName != "Issue" || item.Content.Repository == nil {
		return fmt.Errorf("%w: labels are only supported on repository issue items", ErrUnsupported)
	}
	// gh expands :owner, :repo and :branch in endpoints, and PathEscape
	// leaves colons alone, so "area:repo" would name a different label.
	escaped := strings.ReplaceAll(url.PathEscape(name), ":", "%3A")
	endpoint := fmt.Sprintf("repos/%s/issues/%d/labels/%s",
		item.Content.Repository.NameWithOwner, item.Content.Number, escaped)
	_, err = h.runGH(ctx, []string{"api", endpoint, "--method", "DELETE"}, nil)
	// Removing a label the issue does not carry is a no-op.
	if errors.Is(err, ErrNotFound) && strings.Contains(strings.ToLower(err.Error()), "label does not exist") {
		return nil
	}
	return err
}

// AddComment posts a comment on an Issue-backed Project v2 item.
func (h *GHProjects) AddComment(ctx context.Context, id, body string) error {
	if h.readOnly {
		return fmt.Errorf("%w: AddComment", ErrReadOnly)
	}
	if strings.TrimSpace(body) == "" {
		return fmt.Errorf("%w: comment body must not be empty", ErrInvalidConfig)
	}
	item, err := h.getItem(ctx, id)
	if err != nil {
		return err
	}
	if item.Content == nil || item.Content.TypeName != "Issue" {
		return fmt.Errorf("%w: comments are only supported on repository issue items", ErrUnsupported)
	}
	return h.addIssueComment(ctx, item.Content.ID, body)
}

// Comments lists comments on an Issue-backed Project v2 item.
func (h *GHProjects) Comments(ctx context.Context, id string) ([]Comment, error) {
	item, err := h.getItem(ctx, id)
	if err != nil {
		return nil, err
	}
	if item.Content == nil || item.Content.TypeName != "Issue" {
		return nil, fmt.Errorf("%w: comments are only supported on repository issue items", ErrUnsupported)
	}
	return h.listIssueComments(ctx, id, item.Content.ID)
}

// GetMetadata returns ErrUnsupported.
func (h *GHProjects) GetMetadata(context.Context, string, string) (string, error) {
	return "", fmt.Errorf("%w: gh-projects adapter does not support task metadata", ErrUnsupported)
}

// SetMetadata returns ErrUnsupported.
func (h *GHProjects) SetMetadata(context.Context, string, string, string) error {
	if h.readOnly {
		return fmt.Errorf("%w: SetMetadata", ErrReadOnly)
	}
	return fmt.Errorf("%w: gh-projects adapter does not support task metadata", ErrUnsupported)
}

func (h *GHProjects) ensureProjectMeta(ctx context.Context) (*ghProjectsMeta, error) {
	h.mu.Lock()
	cached := h.meta
	h.mu.Unlock()
	if cached != nil {
		return cached, nil
	}
	return h.refreshProjectMeta(ctx)
}

// invalidateMeta drops cached project/field metadata after a mutation fails so
// a later call cannot keep using option or field IDs that may be stale.
func (h *GHProjects) invalidateMeta() {
	h.mu.Lock()
	h.meta = nil
	h.mu.Unlock()
}

// refreshProjectMeta fetches the project metadata and replaces the cache,
// which it leaves alone when the fetch fails.
func (h *GHProjects) refreshProjectMeta(ctx context.Context) (*ghProjectsMeta, error) {
	meta, err := h.fetchProjectMeta(ctx, "user")
	if errors.Is(err, ErrNotFound) {
		userErr := err
		if meta, err = h.fetchProjectMeta(ctx, "organization"); errors.Is(err, ErrNotFound) {
			// Report both lookups; the organization error alone misleads
			// when the owner is a user with a wrong project number.
			err = fmt.Errorf("%w: github project %s/#%d (as user: %v; as organization: %v)",
				ErrNotFound, h.owner, h.projectNumber, userErr, err)
		}
	}
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	h.meta = meta
	h.mu.Unlock()
	return meta, nil
}

// metaFor returns project metadata that can hold status and priority (nil when
// not being written). The cache outlives edits to the board, so a missing
// option is looked up once more before it is reported.
func (h *GHProjects) metaFor(ctx context.Context, status *Status, priority *int) (*ghProjectsMeta, error) {
	check := func(meta *ghProjectsMeta) error {
		if status != nil {
			if err := h.checkStatusOption(meta, *status); err != nil {
				return err
			}
		}
		if priority != nil {
			if _, err := priorityOption(meta, *priority); err != nil {
				return err
			}
		}
		return nil
	}
	h.mu.Lock()
	cached := h.meta != nil
	h.mu.Unlock()
	meta, err := h.ensureProjectMeta(ctx)
	if err != nil {
		return nil, err
	}
	missing := check(meta)
	if missing == nil {
		return meta, nil
	}
	if !cached {
		return nil, missing
	}
	if meta, err = h.refreshProjectMeta(ctx); err != nil {
		return nil, err
	}
	if err := check(meta); err != nil {
		return nil, err
	}
	return meta, nil
}

func (h *GHProjects) errNoStatusField() error {
	return fmt.Errorf("%w: project has no %q field", ErrInvalidConfig, h.statusField)
}

func (h *GHProjects) fetchProjectMeta(ctx context.Context, ownerKind string) (*ghProjectsMeta, error) {
	query := fmt.Sprintf(`query($owner: String!, $number: Int!) {
		%s(login: $owner) {
			projectV2(number: $number) {
				id
				fields(first: 100) {
					nodes {
						__typename
						... on ProjectV2SingleSelectField {
							id
							name
							options { id name }
						}
					}
				}
			}
		}
	}`, ownerKind)
	var respData map[string]*struct {
		ProjectV2 *struct {
			ID     string `json:"id"`
			Fields struct {
				Nodes []*struct {
					TypeName string                  `json:"__typename"`
					ID       string                  `json:"id"`
					Name     string                  `json:"name"`
					Options  []ghProjectsFieldOption `json:"options"`
				} `json:"nodes"`
			} `json:"fields"`
		} `json:"projectV2"`
	}
	if err := h.graphql(ctx, query, map[string]any{
		"owner":  h.owner,
		"number": h.projectNumber,
	}, &respData); err != nil {
		return nil, err
	}
	ownerNode := respData[ownerKind]
	if ownerNode == nil || ownerNode.ProjectV2 == nil {
		return nil, fmt.Errorf("%w: github project %s/#%d not found", ErrNotFound, h.owner, h.projectNumber)
	}
	proj := ownerNode.ProjectV2
	meta := &ghProjectsMeta{
		ProjectID:       proj.ID,
		StatusOptions:   make(map[string]ghProjectsFieldOption),
		PriorityOptions: make(map[string]ghProjectsFieldOption),
	}
	for _, f := range proj.Fields.Nodes {
		if f == nil {
			continue
		}
		switch {
		case strings.EqualFold(f.Name, h.statusField):
			meta.StatusFieldID = f.ID
			for _, opt := range f.Options {
				meta.StatusOptions[strings.ToLower(strings.TrimSpace(opt.Name))] = opt
			}
		case strings.EqualFold(f.Name, h.priorityField):
			meta.PriorityFieldID = f.ID
			for _, opt := range f.Options {
				meta.PriorityOptions[strings.ToLower(strings.TrimSpace(opt.Name))] = opt
			}
		}
	}
	return meta, nil
}

func (h *GHProjects) listItems(ctx context.Context) ([]ghProjectsItem, error) {
	if h.query != "" {
		return h.restListItems(ctx)
	}
	meta, err := h.ensureProjectMeta(ctx)
	if err != nil {
		return nil, err
	}
	const query = `query($projectId: ID!, $first: Int!, $after: String) {
		node(id: $projectId) {
			... on ProjectV2 {
				items(first: $first, after: $after) {
					pageInfo { hasNextPage endCursor }
					nodes {
						id
						type
						createdAt
						updatedAt
						project { id }
						fieldValues(first: 100) {
							nodes {
								... on ProjectV2ItemFieldSingleSelectValue {
									name
									optionId
									field { ... on ProjectV2FieldCommon { id name } }
								}
							}
						}
						content {
							__typename
							... on Issue {
								id
								number
								title
								body
								state
								createdAt
								updatedAt
								closedAt
								repository { nameWithOwner }
								assignees(first: 10) { nodes { login } }
								labels(first: 100) { nodes { id name } }
								comments { totalCount }
							}
							... on DraftIssue {
								id
								title
								body
								createdAt
								updatedAt
								assignees(first: 10) { nodes { login } }
							}
							... on PullRequest {
								id
								number
								title
								body
								state
								createdAt
								updatedAt
								closedAt
								repository { nameWithOwner }
								assignees(first: 10) { nodes { login } }
								labels(first: 100) { nodes { id name } }
							}
						}
					}
				}
			}
		}
	}`
	var (
		out     []ghProjectsItem
		seen    = make(map[string]bool)
		cursors = make(map[string]bool)
		after   *string
	)
	for pageNum := 0; pageNum < maxGHProjectsPages; pageNum++ {
		vars := map[string]any{
			"projectId": meta.ProjectID,
			"first":     ghProjectsPageLimit,
		}
		if after != nil {
			vars["after"] = *after
		}
		var resp struct {
			Node *struct {
				Items struct {
					PageInfo struct {
						HasNextPage bool   `json:"hasNextPage"`
						EndCursor   string `json:"endCursor"`
					} `json:"pageInfo"`
					Nodes []*ghProjectsItem `json:"nodes"`
				} `json:"items"`
			} `json:"node"`
		}
		if err := h.graphql(ctx, query, vars, &resp); err != nil {
			return nil, err
		}
		if resp.Node == nil {
			return nil, fmt.Errorf("%w: github project %s not found", ErrNotFound, meta.ProjectID)
		}
		for _, item := range resp.Node.Items.Nodes {
			if item == nil {
				continue
			}
			// A card moved down the board between pages is served again.
			if item.ID != "" && seen[item.ID] {
				continue
			}
			seen[item.ID] = true
			out = append(out, *item)
		}
		if !resp.Node.Items.PageInfo.HasNextPage || resp.Node.Items.PageInfo.EndCursor == "" {
			return out, nil
		}
		cursor := resp.Node.Items.PageInfo.EndCursor
		if cursors[cursor] {
			return nil, errGHProjectsCursorLoop("list", cursor)
		}
		cursors[cursor] = true
		after = &cursor
	}
	return nil, &AdapterError{
		Category: "gh_projects_api",
		Cause:    fmt.Errorf("gh-projects list exceeded maximum page count (%d)", maxGHProjectsPages),
	}
}

func (h *GHProjects) getItem(ctx context.Context, id string) (ghProjectsItem, error) {
	if strings.TrimSpace(id) == "" {
		return ghProjectsItem{}, fmt.Errorf("%w: task id is required", ErrInvalidConfig)
	}
	if h.query != "" {
		// REST cannot look an item up by node ID, and an item outside the
		// filter is not part of this store.
		items, err := h.restListItems(ctx)
		if err != nil {
			return ghProjectsItem{}, err
		}
		for _, item := range items {
			if item.ID == id {
				return item, nil
			}
		}
		return ghProjectsItem{}, fmt.Errorf("%w: project item %s not found", ErrNotFound, id)
	}
	const query = `query($id: ID!) {
		node(id: $id) {
			... on ProjectV2Item {
				id
				type
				createdAt
				updatedAt
				project { id }
				fieldValues(first: 100) {
					nodes {
						... on ProjectV2ItemFieldSingleSelectValue {
							name
							optionId
							field { ... on ProjectV2FieldCommon { id name } }
						}
					}
				}
				content {
					__typename
					... on Issue {
						id
						number
						title
						body
						state
						createdAt
						updatedAt
						closedAt
						repository { nameWithOwner }
						assignees(first: 10) { nodes { login } }
						labels(first: 100) { nodes { id name } }
						comments { totalCount }
					}
					... on DraftIssue {
						id
						title
						body
						createdAt
						updatedAt
						assignees(first: 10) { nodes { login } }
					}
					... on PullRequest {
						id
						number
						title
						body
						state
						createdAt
						updatedAt
						closedAt
						repository { nameWithOwner }
						assignees(first: 10) { nodes { login } }
						labels(first: 100) { nodes { id name } }
					}
				}
			}
		}
	}`
	var resp struct {
		Node *ghProjectsItem `json:"node"`
	}
	if err := h.graphql(ctx, query, map[string]any{"id": id}, &resp); err != nil {
		return ghProjectsItem{}, err
	}
	if resp.Node == nil || resp.Node.ID == "" {
		return ghProjectsItem{}, fmt.Errorf("%w: project item %s not found", ErrNotFound, id)
	}
	// An item ID from another board must not be read or, worse, closed here.
	if resp.Node.Project != nil && resp.Node.Project.ID != "" {
		meta, err := h.ensureProjectMeta(ctx)
		if err != nil {
			return ghProjectsItem{}, err
		}
		if resp.Node.Project.ID != meta.ProjectID {
			return ghProjectsItem{}, fmt.Errorf("%w: project item %s belongs to another project", ErrNotFound, id)
		}
	}
	return *resp.Node, nil
}

func (h *GHProjects) createRepoIssueItem(ctx context.Context, projectID string, input CreateInput) (string, error) {
	endpoint := fmt.Sprintf("repos/%s/issues", h.repo)
	payload := map[string]any{
		"title": input.Title,
	}
	if input.Description != "" {
		payload["body"] = input.Description
	}
	if len(input.Labels) > 0 {
		payload["labels"] = input.Labels
	}
	if strings.TrimSpace(input.Assignee) != "" {
		payload["assignees"] = []string{strings.TrimSpace(input.Assignee)}
	}
	body, _ := json.Marshal(payload)
	out, err := h.runGH(ctx, []string{"api", endpoint, "--method", "POST", "--input", "-"}, body)
	if err != nil {
		return "", err
	}
	var created struct {
		NodeID  string `json:"node_id"`
		HTMLURL string `json:"html_url"`
	}
	if err := json.Unmarshal(out, &created); err != nil {
		return "", &AdapterError{Category: "gh_projects_response", Cause: err}
	}
	if created.NodeID == "" {
		return "", &AdapterError{Category: "gh_projects_response", Cause: errors.New("created issue missing node_id")}
	}
	const addMutation = `mutation($projectId: ID!, $contentId: ID!) {
		addProjectV2ItemById(input: {projectId: $projectId, contentId: $contentId}) {
			item { id }
		}
	}`
	var addResp struct {
		AddProjectV2ItemByID struct {
			Item struct {
				ID string `json:"id"`
			} `json:"item"`
		} `json:"addProjectV2ItemById"`
	}
	if err := h.graphql(ctx, addMutation, map[string]any{
		"projectId": projectID,
		"contentId": created.NodeID,
	}, &addResp); err != nil {
		return "", h.abandonIssue(ctx, created.NodeID, firstNonEmpty(created.HTMLURL, created.NodeID), err)
	}
	if addResp.AddProjectV2ItemByID.Item.ID == "" {
		return "", fmt.Errorf("created issue %s: %w", firstNonEmpty(created.HTMLURL, created.NodeID),
			&AdapterError{Category: "gh_projects_response", Cause: errors.New("created project item has no id")})
	}
	return addResp.AddProjectV2ItemByID.Item.ID, nil
}

// abandonIssue closes an issue Create filed but could not add to the project.
// Nothing on the board refers to it, so left open it would pile up as a new
// orphan on every retry. The error names the issue either way.
func (h *GHProjects) abandonIssue(ctx context.Context, nodeID, name string, cause error) error {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	outcome := "and closed it"
	if err := h.closeIssue(closeCtx, nodeID); err != nil {
		outcome = "and it is still open"
	}
	return fmt.Errorf("created issue %s but could not add it to the project, %s: %w", name, outcome, cause)
}

func (h *GHProjects) createDraftIssueItem(ctx context.Context, projectID string, input CreateInput) (string, error) {
	const mutation = `mutation($projectId: ID!, $title: String!, $body: String) {
		addProjectV2DraftIssue(input: {projectId: $projectId, title: $title, body: $body}) {
			projectItem { id }
		}
	}`
	vars := map[string]any{
		"projectId": projectID,
		"title":     input.Title,
	}
	if input.Description != "" {
		vars["body"] = input.Description
	}
	var resp struct {
		AddProjectV2DraftIssue struct {
			ProjectItem struct {
				ID string `json:"id"`
			} `json:"projectItem"`
		} `json:"addProjectV2DraftIssue"`
	}
	if err := h.graphql(ctx, mutation, vars, &resp); err != nil {
		return "", err
	}
	return resp.AddProjectV2DraftIssue.ProjectItem.ID, nil
}

func (h *GHProjects) updateItemContent(ctx context.Context, item ghProjectsItem, input UpdateInput) error {
	if item.Content == nil {
		return nil
	}
	switch item.Content.TypeName {
	case "Issue":
		if input.Title != nil || input.Description != nil {
			const mutation = `mutation($id: ID!, $title: String, $body: String) {
				updateIssue(input: {id: $id, title: $title, body: $body}) {
					issue { id }
				}
			}`
			vars := map[string]any{"id": item.Content.ID}
			if input.Title != nil {
				vars["title"] = *input.Title
			}
			if input.Description != nil {
				vars["body"] = *input.Description
			}
			if err := h.graphql(ctx, mutation, vars, nil); err != nil {
				return err
			}
		}
		if input.Status != nil {
			isClosed := strings.EqualFold(item.Content.State, "CLOSED")
			if *input.Status == StatusClosed && !isClosed {
				return h.closeIssue(ctx, item.Content.ID)
			}
			if *input.Status != StatusClosed && isClosed {
				const reopen = `mutation($id: ID!) { reopenIssue(input: {issueId: $id}) { issue { id } } }`
				return h.graphql(ctx, reopen, map[string]any{"id": item.Content.ID}, nil)
			}
		}
	case "DraftIssue":
		if input.Title != nil || input.Description != nil {
			// Send only what changes: writing back the title or body read
			// earlier would undo an edit made since.
			const mutation = `mutation($id: ID!, $title: String, $body: String) {
				updateProjectV2DraftIssue(input: {draftIssueId: $id, title: $title, body: $body}) {
					draftIssue { id }
				}
			}`
			vars := map[string]any{"id": item.Content.ID}
			if input.Title != nil {
				vars["title"] = *input.Title
			}
			if input.Description != nil {
				vars["body"] = *input.Description
			}
			return h.graphql(ctx, mutation, vars, nil)
		}
	}
	return nil
}

func (h *GHProjects) updateIssueAssignees(ctx context.Context, item ghProjectsItem, assignee string) error {
	if item.Content == nil || item.Content.TypeName != "Issue" || item.Content.Repository == nil {
		return nil
	}
	endpoint := fmt.Sprintf("repos/%s/issues/%d", item.Content.Repository.NameWithOwner, item.Content.Number)
	var assignees []string
	if assignee != "" {
		assignees = []string{assignee}
	} else {
		assignees = []string{}
	}
	body, _ := json.Marshal(map[string][]string{"assignees": assignees})
	_, err := h.runGH(ctx, []string{"api", endpoint, "--method", "PATCH", "--input", "-"}, body)
	return err
}

func (h *GHProjects) closeIssue(ctx context.Context, issueID string) error {
	const mutation = `mutation($id: ID!) { closeIssue(input: {issueId: $id}) { issue { id } } }`
	return h.graphql(ctx, mutation, map[string]any{"id": issueID}, nil)
}

// checkStatusOption reports whether status can be written. A project without
// the status field passes; setStatusOption skips the write there.
func (h *GHProjects) checkStatusOption(meta *ghProjectsMeta, status Status) error {
	if meta.StatusFieldID == "" {
		return nil
	}
	if _, ok := h.resolveStatusOption(meta, status); !ok {
		return fmt.Errorf("%w: no project status option for %q", ErrInvalidConfig, status)
	}
	return nil
}

func (h *GHProjects) setStatusOption(ctx context.Context, meta *ghProjectsMeta, itemID string, status Status) error {
	if meta.StatusFieldID == "" {
		return nil
	}
	return h.setOption(ctx, meta, itemID, func(meta *ghProjectsMeta) (string, string, error) {
		if meta.StatusFieldID == "" {
			return "", "", h.errNoStatusField()
		}
		if err := h.checkStatusOption(meta, status); err != nil {
			return "", "", err
		}
		opt, _ := h.resolveStatusOption(meta, status)
		return meta.StatusFieldID, opt.ID, nil
	})
}

// setOption writes the field option that pick selects from meta. Editing a
// field's options can give them new IDs while the names stay the same, which
// the cached metadata does not show. So a failed write is tried once more, but
// only when fresh metadata selects a different option.
func (h *GHProjects) setOption(ctx context.Context, meta *ghProjectsMeta, itemID string,
	pick func(*ghProjectsMeta) (fieldID, optionID string, err error)) error {
	fieldID, optionID, err := pick(meta)
	if err != nil {
		return err
	}
	writeErr := h.setSingleSelectField(ctx, meta.ProjectID, itemID, fieldID, optionID)
	if writeErr == nil {
		return nil
	}
	h.invalidateMeta()
	if ctx.Err() != nil || !ghOptionWriteMayBeStale(writeErr) {
		return writeErr
	}
	fresh, err := h.refreshProjectMeta(ctx)
	if err != nil {
		return writeErr
	}
	newFieldID, newOptionID, err := pick(fresh)
	if err != nil {
		return err
	}
	if newFieldID == fieldID && newOptionID == optionID {
		return writeErr
	}
	return h.setSingleSelectField(ctx, fresh.ProjectID, itemID, newFieldID, newOptionID)
}

// parseGHPriority reads "1", "P1", and descriptive names such as "P1 - High".
func parseGHPriority(name string) (int, bool) {
	if p, ok := parsePriorityValue(name); ok {
		return p, true
	}
	if m := ghLeadingPriority.FindStringSubmatch(strings.TrimSpace(name)); m != nil {
		return parsePriorityValue(m[1])
	}
	return 0, false
}

// priorityOption matches options the same way reads parse them ("1" or "P1").
func priorityOption(meta *ghProjectsMeta, priority int) (ghProjectsFieldOption, error) {
	if meta.PriorityFieldID != "" {
		names := make([]string, 0, len(meta.PriorityOptions))
		for name := range meta.PriorityOptions {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names {
			if p, ok := parseGHPriority(name); ok && p == priority {
				return meta.PriorityOptions[name], nil
			}
		}
	}
	return ghProjectsFieldOption{}, fmt.Errorf("%w: no project priority option for %d", ErrUnsupported, priority)
}

func (h *GHProjects) setPriorityOption(ctx context.Context, meta *ghProjectsMeta, itemID string, priority int) error {
	return h.setOption(ctx, meta, itemID, func(meta *ghProjectsMeta) (string, string, error) {
		opt, err := priorityOption(meta, priority)
		return meta.PriorityFieldID, opt.ID, err
	})
}

// ghOptionWriteMayBeStale reports whether retrying a failed option write with
// refreshed metadata can help. Rate limits, auth failures, and cancellation
// are not caused by stale IDs and must not trigger another request.
func ghOptionWriteMayBeStale(err error) bool {
	return !errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded) &&
		!errors.Is(err, errGHRateLimited) &&
		!errors.Is(err, ErrNotOwner)
}

func (h *GHProjects) setSingleSelectField(ctx context.Context, projectID, itemID, fieldID, optionID string) error {
	const mutation = `mutation($projectId: ID!, $itemId: ID!, $fieldId: ID!, $optionId: String!) {
		updateProjectV2ItemFieldValue(input: {
			projectId: $projectId,
			itemId: $itemId,
			fieldId: $fieldId,
			value: {singleSelectOptionId: $optionId}
		}) {
			projectV2Item { id }
		}
	}`
	return h.graphql(ctx, mutation, map[string]any{
		"projectId": projectID,
		"itemId":    itemID,
		"fieldId":   fieldID,
		"optionId":  optionID,
	}, nil)
}

// resolveStatusOption picks the option to write for status. Only options that
// read back as status are eligible: well-known names first, then any other
// option (for example one named by StatusMap) in name order.
func (h *GHProjects) resolveStatusOption(meta *ghProjectsMeta, status Status) (ghProjectsFieldOption, bool) {
	var candidates []string
	switch status {
	case StatusOpen:
		candidates = []string{"ready", "todo", "to do", "open", "backlog"}
	case StatusInProgress:
		candidates = []string{"in progress", "in_progress", "in-progress", "working"}
	case StatusNeedsHuman:
		candidates = []string{"in review", "review", "needs human", "needs-human"}
	case StatusBlocked:
		candidates = []string{"blocked"}
	case StatusDeferred:
		candidates = []string{"deferred", "backlog"}
	case StatusClosed:
		candidates = []string{"done", "closed", "completed"}
	}
	names := make([]string, 0, len(meta.StatusOptions))
	for name := range meta.StatusOptions {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, c := range append(candidates, names...) {
		if opt, ok := meta.StatusOptions[c]; ok && h.statusMap[c] == status {
			return opt, true
		}
	}
	return ghProjectsFieldOption{}, false
}

func (h *GHProjects) addIssueComment(ctx context.Context, issueID, body string) error {
	const mutation = `mutation($subjectId: ID!, $body: String!) {
		addComment(input: {subjectId: $subjectId, body: $body}) {
			commentEdge { node { id } }
		}
	}`
	return h.graphql(ctx, mutation, map[string]any{
		"subjectId": issueID,
		"body":      body,
	}, nil)
}

func (h *GHProjects) listIssueComments(ctx context.Context, itemID, issueID string) ([]Comment, error) {
	const query = `query($id: ID!, $first: Int!, $after: String) {
		node(id: $id) {
			... on Issue {
				comments(first: $first, after: $after) {
					pageInfo { hasNextPage endCursor }
					nodes {
						id
						body
						createdAt
						author { login }
					}
				}
			}
		}
	}`
	var (
		out     []Comment
		cursors = make(map[string]bool)
		after   *string
	)
	for pageNum := 0; pageNum < maxGHProjectsPages; pageNum++ {
		vars := map[string]any{
			"id":    issueID,
			"first": ghProjectsPageLimit,
		}
		if after != nil {
			vars["after"] = *after
		}
		var resp struct {
			Node *struct {
				Comments struct {
					PageInfo struct {
						HasNextPage bool   `json:"hasNextPage"`
						EndCursor   string `json:"endCursor"`
					} `json:"pageInfo"`
					Nodes []*struct {
						ID        string `json:"id"`
						Body      string `json:"body"`
						CreatedAt string `json:"createdAt"`
						Author    *struct {
							Login string `json:"login"`
						} `json:"author"`
					} `json:"nodes"`
				} `json:"comments"`
			} `json:"node"`
		}
		if err := h.graphql(ctx, query, vars, &resp); err != nil {
			return nil, err
		}
		if resp.Node == nil {
			return out, nil
		}
		for _, c := range resp.Node.Comments.Nodes {
			if c == nil {
				continue
			}
			author := ""
			if c.Author != nil {
				author = c.Author.Login
			}
			out = append(out, Comment{
				ID:        c.ID,
				IssueID:   itemID,
				Author:    author,
				Body:      c.Body,
				CreatedAt: parseFlexibleTime(c.CreatedAt),
			})
		}
		if !resp.Node.Comments.PageInfo.HasNextPage || resp.Node.Comments.PageInfo.EndCursor == "" {
			return out, nil
		}
		cursor := resp.Node.Comments.PageInfo.EndCursor
		if cursors[cursor] {
			return nil, errGHProjectsCursorLoop("comments", cursor)
		}
		cursors[cursor] = true
		after = &cursor
	}
	return nil, &AdapterError{
		Category: "gh_projects_api",
		Cause:    fmt.Errorf("gh-projects comments exceeded maximum page count (%d)", maxGHProjectsPages),
	}
}

func (h *GHProjects) hydrateComments(ctx context.Context, tasks []Task, commentCounts map[string]int) error {
	for i := range tasks {
		if commentCounts[tasks[i].ID] == 0 {
			continue
		}
		comments, err := h.Comments(ctx, tasks[i].ID)
		if err != nil {
			if errors.Is(err, ErrNotFound) || errors.Is(err, ErrUnsupported) {
				continue
			}
			return err
		}
		tasks[i].Comments = comments
	}
	return nil
}

func (h *GHProjects) itemToTask(item ghProjectsItem) Task {
	var (
		rawStatus string
		priority  int
	)
	for _, fv := range item.FieldValues.Nodes {
		if fv == nil || fv.Field == nil {
			continue
		}
		switch {
		case strings.EqualFold(fv.Field.Name, h.statusField):
			rawStatus = fv.Name
		case strings.EqualFold(fv.Field.Name, h.priorityField):
			if p, ok := parseGHPriority(fv.Name); ok {
				priority = p
			}
		}
	}

	status := h.mapGHProjectsStatus(rawStatus, item.Content)
	t := Task{
		ID:        item.ID,
		Status:    status,
		State:     rawStatus,
		Priority:  priority,
		CreatedAt: parseFlexibleTime(item.CreatedAt),
		UpdatedAt: parseFlexibleTime(item.UpdatedAt),
	}
	if item.Content != nil {
		// The card's own timestamps say when it was put on the board and
		// moved; the task may be older and edited since.
		if created := parseFlexibleTime(item.Content.CreatedAt); created != nil {
			t.CreatedAt = created
		}
		if updated := parseFlexibleTime(item.Content.UpdatedAt); updated != nil &&
			(t.UpdatedAt == nil || updated.After(*t.UpdatedAt)) {
			t.UpdatedAt = updated
		}
		t.Title = item.Content.Title
		t.Description = item.Content.Body
		for _, assignee := range item.Content.Assignees.Nodes {
			if assignee != nil {
				t.Assignee = assignee.Login
				break
			}
		}
		for _, lbl := range item.Content.Labels.Nodes {
			if lbl != nil {
				t.Labels = append(t.Labels, lbl.Name)
			}
		}
		if item.Content.ClosedAt != "" {
			t.ClosedAt = parseFlexibleTime(item.Content.ClosedAt)
		}
		switch item.Content.TypeName {
		case "DraftIssue":
			t.Type = "draft"
		case "PullRequest":
			t.Type = "pull_request"
		default:
			t.Type = "issue"
		}
	}
	return t
}

// ghProjectsRedacted reports whether the caller cannot see the item's
// content. Such an item has no title and cannot be worked on.
func ghProjectsRedacted(item ghProjectsItem) bool {
	return item.Content == nil || strings.EqualFold(item.Type, "REDACTED")
}

func ghContentClosed(content *ghProjectsItemContent) bool {
	return strings.EqualFold(content.State, "CLOSED") || strings.EqualFold(content.State, "MERGED")
}

func (h *GHProjects) mapGHProjectsStatus(raw string, content *ghProjectsItemContent) Status {
	if content != nil && ghContentClosed(content) {
		return StatusClosed
	}
	norm := strings.ToLower(strings.TrimSpace(raw))
	if st, ok := h.statusMap[norm]; ok {
		return st
	}
	return StatusOpen
}

func (h *GHProjects) graphql(ctx context.Context, query string, vars map[string]any, dst any) error {
	reqBody, err := json.Marshal(ghProjectsGraphQLRequest{
		Query:     query,
		Variables: vars,
	})
	if err != nil {
		return &AdapterError{Category: "gh_projects_request", Cause: err}
	}
	out, err := h.runGH(ctx, []string{"api", "graphql", "--input", "-"}, reqBody)
	if err != nil {
		return err
	}
	var gqlResp ghProjectsGraphQLResponse
	if err := json.Unmarshal(out, &gqlResp); err != nil {
		return &AdapterError{Category: "gh_projects_response", Cause: err}
	}
	if len(gqlResp.Errors) > 0 {
		first := gqlResp.Errors[0]
		return mapGHError("gh_projects_api", first.Type, first.Message)
	}
	if dst == nil || len(bytes.TrimSpace(gqlResp.Data)) == 0 {
		return nil
	}
	if err := json.Unmarshal(gqlResp.Data, dst); err != nil {
		return &AdapterError{Category: "gh_projects_response", Cause: err}
	}
	return nil
}

func (h *GHProjects) runGH(ctx context.Context, args []string, stdin []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, &AdapterError{Category: "gh_cli", Cause: err}
	}
	stdout, stderr, code, err := h.runner.Run(ctx, args, stdin)
	// A plain non-zero exit also comes with an *exec.ExitError; it goes on to
	// be classified from stderr. A timeout or a gh that never ran does not.
	if err != nil && code <= 0 {
		return nil, &AdapterError{Category: "gh_cli", Cause: err}
	}
	if code != 0 {
		msg := strings.TrimSpace(string(stderr))
		if msg == "" {
			msg = strings.TrimSpace(string(stdout))
		}
		if msg == "" {
			msg = "gh exited with status " + strconv.Itoa(code)
		}
		// gh prints the messages of GraphQL errors to stderr, without their
		// types, and still writes the response to stdout.
		var resp ghProjectsGraphQLResponse
		errType := ""
		if json.Unmarshal(stdout, &resp) == nil && len(resp.Errors) > 0 {
			errType = resp.Errors[0].Type
		}
		return nil, mapGHError("gh_cli", errType, msg)
	}
	return stdout, nil
}

// mapGHError classifies a gh failure from its GraphQL error type (when known)
// and message. REST failures carry no type, so there the message alone must be
// enough.
func mapGHError(category, errType, msg string) error {
	lower := strings.ToLower(msg)
	typeUpper := strings.ToUpper(strings.TrimSpace(errType))
	switch {
	case typeUpper == "RATE_LIMITED" || typeUpper == "SECONDARY_RATE_LIMITED" ||
		typeUpper == "ABUSE_DETECTED" || strings.Contains(lower, "rate limit") ||
		strings.Contains(lower, "abuse detection") || strings.Contains(lower, "abuse-detection") ||
		strings.Contains(lower, "too many requests") || strings.Contains(lower, "http 429"):
		// GitHub reports primary/secondary rate limits and abuse detection as
		// HTTP 403; they are not ownership failures and must not be retried as
		// stale field IDs.
		return &AdapterError{Category: category, Cause: fmt.Errorf("%w: %s", errGHRateLimited, msg)}
	case typeUpper == "NOT_FOUND" || strings.Contains(lower, "http 404") ||
		strings.Contains(lower, "not found") || strings.Contains(lower, "could not resolve to"):
		return fmt.Errorf("%w: %s", ErrNotFound, msg)
	case typeUpper == "FORBIDDEN" || strings.Contains(lower, "http 403") ||
		strings.Contains(lower, "forbidden") || strings.Contains(lower, "resource not accessible"):
		return fmt.Errorf("%w: %s", ErrNotOwner, msg)
	}
	return &AdapterError{Category: category, Cause: errors.New(msg)}
}

func errGHProjectsCursorLoop(what, cursor string) error {
	return &AdapterError{
		Category: "gh_projects_api",
		Cause:    fmt.Errorf("gh-projects %s repeated cursor %q", what, cursor),
	}
}

func defaultGHProjectsStatusMap() map[string]Status {
	return map[string]Status{
		"backlog":     StatusOpen,
		"ready":       StatusOpen,
		"todo":        StatusOpen,
		"to do":       StatusOpen,
		"open":        StatusOpen,
		"in progress": StatusInProgress,
		"in_progress": StatusInProgress,
		"in-progress": StatusInProgress,
		"working":     StatusInProgress,
		"in review":   StatusNeedsHuman,
		"in_review":   StatusNeedsHuman,
		"in-review":   StatusNeedsHuman,
		"review":      StatusNeedsHuman,
		"needs human": StatusNeedsHuman,
		"needs-human": StatusNeedsHuman,
		"needs_human": StatusNeedsHuman,
		"blocked":     StatusBlocked,
		"deferred":    StatusDeferred,
		"done":        StatusClosed,
		"closed":      StatusClosed,
		"completed":   StatusClosed,
		"cancelled":   StatusClosed,
		"canceled":    StatusClosed,
	}
}
