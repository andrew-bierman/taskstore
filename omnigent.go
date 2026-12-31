package taskstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const (
	defaultOmnigentURL       = "http://127.0.0.1:6767"
	omnigentPageLimit        = 100
	maxOmnigentPages         = 1000
	omnigentMaxResponseBytes = DefaultMaxOutputBytes
	// omnigentLeadIdentity is the fixed identity id of a project's Lead role.
	omnigentLeadIdentity = "00000000000000000000000000000001"
)

// OmnigentConfig configures the Omnigent Factory HTTP tickets adapter.
type OmnigentConfig struct {
	// URL is the base origin of the Omnigent HTTP server (for example,
	// "http://127.0.0.1:6767"). When empty, NewOmnigent falls back to
	// OMNIGENT_URL and then "http://127.0.0.1:6767".
	URL string `yaml:"url,omitempty" json:"url,omitempty"`
	// ProjectID is the Omnigent project ID whose tickets are managed.
	// When empty, NewOmnigent falls back to OMNIGENT_PROJECT_ID.
	ProjectID string `yaml:"project_id,omitempty" json:"project_id,omitempty"`
	// Token is an optional Bearer credential sent in the Authorization header.
	// When empty, NewOmnigent falls back to OMNIGENT_TOKEN if set.
	Token string `yaml:"token,omitempty" json:"token,omitempty"`
	// Headers specifies optional extra static HTTP headers sent on every request.
	// Content-Type and Accept are set by the adapter and are rejected here, as
	// is Authorization when a token is configured.
	Headers map[string]string `yaml:"headers,omitempty" json:"headers,omitempty"`
	// HTTPClient optionally overrides the *http.Client used by the adapter.
	// The adapter works on a copy that never follows redirects and falls back
	// to Config.Timeout when the client has no timeout of its own.
	HTTPClient *http.Client `yaml:"-" json:"-"`
}

// Omnigent implements [TaskStore] against Omnigent's HTTP ticket API
// (/v1/projects/{project_id}/tickets).
type Omnigent struct {
	baseURL        string
	projectID      string
	token          string
	headers        map[string]string
	client         *http.Client
	actor          string
	readOnly       bool
	maxOutputBytes int64
}

var _ TaskStore = (*Omnigent)(nil)

// NewOmnigent validates cfg and constructs an [Omnigent] adapter.
func NewOmnigent(cfg Config) (*Omnigent, error) {
	resolved := ResolveConfig(cfg)
	env, err := newEnvPolicy(resolved)
	if err != nil {
		return nil, err
	}
	var oc OmnigentConfig
	if resolved.Omnigent != nil {
		oc = *resolved.Omnigent
	}

	rawURL := firstNonEmpty(oc.URL, env.getenv("OMNIGENT_URL"), defaultOmnigentURL)
	parsed, err := url.Parse(rawURL)
	// The URL is never echoed: it may carry credentials.
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" ||
		parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return nil, fmt.Errorf("%w: invalid omnigent url (expected http or https URL with host and no credentials, query, or fragment)", ErrInvalidConfig)
	}
	baseURL := strings.TrimRight(parsed.String(), "/")

	projectID := firstNonEmpty(oc.ProjectID, env.getenv("OMNIGENT_PROJECT_ID"))
	if projectID == "" {
		return nil, fmt.Errorf("%w: omnigent project_id is required", ErrInvalidConfig)
	}
	if err := validateOmnigentID("project", projectID); err != nil {
		return nil, err
	}

	token := firstNonEmpty(oc.Token, env.getenv("OMNIGENT_TOKEN"))
	var headers map[string]string
	if len(oc.Headers) > 0 {
		headers = make(map[string]string, len(oc.Headers))
		for k, v := range oc.Headers {
			key := http.CanonicalHeaderKey(strings.TrimSpace(k))
			// Authorization is allowed without a token, for non-Bearer schemes.
			if key == "" || key == "Content-Type" || key == "Accept" || (key == "Authorization" && token != "") {
				return nil, fmt.Errorf("%w: omnigent header %q cannot be set", ErrInvalidConfig, k)
			}
			headers[key] = v
		}
	}

	client := &http.Client{Timeout: resolved.Timeout}
	if oc.HTTPClient != nil {
		clone := *oc.HTTPClient
		client = &clone
		if client.Timeout <= 0 {
			client.Timeout = resolved.Timeout
		}
	}
	// A followed redirect turns a write into a body-less GET that "succeeds",
	// and forwards the configured headers to another host.
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}

	maxBytes := int64(resolved.MaxOutputBytes)
	if maxBytes <= 0 {
		maxBytes = omnigentMaxResponseBytes
	}

	return &Omnigent{
		baseURL:        baseURL,
		projectID:      projectID,
		token:          token,
		headers:        headers,
		client:         client,
		actor:          strings.TrimSpace(resolved.Actor),
		readOnly:       resolved.ReadOnly,
		maxOutputBytes: maxBytes,
	}, nil
}

type omnigentLabel struct {
	Key        string `json:"key"`
	Value      string `json:"value"`
	IdentityID string `json:"identity_id,omitempty"`
}

type omnigentTicket struct {
	ID           string          `json:"id"`
	ProjectID    string          `json:"project_id"`
	Number       int             `json:"number"`
	Title        string          `json:"title"`
	Description  string          `json:"description"`
	StageID      string          `json:"stage_id"`
	Labels       []omnigentLabel `json:"labels"`
	RelatedIDs   []string        `json:"related_ids"`
	LatestUpdate string          `json:"latest_update"`
	RequestedBy  string          `json:"requested_by"`
	OwnerID      string          `json:"owner_id"`
	CommentCount int             `json:"comment_count"`
	LastPosition int             `json:"last_position"`
	CreatedAt    int64           `json:"created_at"`
	UpdatedAt    int64           `json:"updated_at"`
	CompletedAt  *int64          `json:"completed_at,omitempty"`
	Ask          json.RawMessage `json:"ask,omitempty"`

	// ended is set by markEnded: the ticket is in one of the project's own
	// end stages, whose id says nothing to mapOmnigentStage.
	ended bool
}

type omnigentTicketList struct {
	Object     string           `json:"object"`
	Data       []omnigentTicket `json:"data"`
	NextCursor *string          `json:"next_cursor,omitempty"`
}

type omnigentEvent struct {
	ID        string          `json:"id"`
	TicketID  string          `json:"ticket_id"`
	Position  int             `json:"position"`
	Kind      string          `json:"kind"`
	UserID    string          `json:"user_id"`
	SessionID *string         `json:"session_id,omitempty"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt int64           `json:"created_at"`
}

type omnigentEventList struct {
	Object     string          `json:"object"`
	Data       []omnigentEvent `json:"data"`
	NextCursor *string         `json:"next_cursor,omitempty"`
}

type omnigentCreateRequest struct {
	Title       string          `json:"title"`
	Description string          `json:"description,omitempty"`
	StageID     string          `json:"stage_id,omitempty"`
	Labels      []omnigentLabel `json:"labels,omitempty"`
	RelatedIDs  []string        `json:"related_ids,omitempty"`
}

type omnigentEditRequest struct {
	Title        *string         `json:"title,omitempty"`
	Description  *string         `json:"description,omitempty"`
	StageID      *string         `json:"stage_id,omitempty"`
	AddLabels    []omnigentLabel `json:"add_labels,omitempty"`
	RemoveLabels []string        `json:"remove_labels,omitempty"`
	RelatedIDs   *[]string       `json:"related_ids,omitempty"`
	Comment      *string         `json:"comment,omitempty"`
	Audience     *string         `json:"audience,omitempty"`
	Final        bool            `json:"final,omitempty"`
}

type omnigentCommentRequest struct {
	Text     string  `json:"text"`
	Audience *string `json:"audience,omitempty"`
	Final    bool    `json:"final,omitempty"`
}

type omnigentErrorResponse struct {
	Error *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// Capabilities probes the Omnigent project tickets summary endpoint and
// reports supported features.
func (o *Omnigent) Capabilities(ctx context.Context) (Capabilities, error) {
	path := fmt.Sprintf("/v1/projects/%s/tickets/summary", url.PathEscape(o.projectID))
	if err := o.doJSON(ctx, http.MethodGet, path, nil, nil); err != nil {
		return Capabilities{}, err
	}
	return Capabilities{
		RenameTask:    true,
		MoveTask:      true,
		MutableLabels: true,
		Dependencies:  true,
		ListComments:  true,
	}, nil
}

// List returns tasks matching query from the Omnigent project.
func (o *Omnigent) List(ctx context.Context, query ListQuery) ([]Task, error) {
	tickets, err := o.listTickets(ctx)
	if err != nil {
		return nil, err
	}
	tasks := make([]Task, 0, len(tickets))
	commentCounts := make(map[string]int, len(tickets))
	for _, tk := range tickets {
		tasks = append(tasks, omnigentTicketToTask(tk))
		commentCounts[tk.ID] = tk.CommentCount
	}
	filtered := filterTasks(tasks, query)
	if query.IncludeComments {
		if err := o.hydrateComments(ctx, filtered, commentCounts); err != nil {
			return nil, err
		}
	}
	return filtered, nil
}

// Ready returns open, unblocked, non-deferred, unclaimed tasks matching query.
func (o *Omnigent) Ready(ctx context.Context, query ListQuery) ([]Task, error) {
	tickets, err := o.listTickets(ctx)
	if err != nil {
		return nil, err
	}
	ready := make([]Task, 0, len(tickets))
	commentCounts := make(map[string]int, len(tickets))
	// A blocker missing from the listing cannot be shown to be unfinished.
	unfinished := make(map[string]bool, len(tickets))
	for _, tk := range tickets {
		unfinished[tk.ID] = omnigentTicketToTask(tk).Status != StatusClosed
	}
	for _, tk := range tickets {
		t := omnigentTicketToTask(tk)
		if t.Status != StatusOpen || strings.TrimSpace(t.Assignee) != "" ||
			slices.ContainsFunc(tk.RelatedIDs, func(id string) bool { return unfinished[id] }) {
			continue
		}
		ready = append(ready, t)
		commentCounts[tk.ID] = tk.CommentCount
	}
	filtered := filterTasks(ready, query)
	if query.IncludeComments {
		if err := o.hydrateComments(ctx, filtered, commentCounts); err != nil {
			return nil, err
		}
	}
	return filtered, nil
}

// Get retrieves a single ticket by ID.
func (o *Omnigent) Get(ctx context.Context, id string) (Task, error) {
	tk, err := o.getRaw(ctx, id)
	if err != nil {
		return Task{}, err
	}
	return omnigentTicketToTask(tk), nil
}

// Create creates a new ticket in the Omnigent project.
func (o *Omnigent) Create(ctx context.Context, input CreateInput) (Task, error) {
	if o.readOnly {
		return Task{}, fmt.Errorf("%w: Create", ErrReadOnly)
	}
	if strings.TrimSpace(input.Title) == "" {
		return Task{}, fmt.Errorf("%w: title is required", ErrInvalidConfig)
	}
	if len(input.Metadata) > 0 {
		return Task{}, fmt.Errorf("%w: omnigent adapter does not support task metadata", ErrUnsupported)
	}

	labels, err := encodeOmnigentLabels(input)
	if err != nil {
		return Task{}, err
	}
	req := omnigentCreateRequest{
		Title:       input.Title,
		Description: input.Description,
		Labels:      labels,
	}
	var created omnigentTicket
	path := fmt.Sprintf("/v1/projects/%s/tickets", url.PathEscape(o.projectID))
	if err := o.doJSON(ctx, http.MethodPost, path, req, &created); err != nil {
		return Task{}, err
	}
	if err := o.checkTicket(created); err != nil {
		return Task{}, err
	}
	tickets := []omnigentTicket{created}
	if err := o.markEnded(ctx, tickets); err != nil {
		return Task{}, fmt.Errorf("created ticket %s but could not read its stage: %w", created.ID, err)
	}
	return omnigentTicketToTask(tickets[0]), nil
}

// Update modifies mutable ticket fields via PATCH.
func (o *Omnigent) Update(ctx context.Context, id string, input UpdateInput) (Task, error) {
	tk, err := o.updateRaw(ctx, id, input)
	if err != nil {
		return Task{}, err
	}
	return omnigentTicketToTask(tk), nil
}

func (o *Omnigent) updateRaw(ctx context.Context, id string, input UpdateInput) (omnigentTicket, error) {
	if o.readOnly {
		return omnigentTicket{}, fmt.Errorf("%w: Update", ErrReadOnly)
	}
	if err := validateOmnigentID("ticket", id); err != nil {
		return omnigentTicket{}, err
	}
	if input.Title == nil && input.Description == nil && input.Status == nil &&
		input.Priority == nil && input.Assignee == nil && input.DeferUntil == nil && !input.ClearDefer {
		return o.getRaw(ctx, id)
	}
	if input.Title != nil && strings.TrimSpace(*input.Title) == "" {
		return omnigentTicket{}, fmt.Errorf("%w: title must not be empty", ErrInvalidConfig)
	}
	if input.ClearDefer && input.Status != nil && normalizeStatus(string(*input.Status)) == StatusDeferred {
		return omnigentTicket{}, fmt.Errorf("%w: cannot clear the defer and set status deferred together", ErrInvalidConfig)
	}

	req := omnigentEditRequest{
		Title:       input.Title,
		Description: input.Description,
	}
	if input.Status != nil {
		stage, addLabels, removeLabels, err := omnigentStatusMutation(*input.Status)
		if err != nil {
			return omnigentTicket{}, err
		}
		req.StageID = &stage
		req.AddLabels = append(req.AddLabels, addLabels...)
		req.RemoveLabels = append(req.RemoveLabels, removeLabels...)
	}
	if input.Priority != nil {
		req.AddLabels = append(req.AddLabels, omnigentLabel{
			Key:   "priority",
			Value: formatPriority(*input.Priority),
		})
	}
	if input.Assignee != nil {
		if strings.TrimSpace(*input.Assignee) == "" {
			req.RemoveLabels = append(req.RemoveLabels, "assignee")
		} else {
			req.AddLabels = append(req.AddLabels, omnigentLabel{
				Key:   "assignee",
				Value: strings.TrimSpace(*input.Assignee),
			})
		}
	}
	if input.ClearDefer {
		req.RemoveLabels = append(req.RemoveLabels, "deferred")
	} else if input.DeferUntil != nil {
		// One operation per key: the timestamp replaces whatever the status
		// transition planned for the deferred label.
		req.AddLabels = slices.DeleteFunc(req.AddLabels, func(l omnigentLabel) bool { return l.Key == "deferred" })
		req.RemoveLabels = slices.DeleteFunc(req.RemoveLabels, func(k string) bool { return k == "deferred" })
		req.AddLabels = append(req.AddLabels, omnigentLabel{
			Key:   "deferred",
			Value: input.DeferUntil.UTC().Format(time.RFC3339),
		})
	}

	var updated omnigentTicket
	path := fmt.Sprintf("/v1/projects/%s/tickets/%s", url.PathEscape(o.projectID), url.PathEscape(id))
	if err := o.doJSON(ctx, http.MethodPatch, path, req, &updated); err != nil {
		return omnigentTicket{}, err
	}
	if updated.ID == "" {
		// The write landed but the server sent no ticket back (204, say).
		return o.getRaw(ctx, id)
	}
	tickets := []omnigentTicket{updated}
	err := o.markEnded(ctx, tickets)
	return tickets[0], err
}

// Claim assigns and moves a ticket to in_progress for the configured actor.
func (o *Omnigent) Claim(ctx context.Context, id string) (Task, error) {
	if o.readOnly {
		return Task{}, fmt.Errorf("%w: Claim", ErrReadOnly)
	}
	if o.actor == "" {
		return Task{}, fmt.Errorf("%w: actor is required for Claim", ErrInvalidConfig)
	}
	raw, err := o.getRaw(ctx, id)
	if err != nil {
		return Task{}, err
	}
	cur := omnigentTicketToTask(raw)
	if cur.Status == StatusClosed {
		return Task{}, &LostRaceError{ID: id}
	}
	mine := omnigentAssignedTo(raw, o.actor)
	if cur.Assignee != "" && !mine {
		return Task{}, &LostRaceError{ID: id, Owner: cur.Assignee}
	}
	if cur.Status == StatusInProgress && mine {
		return cur, nil
	}
	// An unanswered question keeps the ticket at needs-human whatever stage it
	// is moved to, so the claim could not take hold.
	if hasOmnigentAsk(raw.Ask) {
		return Task{}, &LostRaceError{ID: id}
	}
	status := StatusInProgress
	assignee := o.actor
	updated, err := o.updateRaw(ctx, id, UpdateInput{
		Status:   &status,
		Assignee: &assignee,
	})
	if err != nil {
		return Task{}, err
	}
	claimed := omnigentTicketToTask(updated)
	if !omnigentAssignedTo(updated, o.actor) {
		// Best effort: do not leave the ticket in progress with no owner.
		if claimed.Assignee == "" && cur.Status != StatusInProgress {
			_, _ = o.Update(ctx, id, UpdateInput{Status: &cur.Status})
		}
		return Task{}, &LostRaceError{ID: id, Owner: claimed.Assignee}
	}
	return claimed, nil
}

// Release relinquishes a claimed ticket back to open.
func (o *Omnigent) Release(ctx context.Context, id string) error {
	if o.readOnly {
		return fmt.Errorf("%w: Release", ErrReadOnly)
	}
	if o.actor == "" {
		return fmt.Errorf("%w: actor is required for Release", ErrInvalidConfig)
	}
	raw, err := o.getRaw(ctx, id)
	if err != nil {
		return err
	}
	cur := omnigentTicketToTask(raw)
	if !omnigentAssignedTo(raw, o.actor) {
		return fmt.Errorf("%w: ticket %s is assigned to %q", ErrNotOwner, id, cur.Assignee)
	}
	// Close keeps the assignee label; releasing would reopen the ticket.
	if cur.Status == StatusClosed {
		return fmt.Errorf("%w: ticket %s is closed and has no active claim", ErrNotOwner, id)
	}
	status := StatusOpen
	empty := ""
	_, err = o.Update(ctx, id, UpdateInput{
		Status:   &status,
		Assignee: &empty,
	})
	return err
}

// Heartbeat verifies that the configured actor still holds the ticket claim.
func (o *Omnigent) Heartbeat(ctx context.Context, id string) error {
	if o.readOnly {
		return fmt.Errorf("%w: Heartbeat", ErrReadOnly)
	}
	if o.actor == "" {
		return fmt.Errorf("%w: actor is required for Heartbeat", ErrInvalidConfig)
	}
	raw, err := o.getRaw(ctx, id)
	if err != nil {
		return err
	}
	cur := omnigentTicketToTask(raw)
	if cur.Status != StatusInProgress || !omnigentAssignedTo(raw, o.actor) {
		return fmt.Errorf("%w: ticket %s is not actively claimed by %q", ErrNotOwner, id, o.actor)
	}
	return nil
}

// Close moves a ticket to the done stage and optionally records a final comment.
func (o *Omnigent) Close(ctx context.Context, id string, input CloseInput) error {
	if o.readOnly {
		return fmt.Errorf("%w: Close", ErrReadOnly)
	}
	if err := validateOmnigentID("ticket", id); err != nil {
		return err
	}
	if strings.TrimSpace(input.IfAssignee) != "" {
		raw, err := o.getRaw(ctx, id)
		if err != nil {
			return err
		}
		if !omnigentAssignedTo(raw, input.IfAssignee) {
			return fmt.Errorf("%w: ticket %s assignee is %q, expected %q", ErrLostRace, id, omnigentTicketToTask(raw).Assignee, input.IfAssignee)
		}
	}
	doneStage := "done"
	req := omnigentEditRequest{
		StageID: &doneStage,
	}
	if reason := strings.TrimSpace(input.Reason); reason != "" {
		req.Comment = &reason
		req.Final = true
	}
	path := fmt.Sprintf("/v1/projects/%s/tickets/%s", url.PathEscape(o.projectID), url.PathEscape(id))
	err := o.doJSON(ctx, http.MethodPatch, path, req, nil)
	var refused *omnigentHTTPError
	if req.Final && errors.As(err, &refused) && refused.status == http.StatusBadRequest {
		// Omnigent refuses the whole edit when a final update does not read as
		// a full summary, which a short reason never does. Nothing was written,
		// so close with the reason as an ordinary comment.
		req.Final = false
		err = o.doJSON(ctx, http.MethodPatch, path, req, nil)
	}
	return err
}

// AddDependency records dependsOnID in the ticket's related_ids list.
func (o *Omnigent) AddDependency(ctx context.Context, id, dependsOnID string) error {
	if o.readOnly {
		return fmt.Errorf("%w: AddDependency", ErrReadOnly)
	}
	if err := validateOmnigentID("ticket", id); err != nil {
		return err
	}
	if strings.TrimSpace(dependsOnID) == "" {
		return fmt.Errorf("%w: dependsOnID is required", ErrInvalidConfig)
	}
	if err := validateOmnigentID("ticket", dependsOnID); err != nil {
		return err
	}
	if id == dependsOnID {
		return fmt.Errorf("%w: task %s cannot depend on itself", ErrInvalidConfig, id)
	}
	cur, err := o.getRaw(ctx, id)
	if err != nil {
		return err
	}
	if slices.Contains(cur.RelatedIDs, dependsOnID) {
		return nil
	}
	next := append(slices.Clone(cur.RelatedIDs), dependsOnID)
	path := fmt.Sprintf("/v1/projects/%s/tickets/%s", url.PathEscape(o.projectID), url.PathEscape(id))
	return o.doJSON(ctx, http.MethodPatch, path, omnigentEditRequest{RelatedIDs: &next}, nil)
}

// RemoveDependency removes dependsOnID from the ticket's related_ids list.
func (o *Omnigent) RemoveDependency(ctx context.Context, id, dependsOnID string) error {
	if o.readOnly {
		return fmt.Errorf("%w: RemoveDependency", ErrReadOnly)
	}
	if err := validateOmnigentID("ticket", id); err != nil {
		return err
	}
	if strings.TrimSpace(dependsOnID) == "" {
		return fmt.Errorf("%w: dependsOnID is required", ErrInvalidConfig)
	}
	if err := validateOmnigentID("ticket", dependsOnID); err != nil {
		return err
	}
	cur, err := o.getRaw(ctx, id)
	if err != nil {
		return err
	}
	next := make([]string, 0, len(cur.RelatedIDs))
	removed := false
	for _, rel := range cur.RelatedIDs {
		if rel == dependsOnID {
			removed = true
			continue
		}
		next = append(next, rel)
	}
	if !removed {
		return nil
	}
	path := fmt.Sprintf("/v1/projects/%s/tickets/%s", url.PathEscape(o.projectID), url.PathEscape(id))
	return o.doJSON(ctx, http.MethodPatch, path, omnigentEditRequest{RelatedIDs: &next}, nil)
}

// Dependencies returns the ticket's related_ids as DependencyRef entries.
func (o *Omnigent) Dependencies(ctx context.Context, id string) ([]DependencyRef, error) {
	cur, err := o.getRaw(ctx, id)
	if err != nil {
		return nil, err
	}
	deps := make([]DependencyRef, 0, len(cur.RelatedIDs))
	for _, rel := range cur.RelatedIDs {
		deps = append(deps, DependencyRef{ID: rel, Type: "related"})
	}
	return deps, nil
}

// AddLabel attaches a label to the ticket. Labels in "key=value" form set
// key and value; plain labels set key with an empty value.
func (o *Omnigent) AddLabel(ctx context.Context, id, label string) error {
	if o.readOnly {
		return fmt.Errorf("%w: AddLabel", ErrReadOnly)
	}
	if err := validateOmnigentID("ticket", id); err != nil {
		return err
	}
	lbl, err := parseOmnigentUserLabel(label)
	if err != nil {
		return err
	}
	path := fmt.Sprintf("/v1/projects/%s/tickets/%s", url.PathEscape(o.projectID), url.PathEscape(id))
	return o.doJSON(ctx, http.MethodPatch, path, omnigentEditRequest{
		AddLabels: []omnigentLabel{lbl},
	}, nil)
}

// RemoveLabel detaches a label from the ticket. "key" removes the key whatever
// its value; "key=value" removes it only while it holds that value.
func (o *Omnigent) RemoveLabel(ctx context.Context, id, label string) error {
	if o.readOnly {
		return fmt.Errorf("%w: RemoveLabel", ErrReadOnly)
	}
	if err := validateOmnigentID("ticket", id); err != nil {
		return err
	}
	lbl, err := parseOmnigentUserLabel(label)
	if err != nil {
		return err
	}
	if lbl.Value != "" {
		tk, err := o.getRaw(ctx, id)
		if err != nil {
			return err
		}
		if !slices.Contains(tk.Labels, lbl) {
			return nil
		}
	}
	path := fmt.Sprintf("/v1/projects/%s/tickets/%s", url.PathEscape(o.projectID), url.PathEscape(id))
	return o.doJSON(ctx, http.MethodPatch, path, omnigentEditRequest{
		RemoveLabels: []string{lbl.Key},
	}, nil)
}

// AddComment posts a comment to the ticket.
func (o *Omnigent) AddComment(ctx context.Context, id, body string) error {
	if o.readOnly {
		return fmt.Errorf("%w: AddComment", ErrReadOnly)
	}
	if err := validateOmnigentID("ticket", id); err != nil {
		return err
	}
	if strings.TrimSpace(body) == "" {
		return fmt.Errorf("%w: comment body must not be empty", ErrInvalidConfig)
	}
	path := fmt.Sprintf("/v1/projects/%s/tickets/%s/comments", url.PathEscape(o.projectID), url.PathEscape(id))
	return o.doJSON(ctx, http.MethodPost, path, omnigentCommentRequest{Text: body}, nil)
}

// Comments returns comment events from the ticket's /events stream.
func (o *Omnigent) Comments(ctx context.Context, id string) ([]Comment, error) {
	if err := validateOmnigentID("ticket", id); err != nil {
		return nil, err
	}
	var (
		comments []Comment
		after    string
		cursors  = make(map[string]bool)
	)
	for pageNum := 0; pageNum < maxOmnigentPages; pageNum++ {
		q := url.Values{}
		q.Set("limit", strconv.Itoa(omnigentPageLimit))
		if after != "" {
			q.Set("after", after)
		}
		path := fmt.Sprintf("/v1/projects/%s/tickets/%s/events?%s",
			url.PathEscape(o.projectID), url.PathEscape(id), q.Encode())
		var page omnigentEventList
		if err := o.getPage(ctx, path, &page); err != nil {
			return nil, err
		}
		for _, ev := range page.Data {
			if ev.Kind != "comment" {
				continue
			}
			var payload struct {
				Text string `json:"text"`
			}
			if len(ev.Payload) > 0 {
				_ = json.Unmarshal(ev.Payload, &payload)
			}
			comments = append(comments, Comment{
				ID:        ev.ID,
				IssueID:   firstNonEmpty(ev.TicketID, id),
				Author:    ev.UserID,
				Body:      payload.Text,
				CreatedAt: unixSecondsPtr(ev.CreatedAt),
			})
		}
		// A last page may echo the cursor it was asked for.
		if page.NextCursor == nil || *page.NextCursor == "" || *page.NextCursor == after {
			return comments, nil
		}
		if after = *page.NextCursor; cursors[after] {
			return nil, errOmnigentCursorLoop("events", after)
		}
		cursors[after] = true
	}
	return nil, &AdapterError{
		Category: "omnigent_api",
		Cause:    fmt.Errorf("omnigent events exceeded maximum page count (%d)", maxOmnigentPages),
	}
}

// GetMetadata returns ErrUnsupported because Omnigent tickets have no arbitrary metadata map.
func (o *Omnigent) GetMetadata(context.Context, string, string) (string, error) {
	return "", fmt.Errorf("%w: omnigent adapter does not support task metadata", ErrUnsupported)
}

// SetMetadata returns ErrUnsupported because Omnigent tickets have no arbitrary metadata map.
func (o *Omnigent) SetMetadata(context.Context, string, string, string) error {
	if o.readOnly {
		return fmt.Errorf("%w: SetMetadata", ErrReadOnly)
	}
	return fmt.Errorf("%w: omnigent adapter does not support task metadata", ErrUnsupported)
}

func (o *Omnigent) getRaw(ctx context.Context, id string) (omnigentTicket, error) {
	if err := validateOmnigentID("ticket", id); err != nil {
		return omnigentTicket{}, err
	}
	var tk omnigentTicket
	path := fmt.Sprintf("/v1/projects/%s/tickets/%s", url.PathEscape(o.projectID), url.PathEscape(id))
	if err := o.doJSON(ctx, http.MethodGet, path, nil, &tk); err != nil {
		return omnigentTicket{}, err
	}
	if err := o.checkTicket(tk); err != nil {
		return omnigentTicket{}, err
	}
	tickets := []omnigentTicket{tk}
	err := o.markEnded(ctx, tickets)
	return tickets[0], err
}

// markEnded sets ended on the tickets in an end stage the project named
// itself. The project's stages are read only when a ticket is in a stage
// mapOmnigentStage does not know.
func (o *Omnigent) markEnded(ctx context.Context, tickets []omnigentTicket) error {
	var endStages map[string]bool
	for i, tk := range tickets {
		if omnigentKnownStage(tk.StageID) {
			continue
		}
		if endStages == nil {
			var summary struct {
				Stages []struct {
					ID         string `json:"id"`
					IsComplete bool   `json:"is_complete"`
				} `json:"stages"`
			}
			path := fmt.Sprintf("/v1/projects/%s/tickets/summary", url.PathEscape(o.projectID))
			// The tickets exist, so a missing summary must not read as
			// ErrNotFound for them.
			if err := o.doJSON(ctx, http.MethodGet, path, nil, &summary); err != nil && !errors.Is(err, ErrNotFound) {
				return err
			}
			endStages = make(map[string]bool, len(summary.Stages))
			for _, stage := range summary.Stages {
				endStages[stage.ID] = stage.IsComplete
			}
		}
		tickets[i].ended = endStages[tk.StageID]
	}
	return nil
}

func (o *Omnigent) listTickets(ctx context.Context) ([]omnigentTicket, error) {
	var (
		out     []omnigentTicket
		seen    = make(map[string]struct{})
		after   string
		cursors = make(map[string]bool)
	)
	for pageNum := 0; pageNum < maxOmnigentPages; pageNum++ {
		q := url.Values{}
		q.Set("limit", strconv.Itoa(omnigentPageLimit))
		if after != "" {
			q.Set("after", after)
		}
		path := fmt.Sprintf("/v1/projects/%s/tickets?%s", url.PathEscape(o.projectID), q.Encode())
		var page omnigentTicketList
		if err := o.getPage(ctx, path, &page); err != nil {
			return nil, err
		}
		for _, tk := range page.Data {
			if err := o.checkTicket(tk); err != nil {
				return nil, err
			}
			if _, dup := seen[tk.ID]; dup {
				continue
			}
			seen[tk.ID] = struct{}{}
			out = append(out, tk)
		}
		if page.NextCursor == nil || *page.NextCursor == "" || *page.NextCursor == after {
			if err := o.markEnded(ctx, out); err != nil {
				return nil, err
			}
			return out, nil
		}
		if after = *page.NextCursor; cursors[after] {
			return nil, errOmnigentCursorLoop("list", after)
		}
		cursors[after] = true
	}
	return nil, &AdapterError{
		Category: "omnigent_api",
		Cause:    fmt.Errorf("omnigent list exceeded maximum page count (%d)", maxOmnigentPages),
	}
}

// getPage fetches one list page. A 2xx body without a "data" key is not a
// list; reading it as one would report an empty project.
func (o *Omnigent) getPage(ctx context.Context, path string, dst any) error {
	var raw json.RawMessage
	if err := o.doJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return err
	}
	var probe struct {
		Data json.RawMessage `json:"data"`
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &probe); err != nil {
			return &AdapterError{Category: "omnigent_response", Cause: err}
		}
	}
	if probe.Data == nil {
		return &AdapterError{Category: "omnigent_response", Cause: errors.New("list response has no data")}
	}
	trimmed := bytes.TrimSpace(probe.Data)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return &AdapterError{Category: "omnigent_response", Cause: errors.New("list response data is not an array")}
	}
	var elems []json.RawMessage
	if err := json.Unmarshal(trimmed, &elems); err != nil {
		return &AdapterError{Category: "omnigent_response", Cause: err}
	}
	for _, elem := range elems {
		et := bytes.TrimSpace(elem)
		if len(et) == 0 || et[0] != '{' {
			return &AdapterError{Category: "omnigent_response", Cause: errors.New("list response contains a non-object item")}
		}
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return &AdapterError{Category: "omnigent_response", Cause: err}
	}
	return nil
}

func (o *Omnigent) hydrateComments(ctx context.Context, tasks []Task, commentCounts map[string]int) error {
	return hydrateCommentsConcurrently(ctx, tasks, commentCounts, commentHydrationConcurrency, o.Comments)
}

func (o *Omnigent) doJSON(ctx context.Context, method, path string, reqBody any, dst any) error {
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return &AdapterError{Category: "omnigent_request", Cause: err}
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, o.baseURL+path, bodyReader)
	if err != nil {
		return &AdapterError{Category: "omnigent_request", Cause: err}
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if o.token != "" {
		req.Header.Set("Authorization", "Bearer "+o.token)
	}
	for k, v := range o.headers {
		req.Header.Set(k, v)
	}

	resp, err := o.client.Do(req)
	if err != nil {
		return &AdapterError{Category: "omnigent_request", Cause: err}
	}
	defer resp.Body.Close()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, readLimit(o.maxOutputBytes)))
	if err != nil {
		return &AdapterError{Category: "omnigent_response", Cause: err}
	}
	if int64(len(rawResp)) > o.maxOutputBytes {
		return fmt.Errorf("%w: omnigent response exceeds %d bytes", ErrOutputLimit, o.maxOutputBytes)
	}

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return &AdapterError{Category: "omnigent_api", Cause: fmt.Errorf(
			"HTTP %d: redirect to %q not followed", resp.StatusCode, resp.Header.Get("Location"))}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return mapOmnigentHTTPError(resp.StatusCode, rawResp)
	}
	trimmedResp := bytes.TrimSpace(rawResp)
	if len(trimmedResp) == 0 {
		return nil
	}
	if trimmedResp[0] != '{' {
		return &AdapterError{Category: "omnigent_response", Cause: errors.New("response is not a JSON object")}
	}
	if dst == nil {
		if !json.Valid(trimmedResp) {
			return &AdapterError{Category: "omnigent_response", Cause: errors.New("malformed JSON response")}
		}
		return nil
	}
	if err := json.Unmarshal(trimmedResp, dst); err != nil {
		return &AdapterError{Category: "omnigent_response", Cause: err}
	}
	return nil
}

// omnigentHTTPError is the cause of an [AdapterError] for a refused request.
type omnigentHTTPError struct {
	status   int
	msg      string
	sentinel error
}

func (e *omnigentHTTPError) Error() string { return fmt.Sprintf("HTTP %d: %s", e.status, e.msg) }
func (e *omnigentHTTPError) Unwrap() error { return e.sentinel }

func mapOmnigentHTTPError(status int, body []byte) error {
	var errResp omnigentErrorResponse
	_ = json.Unmarshal(body, &errResp)

	msg := strings.TrimSpace(errResp.Detail)
	code := ""
	if errResp.Error != nil {
		code = strings.TrimSpace(errResp.Error.Code)
		if m := strings.TrimSpace(errResp.Error.Message); m != "" {
			msg = m
		}
	}
	if msg == "" {
		// Not the API's error shape (a proxy page, say): keep the error short.
		msg = strings.TrimSpace(strings.ToValidUTF8(string(body[:min(len(body), 256)]), ""))
	}
	if msg == "" {
		msg = http.StatusText(status)
	}

	var sentinel error
	switch status {
	case http.StatusNotFound:
		sentinel = ErrNotFound
	case http.StatusConflict:
		sentinel = ErrLostRace
	case http.StatusForbidden:
		sentinel = ErrNotOwner
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		if code == "not_found" {
			sentinel = ErrNotFound
		}
	}
	return &AdapterError{Category: "omnigent_api", Cause: &omnigentHTTPError{status: status, msg: msg, sentinel: sentinel}}
}

func omnigentTicketToTask(tk omnigentTicket) Task {
	status := mapOmnigentStage(tk.StageID, tk.Labels, hasOmnigentAsk(tk.Ask))
	if tk.ended {
		status = StatusClosed
	}
	var (
		taskType string
		assignee string
		priority int
		labels   []string
		deferAt  *time.Time
	)
	for _, lbl := range tk.Labels {
		key := strings.ToLower(strings.TrimSpace(lbl.Key))
		switch key {
		case "kind":
			taskType = lbl.Value
		case "assignee":
			assignee = lbl.Value
		case "priority":
			if p, ok := parsePriorityValue(lbl.Value); ok {
				priority = p
			}
		case "deferred":
			if lbl.Value != "" {
				deferAt = parseFlexibleTime(lbl.Value)
			}
		case "blocked", "needs-human":
			// Reflected in normalized Status.
		default:
			if lbl.Value != "" {
				labels = append(labels, lbl.Key+"="+lbl.Value)
			} else if lbl.Key != "" {
				labels = append(labels, lbl.Key)
			}
		}
	}
	var blockedBy []DependencyRef
	for _, rel := range tk.RelatedIDs {
		blockedBy = append(blockedBy, DependencyRef{ID: rel, Type: "related"})
	}
	return Task{
		ID:          tk.ID,
		Title:       tk.Title,
		Description: tk.Description,
		Notes:       tk.LatestUpdate,
		Status:      status,
		State:       tk.StageID,
		Type:        taskType,
		Priority:    priority,
		Assignee:    assignee,
		Owner:       tk.OwnerID,
		Labels:      labels,
		BlockedBy:   blockedBy,
		CreatedAt:   unixSecondsPtr(tk.CreatedAt),
		UpdatedAt:   unixSecondsPtr(tk.UpdatedAt),
		ClosedAt:    unixSecondsPtrPtr(tk.CompletedAt),
		DeferUntil:  deferAt,
	}
}

func mapOmnigentStage(stageID string, labels []omnigentLabel, hasAsk bool) Status {
	norm := strings.ToLower(strings.TrimSpace(stageID))
	switch norm {
	case "done", "completed", "closed", "cancelled", "canceled":
		return StatusClosed
	case "in_progress", "working":
		if hasAsk || hasOmnigentLabel(labels, "needs-human") {
			return StatusNeedsHuman
		}
		if hasOmnigentLabel(labels, "blocked") {
			return StatusBlocked
		}
		return StatusInProgress
	case "review", "in_review", "needs_human", "needs-human":
		return StatusNeedsHuman
	case "blocked":
		return StatusBlocked
	case "deferred":
		return StatusDeferred
	default:
		if hasAsk || hasOmnigentLabel(labels, "needs-human") {
			return StatusNeedsHuman
		}
		if hasOmnigentLabel(labels, "blocked") {
			return StatusBlocked
		}
		if omnigentDeferred(labels) {
			return StatusDeferred
		}
		return StatusOpen
	}
}

// omnigentKnownStage reports whether a stage id has a meaning of its own.
// Every other id reads as open unless the project marks it as an end stage.
func omnigentKnownStage(stageID string) bool {
	norm := strings.ToLower(strings.TrimSpace(stageID))
	return norm == "" || norm == "open" || mapOmnigentStage(norm, nil, false) != StatusOpen
}

// omnigentAssignedTo reports whether who names the ticket's assignee. Omnigent
// accepts a role's name in any case, its id, or "orchestrator" for the Lead,
// and shows the role's current name, so the text need not match what was sent.
func omnigentAssignedTo(tk omnigentTicket, who string) bool {
	who = strings.Join(strings.Fields(who), " ")
	i := slices.IndexFunc(tk.Labels, func(l omnigentLabel) bool {
		return strings.EqualFold(strings.TrimSpace(l.Key), "assignee")
	})
	if i < 0 || who == "" {
		return false
	}
	assignee := tk.Labels[i]
	if strings.EqualFold(who, strings.Join(strings.Fields(assignee.Value), " ")) {
		return true
	}
	if assignee.IdentityID == "" {
		return false
	}
	if strings.EqualFold(who, "lead") || strings.EqualFold(who, "orchestrator") {
		return assignee.IdentityID == omnigentLeadIdentity
	}
	id := strings.ReplaceAll(strings.TrimPrefix(who, "identity:"), "-", "")
	return strings.EqualFold(id, assignee.IdentityID)
}

func omnigentStatusMutation(status Status) (stageID string, addLabels []omnigentLabel, removeLabels []string, err error) {
	// HTTP status values are not argv elements, so tolerate surrounding
	// whitespace and case variants and normalize them before validating.
	status = Status(strings.TrimSpace(string(status)))
	if err := validateStatusInput(status); err != nil {
		return "", nil, nil, err
	}
	norm := normalizeStatus(string(status))
	switch norm {
	case StatusOpen:
		return "open", nil, []string{"blocked", "needs-human", "deferred"}, nil
	case StatusInProgress:
		return "in_progress", nil, []string{"blocked", "needs-human", "deferred"}, nil
	case StatusNeedsHuman:
		return "review", nil, []string{"blocked", "deferred"}, nil
	case StatusBlocked:
		return "open", []omnigentLabel{{Key: "blocked", Value: ""}}, []string{"needs-human", "deferred"}, nil
	case StatusDeferred:
		return "open", []omnigentLabel{{Key: "deferred", Value: ""}}, []string{"blocked", "needs-human"}, nil
	case StatusClosed:
		return "done", nil, []string{"blocked", "needs-human", "deferred"}, nil
	default:
		return "", nil, nil, fmt.Errorf("%w: unsupported omnigent status %q", ErrInvalidConfig, status)
	}
}

func encodeOmnigentLabels(input CreateInput) ([]omnigentLabel, error) {
	var labels []omnigentLabel
	if t := strings.TrimSpace(input.Type); t != "" {
		labels = append(labels, omnigentLabel{Key: "kind", Value: t})
	}
	if a := strings.TrimSpace(input.Assignee); a != "" {
		labels = append(labels, omnigentLabel{Key: "assignee", Value: a})
	}
	if input.Priority != nil {
		labels = append(labels, omnigentLabel{Key: "priority", Value: formatPriority(*input.Priority)})
	}
	seen := make(map[string]bool, len(labels)+len(input.Labels))
	for _, lbl := range labels {
		seen[strings.ToLower(lbl.Key)] = true
	}
	for _, raw := range input.Labels {
		lbl, err := parseOmnigentUserLabel(raw)
		if err != nil {
			return nil, err
		}
		key := strings.ToLower(lbl.Key)
		if seen[key] {
			return nil, fmt.Errorf("%w: duplicate label key %q", ErrInvalidConfig, lbl.Key)
		}
		seen[key] = true
		labels = append(labels, lbl)
	}
	return labels, nil
}

// omnigentReservedLabels are the label keys the adapter stores task fields in.
var omnigentReservedLabels = []string{"kind", "assignee", "priority", "deferred", "blocked", "needs-human"}

// parseOmnigentUserLabel parses a caller-supplied label and rejects the keys
// that carry type, claim, priority, and status, which have their own methods.
func parseOmnigentUserLabel(raw string) (omnigentLabel, error) {
	lbl, ok := parseOmnigentLabel(raw)
	if !ok {
		return omnigentLabel{}, fmt.Errorf("%w: invalid label %q", ErrInvalidConfig, raw)
	}
	for _, reserved := range omnigentReservedLabels {
		if strings.EqualFold(lbl.Key, reserved) {
			return omnigentLabel{}, fmt.Errorf("%w: label key %q is reserved by the omnigent adapter", ErrInvalidConfig, lbl.Key)
		}
	}
	return lbl, nil
}

// validateOmnigentID rejects IDs with surrounding whitespace, path or query
// delimiters, NULs, or other control characters. IDs are matched exactly, so
// silently trimming them could address a different ticket.
func validateOmnigentID(kind, id string) error {
	if strings.TrimSpace(id) == "" {
		return fmt.Errorf("%w: %s id is required", ErrInvalidConfig, kind)
	}
	if strings.TrimSpace(id) != id {
		return fmt.Errorf("%w: omnigent %s id %q must not have surrounding whitespace", ErrInvalidConfig, kind, id)
	}
	if id == "." || id == ".." || strings.ContainsAny(id, `/\?#`) ||
		strings.ContainsFunc(id, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return fmt.Errorf("%w: invalid omnigent %s id %q", ErrInvalidConfig, kind, id)
	}
	return nil
}

// checkTicket rejects a 2xx response that carries no ticket, so an empty
// body or a bare {} never becomes an open, unclaimed task.
func (o *Omnigent) checkTicket(tk omnigentTicket) error {
	if tk.ID == "" {
		return &AdapterError{Category: "omnigent_response", Cause: errors.New("response has no ticket id")}
	}
	return nil
}

func errOmnigentCursorLoop(what, cursor string) error {
	return &AdapterError{
		Category: "omnigent_api",
		Cause:    fmt.Errorf("omnigent %s repeated cursor %q", what, cursor),
	}
}

// omnigentDeferred reports whether a deferred label is still in force. A
// label without a timestamp defers indefinitely.
func omnigentDeferred(labels []omnigentLabel) bool {
	for _, lbl := range labels {
		if strings.EqualFold(strings.TrimSpace(lbl.Key), "deferred") {
			until := parseFlexibleTime(lbl.Value)
			return until == nil || until.After(time.Now())
		}
	}
	return false
}

func parseOmnigentLabel(raw string) (omnigentLabel, bool) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return omnigentLabel{}, false
	}
	validPart := func(part string) bool {
		return !strings.ContainsFunc(part, func(r rune) bool {
			return unicode.IsSpace(r) || unicode.IsControl(r)
		})
	}
	if k, v, ok := strings.Cut(raw, "="); ok {
		if k == "" || !validPart(k) || !validPart(v) {
			return omnigentLabel{}, false
		}
		return omnigentLabel{Key: k, Value: v}, true
	}
	if !validPart(raw) {
		return omnigentLabel{}, false
	}
	return omnigentLabel{Key: raw, Value: ""}, true
}

func hasOmnigentLabel(labels []omnigentLabel, key string) bool {
	for _, lbl := range labels {
		if strings.EqualFold(strings.TrimSpace(lbl.Key), key) {
			return true
		}
	}
	return false
}

func hasOmnigentAsk(ask json.RawMessage) bool {
	trimmed := bytes.TrimSpace(ask)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

func parsePriorityValue(v string) (int, bool) {
	s := strings.TrimSpace(strings.ToUpper(v))
	s = strings.TrimPrefix(s, "P")
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0, false
	}
	return n, true
}

func unixSecondsPtr(sec int64) *time.Time {
	if sec <= 0 {
		return nil
	}
	t := time.Unix(sec, 0).UTC()
	return &t
}

func unixSecondsPtrPtr(sec *int64) *time.Time {
	if sec == nil {
		return nil
	}
	return unixSecondsPtr(*sec)
}
