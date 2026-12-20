package taskstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultBoardChannel   = "tasks"
	boardPageLimit        = 500
	maxBoardPages         = 1000
	boardLabelPrefix      = "label."
	boardMetaPrefix       = "meta."
	boardPriorityLabelKey = "taskstore.priority"
	boardTypeLabelKey     = "taskstore.type"
	boardDeferLabelKey    = "taskstore.defer_until"
)

// BoardConfig configures the @vercel/board (Boardwalk / Vercel Board / board-beads) adapter.
type BoardConfig struct {
	// URL is the base mount URL of the board HTTP API (for example,
	// "http://127.0.0.1:4100/api/board" or "https://board.example.com/api/board").
	// When empty in HTTP mode, NewBoard falls back to the BOARD_URL environment variable.
	URL string `yaml:"url,omitempty" json:"url,omitempty"`
	// Token is the Bearer credential sent in the Authorization header.
	// When empty in HTTP mode, NewBoard falls back to the BOARD_TOKEN environment variable.
	Token string `yaml:"token,omitempty" json:"token,omitempty"`
	// Channel is the default board channel path for creating and listing tasks
	// (defaults to "tasks"). Segments must match [a-z0-9][a-z0-9_-]* joined by "/".
	Channel string `yaml:"channel,omitempty" json:"channel,omitempty"`
	// Lease is the requested claim lease duration, rounded to integer seconds.
	// Zero defers to the board server's default lease duration.
	Lease time.Duration `yaml:"lease,omitempty" json:"lease,omitempty"`
	// CFAccessClientID optionally sets the CF-Access-Client-Id header for Cloudflare Access.
	// When empty, NewBoard falls back to CF_ACCESS_CLIENT_ID if set.
	CFAccessClientID string `yaml:"cf_access_client_id,omitempty" json:"cf_access_client_id,omitempty"`
	// CFAccessClientSecret optionally sets the CF-Access-Client-Secret header for Cloudflare Access.
	// When empty, NewBoard falls back to CF_ACCESS_CLIENT_SECRET if set.
	CFAccessClientSecret string `yaml:"cf_access_client_secret,omitempty" json:"cf_access_client_secret,omitempty"`
	// Headers specifies optional extra static HTTP headers sent on every board request
	// (for example, x-vercel-protection-bypass).
	Headers map[string]string `yaml:"headers,omitempty" json:"headers,omitempty"`
	// HTTPClient optionally overrides the *http.Client used by the built-in HTTP backend.
	// Ignored when Backend is supplied directly.
	HTTPClient *http.Client `yaml:"-" json:"-"`
	// Backend injects a direct BoardBackend implementation instead of creating an HTTP client.
	Backend BoardBackend `yaml:"-" json:"-"`
}

// Board implements [TaskStore] against a @vercel/board (0.87.1) backend,
// supporting both HTTP mode (Vercel Board, Boardwalk / boardwalk-cf, board-beads,
// or local @vercel/board servers) and direct [BoardBackend] injection.
type Board struct {
	backend      BoardBackend
	channel      string
	actor        string
	leaseSeconds int

	mu     sync.Mutex
	claims map[string]BoardClaim
}

var _ TaskStore = (*Board)(nil)

// NewBoard validates cfg and constructs a [Board] adapter.
//
// If cfg.Board.Backend is non-nil, the adapter uses it directly without
// constructing an HTTP client. Otherwise it configures a [BoardHTTPBackend]
// from cfg.Board with environment fallbacks for BOARD_URL, BOARD_TOKEN,
// CF_ACCESS_CLIENT_ID, and CF_ACCESS_CLIENT_SECRET.
func NewBoard(cfg Config) (*Board, error) {
	resolved := ResolveConfig(cfg)
	var bc BoardConfig
	if resolved.Board != nil {
		bc = *resolved.Board
	}

	channel := strings.TrimSpace(bc.Channel)
	if channel == "" {
		channel = defaultBoardChannel
	}
	if !isValidBoardChannel(channel) {
		return nil, fmt.Errorf("%w: invalid board channel %q", ErrInvalidConfig, channel)
	}
	if bc.Lease < 0 {
		return nil, fmt.Errorf("%w: board lease must not be negative", ErrInvalidConfig)
	}
	leaseSeconds := int(bc.Lease / time.Second)
	if bc.Lease > 0 && leaseSeconds == 0 {
		leaseSeconds = 1
	}

	backend := bc.Backend
	if backend == nil {
		httpBackend, err := NewBoardHTTPBackend(BoardHTTPConfig{
			URL:                  firstNonEmpty(bc.URL, os.Getenv("BOARD_URL")),
			Token:                firstNonEmpty(bc.Token, os.Getenv("BOARD_TOKEN")),
			Profile:              resolved.Actor,
			CFAccessClientID:     firstNonEmpty(bc.CFAccessClientID, os.Getenv("CF_ACCESS_CLIENT_ID")),
			CFAccessClientSecret: firstNonEmpty(bc.CFAccessClientSecret, os.Getenv("CF_ACCESS_CLIENT_SECRET")),
			Headers:              bc.Headers,
			Timeout:              resolved.Timeout,
			HTTPClient:           bc.HTTPClient,
		})
		if err != nil {
			return nil, err
		}
		backend = httpBackend
	}

	return &Board{
		backend:      backend,
		channel:      channel,
		actor:        resolved.Actor,
		leaseSeconds: leaseSeconds,
		claims:       make(map[string]BoardClaim),
	}, nil
}

// NewBoardWithBackend constructs a [Board] adapter directly around backend
// without constructing an HTTP client.
func NewBoardWithBackend(backend BoardBackend, cfg Config) (*Board, error) {
	if backend == nil {
		return nil, fmt.Errorf("%w: board backend must not be nil", ErrInvalidConfig)
	}
	var bc BoardConfig
	if cfg.Board != nil {
		bc = *cfg.Board
	}
	bc.Backend = backend
	cfg.Adapter = AdapterBoard
	cfg.Board = &bc
	return NewBoard(cfg)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func (b *Board) getClaim(id string) (BoardClaim, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	c, ok := b.claims[id]
	return c, ok
}

func (b *Board) setClaim(id string, c BoardClaim) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.claims[id] = c
}

func (b *Board) updateClaimUntil(id string, epoch int, until string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if cur, ok := b.claims[id]; ok && cur.Epoch == epoch {
		cur.Until = until
		b.claims[id] = cur
	}
}

func (b *Board) deleteClaim(id string, epoch int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if cur, ok := b.claims[id]; ok && (epoch == 0 || cur.Epoch == epoch) {
		delete(b.claims, id)
	}
}

// Capabilities probes board reachability via GET / and reports the feature set
// supported by the @vercel/board adapter.
func (b *Board) Capabilities(ctx context.Context) (Capabilities, error) {
	if _, err := b.backend.Discovery(ctx); err != nil {
		return Capabilities{}, mapBoardError("", err)
	}
	return Capabilities{
		RenameTask:     true,
		AtomicClaim:    true,
		CrossHostClaim: true,
		Metadata:       true,
		MutableLabels:  true,
		Dependencies:   true,
		ListComments:   true,
	}, nil
}

// List returns tasks matching query from the configured board channel.
func (b *Board) List(ctx context.Context, query ListQuery) ([]Task, error) {
	state := "open"
	if query.includesClosed() {
		state = "all"
	}
	tasks, err := b.listByState(ctx, state)
	if err != nil {
		return nil, err
	}
	return filterTasks(tasks, query), nil
}

// Ready returns unblocked, unclaimed open tasks (board state "ready") matching query.
func (b *Board) Ready(ctx context.Context, query ListQuery) ([]Task, error) {
	tasks, err := b.listByState(ctx, "ready")
	if err != nil {
		return nil, err
	}
	return filterTasks(tasks, query), nil
}

func (b *Board) listByState(ctx context.Context, state string) ([]Task, error) {
	var (
		out   []Task
		seen  = make(map[string]struct{})
		after string
	)
	for pageNum := 0; pageNum < maxBoardPages; pageNum++ {
		page, err := b.backend.ListTasks(ctx, BoardTasksQuery{
			Channel: b.channel,
			State:   state,
			After:   after,
			Limit:   boardPageLimit,
		})
		if err != nil {
			return nil, mapBoardError("", err)
		}
		if len(page.Tasks) == 0 {
			break
		}
		lastID := ""
		for _, summary := range page.Tasks {
			msg := summary.Message
			if msg.ID != "" {
				lastID = msg.ID
			}
			if msg.Task == nil || msg.Deleted {
				continue
			}
			if _, dup := seen[msg.ID]; dup {
				continue
			}
			seen[msg.ID] = struct{}{}
			out = append(out, boardMessageToTask(msg))
		}
		if lastID == "" || lastID == after {
			break
		}
		after = lastID
	}
	return out, nil
}

// Get retrieves a single task by ID via GET /messages/:id.
func (b *Board) Get(ctx context.Context, id string) (Task, error) {
	thread, err := b.backend.GetThread(ctx, id, BoardThreadQuery{Limit: 1})
	if err != nil {
		return Task{}, mapBoardError(id, err)
	}
	if thread.Message.Task == nil {
		return Task{}, fmt.Errorf("%w: message %s is not a task", ErrNotFound, id)
	}
	return boardMessageToTask(thread.Message), nil
}

// Create creates a new task thread in the configured board channel via POST /tasks.
func (b *Board) Create(ctx context.Context, input CreateInput) (Task, error) {
	if strings.TrimSpace(input.Title) == "" {
		return Task{}, fmt.Errorf("%w: title is required", ErrInvalidConfig)
	}
	labels, err := encodeCreateBoardLabels(input)
	if err != nil {
		return Task{}, err
	}
	req := BoardCreateTaskRequest{
		Channel: b.channel,
		Text:    formatBoardTaskText(input.Title, input.Description),
		Labels:  labels,
	}
	if strings.TrimSpace(input.Assignee) != "" {
		assignee := strings.TrimSpace(input.Assignee)
		req.For = &assignee
	}
	resp, err := b.backend.CreateTask(ctx, req)
	if err != nil {
		return Task{}, mapBoardError("", err)
	}
	return boardMessageToTask(resp.Task), nil
}

// Update modifies mutable task fields on the board.
//
// Title and Description updates edit the task's root message; Priority and
// DeferUntil updates write adapter labels; Assignee updates call assign; Status
// updates invoke the corresponding board task transition. An empty UpdateInput
// returns the current task without issuing any mutation.
func (b *Board) Update(ctx context.Context, id string, input UpdateInput) (Task, error) {
	if input.Title == nil && input.Description == nil && input.Status == nil &&
		input.Priority == nil && input.Assignee == nil && input.DeferUntil == nil && !input.ClearDefer {
		return b.Get(ctx, id)
	}

	if input.Title != nil || input.Description != nil {
		cur, err := b.Get(ctx, id)
		if err != nil {
			return Task{}, err
		}
		title := cur.Title
		if input.Title != nil {
			if strings.TrimSpace(*input.Title) == "" {
				return Task{}, fmt.Errorf("%w: title must not be empty", ErrInvalidConfig)
			}
			title = *input.Title
		}
		desc := cur.Description
		if input.Description != nil {
			desc = *input.Description
		}
		if err := b.backend.EditMessage(ctx, id, BoardEditRequest{
			Text: formatBoardTaskText(title, desc),
		}); err != nil {
			return Task{}, mapBoardError(id, err)
		}
	}

	var setLabels map[string]string
	var unsetLabels []string
	if input.Priority != nil {
		setLabels = map[string]string{boardPriorityLabelKey: formatPriority(*input.Priority)}
	}
	if input.ClearDefer {
		unsetLabels = append(unsetLabels, boardDeferLabelKey)
	} else if input.DeferUntil != nil {
		if setLabels == nil {
			setLabels = make(map[string]string, 1)
		}
		setLabels[boardDeferLabelKey] = input.DeferUntil.UTC().Format(time.RFC3339)
	}
	if len(setLabels) > 0 || len(unsetLabels) > 0 {
		if err := b.backend.UpdateLabels(ctx, id, BoardLabelRequest{
			Set:   setLabels,
			Unset: unsetLabels,
		}); err != nil {
			return Task{}, mapBoardError(id, err)
		}
	}

	if input.Assignee != nil {
		var target *string
		if trimmed := strings.TrimSpace(*input.Assignee); trimmed != "" {
			target = &trimmed
		}
		if _, err := b.backend.AssignTask(ctx, id, BoardAssignRequest{For: target}); err != nil {
			return Task{}, mapBoardError(id, err)
		}
	}

	if input.Status != nil {
		if err := b.transitionStatus(ctx, id, *input.Status); err != nil {
			return Task{}, err
		}
	}

	return b.Get(ctx, id)
}

func (b *Board) transitionStatus(ctx context.Context, id string, target Status) error {
	switch target {
	case StatusInProgress:
		_, err := b.Claim(ctx, id)
		return err
	case StatusClosed:
		return b.Close(ctx, id, CloseInput{})
	case StatusBlocked, StatusNeedsHuman:
		req := BoardBlockRequest{Reason: string(target)}
		if target == StatusNeedsHuman {
			req.Kind = "needs_input"
		}
		if claim, ok := b.getClaim(id); ok {
			epoch := claim.Epoch
			req.Epoch = &epoch
			req.Token = claim.Token
		}
		if _, err := b.backend.BlockTask(ctx, id, req); err != nil {
			return mapBoardError(id, err)
		}
		b.deleteClaim(id, 0)
		return nil
	case StatusOpen:
		cur, err := b.Get(ctx, id)
		if err != nil {
			return err
		}
		switch cur.State {
		case "blocked":
			_, err := b.backend.UnblockTask(ctx, id)
			return mapBoardError(id, err)
		case "failed":
			_, err := b.backend.ReopenTask(ctx, id)
			return mapBoardError(id, err)
		case "claimed":
			return b.Release(ctx, id)
		case "ready", "waiting":
			return nil
		default:
			return fmt.Errorf("%w: cannot reopen task %s from state %q", ErrUnsupported, id, cur.State)
		}
	default:
		return fmt.Errorf("%w: board adapter does not support status %q", ErrUnsupported, target)
	}
}

// Claim atomically claims a task via POST /tasks/:id/claim and caches the
// returned claim epoch and token for subsequent Heartbeat, Release, and Close calls.
func (b *Board) Claim(ctx context.Context, id string) (Task, error) {
	resp, err := b.backend.ClaimTask(ctx, id, BoardClaimRequest{Lease: b.leaseSeconds})
	if err != nil {
		if apiErr, ok := isBoardAPIError(err); ok && isBoardLostRaceCode(apiErr.Code) {
			return Task{}, b.lostRaceError(ctx, id)
		}
		return Task{}, mapBoardError(id, err)
	}
	b.setClaim(id, resp.Claim)
	return boardMessageToTask(resp.Task), nil
}

func (b *Board) lostRaceError(ctx context.Context, id string) error {
	owner := ""
	if cur, err := b.Get(ctx, id); err == nil {
		owner = cur.Assignee
	}
	return &LostRaceError{ID: id, Owner: owner}
}

// Release releases an active claim via POST /tasks/:id/release using the locally held claim token.
func (b *Board) Release(ctx context.Context, id string) error {
	claim, ok := b.getClaim(id)
	if !ok {
		if _, err := b.Get(ctx, id); err != nil {
			return err
		}
		return fmt.Errorf("%w: no active claim for task %s", ErrNotOwner, id)
	}
	_, err := b.backend.ReleaseTask(ctx, id, BoardReleaseRequest{
		Epoch: claim.Epoch,
		Token: claim.Token,
	})
	if err != nil {
		if apiErr, ok := isBoardAPIError(err); ok && (apiErr.Code == "claim_lost" || apiErr.Code == "task_not_owned") {
			b.deleteClaim(id, claim.Epoch)
			return fmt.Errorf("%w: %s", ErrNotOwner, apiErr.Message)
		}
		return mapBoardError(id, err)
	}
	b.deleteClaim(id, claim.Epoch)
	return nil
}

// Heartbeat renews the active claim lease via POST /tasks/:id/renew.
func (b *Board) Heartbeat(ctx context.Context, id string) error {
	claim, ok := b.getClaim(id)
	if !ok {
		return fmt.Errorf("%w: no active claim for task %s", ErrNotOwner, id)
	}
	resp, err := b.backend.RenewTask(ctx, id, BoardRenewRequest{
		Epoch: claim.Epoch,
		Token: claim.Token,
		Lease: b.leaseSeconds,
	})
	if err != nil {
		if apiErr, ok := isBoardAPIError(err); ok && (apiErr.Code == "claim_lost" || apiErr.Code == "task_not_owned") {
			b.deleteClaim(id, claim.Epoch)
			return fmt.Errorf("%w: %s", ErrNotOwner, apiErr.Message)
		}
		return mapBoardError(id, err)
	}
	b.updateClaimUntil(id, claim.Epoch, resp.Until)
	return nil
}

// Close completes or cancels a task.
//
// When this adapter holds an active claim, Close calls POST /tasks/:id/complete
// so dependent tasks waiting on this task become ready. When no local claim is
// held, Close acquires a temporary claim and completes it; waiting or blocked
// tasks (and claimed tasks when Force is true) fall back to POST /tasks/:id/cancel.
func (b *Board) Close(ctx context.Context, id string, input CloseInput) error {
	if input.IfAssignee != "" {
		cur, err := b.Get(ctx, id)
		if err != nil {
			return err
		}
		if cur.Assignee != input.IfAssignee {
			return fmt.Errorf("%w: assignee %q != %q", ErrLostRace, cur.Assignee, input.IfAssignee)
		}
	}

	if claim, ok := b.getClaim(id); ok {
		_, err := b.backend.CompleteTask(ctx, id, BoardCompleteRequest{
			Epoch:  claim.Epoch,
			Token:  claim.Token,
			Result: input.Reason,
		})
		if err == nil {
			b.deleteClaim(id, claim.Epoch)
			return nil
		}
		if apiErr, ok := isBoardAPIError(err); ok && apiErr.Code == "claim_lost" {
			b.deleteClaim(id, claim.Epoch)
			if !input.Force {
				return b.lostRaceError(ctx, id)
			}
			return b.cancelTask(ctx, id, input.Reason)
		}
		return mapBoardError(id, err)
	}

	claimResp, err := b.backend.ClaimTask(ctx, id, BoardClaimRequest{Lease: b.leaseSeconds})
	if err == nil {
		_, completeErr := b.backend.CompleteTask(ctx, id, BoardCompleteRequest{
			Epoch:  claimResp.Claim.Epoch,
			Token:  claimResp.Claim.Token,
			Result: input.Reason,
		})
		return mapBoardError(id, completeErr)
	}

	if apiErr, ok := isBoardAPIError(err); ok {
		switch apiErr.Code {
		case "task_finished":
			return nil
		case "task_waiting", "task_blocked":
			return b.cancelTask(ctx, id, input.Reason)
		case "task_claimed", "task_assigned":
			if input.Force {
				return b.cancelTask(ctx, id, input.Reason)
			}
			return b.lostRaceError(ctx, id)
		}
	}
	return mapBoardError(id, err)
}

func (b *Board) cancelTask(ctx context.Context, id, reason string) error {
	r := strings.TrimSpace(reason)
	if r == "" {
		r = "closed"
	}
	_, err := b.backend.CancelTask(ctx, id, BoardCancelRequest{Reason: r})
	return mapBoardError(id, err)
}

// AddDependency adds dependsOnID to the task's prerequisite set via POST /tasks/:id/needs.
func (b *Board) AddDependency(ctx context.Context, id, dependsOnID string) error {
	if strings.TrimSpace(dependsOnID) == "" {
		return fmt.Errorf("%w: dependency id is required", ErrInvalidConfig)
	}
	cur, err := b.Get(ctx, id)
	if err != nil {
		return err
	}
	needs := make([]string, 0, len(cur.BlockedBy)+1)
	for _, d := range cur.BlockedBy {
		needs = append(needs, d.ID)
	}
	if !slices.Contains(needs, dependsOnID) {
		needs = append(needs, dependsOnID)
	}
	_, err = b.backend.SetTaskNeeds(ctx, id, needs)
	return mapBoardError(id, err)
}

// RemoveDependency removes dependsOnID from the task's prerequisite set via POST /tasks/:id/needs.
func (b *Board) RemoveDependency(ctx context.Context, id, dependsOnID string) error {
	cur, err := b.Get(ctx, id)
	if err != nil {
		return err
	}
	needs := make([]string, 0, len(cur.BlockedBy))
	for _, d := range cur.BlockedBy {
		if d.ID != dependsOnID {
			needs = append(needs, d.ID)
		}
	}
	_, err = b.backend.SetTaskNeeds(ctx, id, needs)
	return mapBoardError(id, err)
}

// Dependencies returns the task's prerequisite task IDs from its task view.
func (b *Board) Dependencies(ctx context.Context, id string) ([]DependencyRef, error) {
	t, err := b.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return t.BlockedBy, nil
}

// AddLabel attaches a label to a task via POST /messages/:id/labels.
//
// Labels of the form "key=value" with a valid non-reserved board key are stored
// natively so @vercel/board label filters match them directly; bare tags are
// stored under a deterministic "label." key namespace.
func (b *Board) AddLabel(ctx context.Context, id, label string) error {
	k, v, err := encodeBoardLabel(label)
	if err != nil {
		return err
	}
	return mapBoardError(id, b.backend.UpdateLabels(ctx, id, BoardLabelRequest{
		Set: map[string]string{k: v},
	}))
}

// RemoveLabel detaches a label from a task via POST /messages/:id/labels.
func (b *Board) RemoveLabel(ctx context.Context, id, label string) error {
	k, _, err := encodeBoardLabel(label)
	if err != nil {
		return err
	}
	return mapBoardError(id, b.backend.UpdateLabels(ctx, id, BoardLabelRequest{
		Unset: []string{k},
	}))
}

// AddComment appends a reply to the task thread via POST /messages.
func (b *Board) AddComment(ctx context.Context, id, body string) error {
	if _, err := b.backend.PostReply(ctx, id, BoardReplyRequest{Text: body}); err != nil {
		return mapBoardError(id, err)
	}
	return nil
}

// Comments lists non-deleted replies on the task thread in chronological order.
func (b *Board) Comments(ctx context.Context, id string) ([]Comment, error) {
	var (
		out   []Comment
		seen  = make(map[string]struct{})
		after = id
	)
	for pageNum := 0; pageNum < maxBoardPages; pageNum++ {
		thread, err := b.backend.GetThread(ctx, id, BoardThreadQuery{
			After: after,
			Limit: boardPageLimit,
		})
		if err != nil {
			return nil, mapBoardError(id, err)
		}
		if thread.Message.Task == nil {
			return nil, fmt.Errorf("%w: message %s is not a task", ErrNotFound, id)
		}
		if len(thread.Replies) == 0 {
			break
		}
		lastID := ""
		for _, r := range thread.Replies {
			if r.ID != "" {
				lastID = r.ID
			}
			if r.Deleted {
				continue
			}
			if _, dup := seen[r.ID]; dup {
				continue
			}
			seen[r.ID] = struct{}{}
			out = append(out, Comment{
				ID:        r.ID,
				IssueID:   id,
				Author:    boardAuthorString(r),
				Body:      r.Text,
				CreatedAt: parseFlexibleTime(r.CreatedAt),
			})
		}
		if lastID == "" || lastID == after {
			break
		}
		after = lastID
	}
	return out, nil
}

// GetMetadata reads a metadata value stored under the "meta." label namespace.
func (b *Board) GetMetadata(ctx context.Context, id, key string) (string, error) {
	if _, err := encodeBoardMetadataKey(key); err != nil {
		return "", err
	}
	t, err := b.Get(ctx, id)
	if err != nil {
		return "", err
	}
	if t.Metadata == nil {
		return "", nil
	}
	return t.Metadata[key], nil
}

// SetMetadata writes a metadata key-value pair under the "meta." label namespace.
func (b *Board) SetMetadata(ctx context.Context, id, key, value string) error {
	labelKey, err := encodeBoardMetadataKey(key)
	if err != nil {
		return err
	}
	if !isValidBoardLabelValue(value) {
		return fmt.Errorf("%w: invalid board metadata value for key %q", ErrInvalidConfig, key)
	}
	return mapBoardError(id, b.backend.UpdateLabels(ctx, id, BoardLabelRequest{
		Set: map[string]string{labelKey: value},
	}))
}

func boardMessageToTask(msg BoardMessage) Task {
	title, desc := splitBoardTaskText(msg.Text)
	t := Task{
		ID:          msg.ID,
		Title:       title,
		Description: desc,
		CreatedAt:   parseFlexibleTime(msg.CreatedAt),
	}
	if msg.EditedAt != nil {
		t.UpdatedAt = parseFlexibleTime(*msg.EditedAt)
	} else {
		t.UpdatedAt = t.CreatedAt
	}
	if msg.Revision > 0 {
		t.Revision = strconv.Itoa(msg.Revision)
	}

	if msg.Task != nil {
		bt := msg.Task
		t.State = bt.State
		t.Status = mapBoardTaskState(bt)
		t.Owner = bt.Owner
		if t.Owner == "" {
			t.Owner = bt.By
		}
		if bt.Claim != nil && bt.Claim.Actor != "" {
			t.Assignee = bt.Claim.Actor
		} else if bt.For != nil && *bt.For != "" {
			t.Assignee = *bt.For
		}
		for _, depID := range bt.Needs {
			if depID = strings.TrimSpace(depID); depID != "" {
				t.BlockedBy = append(t.BlockedBy, DependencyRef{ID: depID, Type: "blocks"})
			}
		}
		if bt.Result != nil && *bt.Result != "" {
			t.CloseReason = *bt.Result
		} else if bt.Reason != nil && *bt.Reason != "" {
			t.CloseReason = *bt.Reason
		}
	}

	var labels []string
	var meta map[string]string
	for k, v := range msg.Labels {
		switch {
		case strings.HasPrefix(k, "board."):
			continue
		case k == boardPriorityLabelKey:
			if p, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
				t.Priority = p
			}
		case k == boardTypeLabelKey:
			t.Type = v
		case k == boardDeferLabelKey:
			t.DeferUntil = parseFlexibleTime(v)
		case strings.HasPrefix(k, boardMetaPrefix):
			if meta == nil {
				meta = make(map[string]string)
			}
			meta[strings.TrimPrefix(k, boardMetaPrefix)] = v
		case strings.HasPrefix(k, boardLabelPrefix):
			if trimmed := strings.TrimSpace(v); trimmed != "" {
				labels = append(labels, trimmed)
			}
		default:
			if v == "" {
				labels = append(labels, k)
			} else {
				labels = append(labels, k+"="+v)
			}
		}
	}
	if len(labels) > 0 {
		slices.Sort(labels)
		t.Labels = normalizeLabels(labels)
	}
	if len(meta) > 0 {
		t.Metadata = meta
	}
	return t
}

func mapBoardTaskState(bt *BoardTask) Status {
	switch bt.State {
	case "ready", "waiting":
		return StatusOpen
	case "claimed":
		return StatusInProgress
	case "blocked":
		if bt.Blocked != nil && bt.Blocked.Kind != nil && (*bt.Blocked.Kind == "needs_input" || *bt.Blocked.Kind == "needs_human") {
			return StatusNeedsHuman
		}
		return StatusBlocked
	case "completed", "failed", "canceled":
		return StatusClosed
	default:
		return normalizeStatus(bt.State)
	}
}

func boardAuthorString(msg BoardMessage) string {
	if msg.By != nil && msg.By.Actor != "" {
		return msg.By.Actor
	}
	if msg.Author != nil {
		if msg.Author.Handle != "" {
			return msg.Author.Handle
		}
		if msg.Author.Name != "" {
			return msg.Author.Name
		}
	}
	return ""
}

func formatBoardTaskText(title, description string) string {
	title = strings.TrimSpace(title)
	description = strings.TrimSpace(description)
	if description == "" {
		return title
	}
	return title + "\n\n" + description
}

func splitBoardTaskText(text string) (string, string) {
	normalized := strings.ReplaceAll(strings.TrimSpace(text), "\r\n", "\n")
	if normalized == "" {
		return "", ""
	}
	if idx := strings.Index(normalized, "\n\n"); idx != -1 {
		return strings.TrimSpace(normalized[:idx]), strings.TrimSpace(normalized[idx+2:])
	}
	if idx := strings.IndexByte(normalized, '\n'); idx != -1 {
		return strings.TrimSpace(normalized[:idx]), strings.TrimSpace(normalized[idx+1:])
	}
	return normalized, ""
}

func encodeCreateBoardLabels(input CreateInput) (map[string]string, error) {
	labels := make(map[string]string)
	for _, lbl := range input.Labels {
		lbl = strings.TrimSpace(lbl)
		if lbl == "" {
			continue
		}
		k, v, err := encodeBoardLabel(lbl)
		if err != nil {
			return nil, err
		}
		labels[k] = v
	}
	for k, v := range input.Metadata {
		labelKey, err := encodeBoardMetadataKey(k)
		if err != nil {
			return nil, err
		}
		if !isValidBoardLabelValue(v) {
			return nil, fmt.Errorf("%w: invalid board metadata value for key %q", ErrInvalidConfig, k)
		}
		labels[labelKey] = v
	}
	if input.Priority != nil {
		labels[boardPriorityLabelKey] = formatPriority(*input.Priority)
	}
	if trimmedType := strings.TrimSpace(input.Type); trimmedType != "" {
		if !isValidBoardLabelValue(trimmedType) {
			return nil, fmt.Errorf("%w: invalid board task type %q", ErrInvalidConfig, trimmedType)
		}
		labels[boardTypeLabelKey] = trimmedType
	}
	if len(labels) == 0 {
		return nil, nil
	}
	return labels, nil
}

func encodeBoardLabel(raw string) (string, string, error) {
	label := strings.TrimSpace(raw)
	if label == "" {
		return "", "", fmt.Errorf("%w: label must not be empty", ErrInvalidConfig)
	}
	if !isValidBoardLabelValue(label) {
		return "", "", fmt.Errorf("%w: invalid board label %q", ErrInvalidConfig, raw)
	}
	if k, v, hasEq := strings.Cut(label, "="); hasEq {
		if isValidBoardLabelKey(k) && !isReservedBoardAdapterKey(k) && isValidBoardLabelValue(v) {
			return k, v, nil
		}
	}
	slug, changed := sanitizeBoardLabelSlug(label)
	const maxSlugWithoutHash = 64 - len(boardLabelPrefix)
	if !changed && slug != "" && len(slug) <= maxSlugWithoutHash {
		return boardLabelPrefix + slug, label, nil
	}
	sum := sha256.Sum256([]byte(label))
	hashSuffix := hex.EncodeToString(sum[:4])
	maxSlug := 64 - len(boardLabelPrefix) - 1 - len(hashSuffix)
	if len(slug) > maxSlug {
		slug = slug[:maxSlug]
	}
	if slug == "" {
		slug = "tag"
	}
	return boardLabelPrefix + slug + "-" + hashSuffix, label, nil
}

func sanitizeBoardLabelSlug(s string) (string, bool) {
	var b strings.Builder
	b.Grow(len(s))
	changed := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '.' || c == '-':
			b.WriteByte(c)
		case c >= 'A' && c <= 'Z':
			b.WriteByte(c + ('a' - 'A'))
			changed = true
		default:
			b.WriteByte('-')
			changed = true
		}
	}
	out := b.String()
	if len(out) > 0 && !((out[0] >= 'a' && out[0] <= 'z') || (out[0] >= '0' && out[0] <= '9')) {
		out = "t" + out
		changed = true
	}
	return out, changed
}

func encodeBoardMetadataKey(key string) (string, error) {
	if strings.TrimSpace(key) == "" || key != strings.TrimSpace(key) {
		return "", fmt.Errorf("%w: invalid metadata key %q", ErrInvalidConfig, key)
	}
	full := boardMetaPrefix + key
	if !isValidBoardLabelKey(full) {
		return "", fmt.Errorf("%w: metadata key %q does not satisfy @vercel/board label key rules", ErrInvalidConfig, key)
	}
	return full, nil
}

func isReservedBoardAdapterKey(key string) bool {
	return strings.HasPrefix(key, "board.") ||
		strings.HasPrefix(key, boardLabelPrefix) ||
		strings.HasPrefix(key, boardMetaPrefix) ||
		key == boardPriorityLabelKey ||
		key == boardTypeLabelKey ||
		key == boardDeferLabelKey
}

func isValidBoardChannel(channel string) bool {
	if len(channel) == 0 || len(channel) > 2048 {
		return false
	}
	for _, seg := range strings.Split(channel, "/") {
		if len(seg) == 0 {
			return false
		}
		for i := 0; i < len(seg); i++ {
			c := seg[i]
			isAlphaNum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
			if i == 0 && !isAlphaNum {
				return false
			}
			if !isAlphaNum && c != '_' && c != '-' {
				return false
			}
		}
	}
	return true
}

func isValidBoardLabelKey(key string) bool {
	if len(key) == 0 || len(key) > 64 {
		return false
	}
	if key == "constructor" || key == "prototype" || strings.HasPrefix(key, "board.") {
		return false
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if i == 0 && !isAlphaNum {
			return false
		}
		if !isAlphaNum && c != '_' && c != '.' && c != '-' {
			return false
		}
	}
	return true
}

func isValidBoardLabelValue(value string) bool {
	if len(value) > 256 {
		return false
	}
	for i := 0; i < len(value); i++ {
		if value[i] < 0x20 || value[i] == 0x7f {
			return false
		}
	}
	return true
}

func isBoardLostRaceCode(code string) bool {
	switch code {
	case "task_claimed", "task_assigned", "task_waiting", "task_blocked", "task_finished", "claim_lost":
		return true
	default:
		return false
	}
}

func mapBoardError(id string, err error) error {
	if err == nil {
		return nil
	}
	apiErr, ok := isBoardAPIError(err)
	if !ok {
		return err
	}
	switch apiErr.Code {
	case "message_not_found", "not_a_task", "not_found":
		return fmt.Errorf("%w: %s", ErrNotFound, apiErr.Error())
	case "task_not_owned", "claim_lost":
		return fmt.Errorf("%w: %s", ErrNotOwner, apiErr.Error())
	case "task_claimed", "task_assigned", "task_waiting", "task_blocked", "task_finished":
		return &LostRaceError{ID: id}
	case "no_tasks", "not_supported":
		return fmt.Errorf("%w: %s", ErrUnsupported, apiErr.Error())
	}
	if apiErr.Status == http.StatusNotFound {
		return fmt.Errorf("%w: %s", ErrNotFound, apiErr.Error())
	}
	if apiErr.Status == http.StatusNotImplemented {
		return fmt.Errorf("%w: %s", ErrUnsupported, apiErr.Error())
	}
	return &AdapterError{Category: "board_api", Cause: apiErr}
}
