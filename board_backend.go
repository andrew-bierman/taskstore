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
	"strconv"
	"strings"
	"time"
)

// BoardBackend abstracts the @vercel/board (0.87.1) task and thread protocol.
//
// The built-in [BoardHTTPBackend] communicates with any @vercel/board HTTP API
// server (Vercel Board, Boardwalk / boardwalk-cf, board-beads, or a local
// @vercel/board server). Callers may also inject a custom BoardBackend
// implementation directly via [BoardConfig.Backend] or [NewBoardWithBackend].
//
// Implementations must be safe for concurrent use: [Board] may issue several
// calls at once, for example GetThread while hydrating comments for
// ListQuery.IncludeComments.
type BoardBackend interface {
	// Discovery queries GET / to confirm board reachability and metadata.
	Discovery(ctx context.Context) (BoardDiscovery, error)
	// Me queries GET /me to inspect the authenticated caller's actor and principal.
	Me(ctx context.Context) (BoardMe, error)
	// ListTasks queries GET /tasks for tasks matching query.
	ListTasks(ctx context.Context, query BoardTasksQuery) (BoardTasksPage, error)
	// GetThread queries GET /messages/:id for a task's root message and replies.
	GetThread(ctx context.Context, id string, query BoardThreadQuery) (BoardThread, error)
	// CreateTask creates a new task thread via POST /tasks.
	CreateTask(ctx context.Context, req BoardCreateTaskRequest) (BoardCreateTaskResponse, error)
	// EditMessage updates a message's text via POST /messages/:id/edit.
	EditMessage(ctx context.Context, id string, req BoardEditRequest) error
	// UpdateLabels sets or unsets message labels via POST /messages/:id/labels.
	UpdateLabels(ctx context.Context, id string, req BoardLabelRequest) error
	// PostReply appends a reply to a task thread via POST /messages.
	PostReply(ctx context.Context, id string, req BoardReplyRequest) (BoardMessage, error)
	// ClaimTask claims a specific task via POST /tasks/:id/claim.
	ClaimTask(ctx context.Context, id string, req BoardClaimRequest) (BoardClaimResponse, error)
	// RenewTask extends an active claim lease via POST /tasks/:id/renew.
	RenewTask(ctx context.Context, id string, req BoardRenewRequest) (BoardRenewResponse, error)
	// ReleaseTask releases an active claim via POST /tasks/:id/release.
	ReleaseTask(ctx context.Context, id string, req BoardReleaseRequest) (BoardMessage, error)
	// CompleteTask completes a claimed task via POST /tasks/:id/complete.
	CompleteTask(ctx context.Context, id string, req BoardCompleteRequest) (BoardMessage, error)
	// BlockTask holds a task for a person via POST /tasks/:id/block.
	BlockTask(ctx context.Context, id string, req BoardBlockRequest) (BoardMessage, error)
	// UnblockTask lifts a hold on a blocked task via POST /tasks/:id/unblock.
	UnblockTask(ctx context.Context, id string) (BoardMessage, error)
	// ReopenTask returns a failed task to ready via POST /tasks/:id/reopen.
	ReopenTask(ctx context.Context, id string) (BoardMessage, error)
	// AssignTask assigns a task to a specific actor or returns it to the pool via POST /tasks/:id/assign.
	AssignTask(ctx context.Context, id string, req BoardAssignRequest) (BoardMessage, error)
	// SetTaskNeeds replaces a task's prerequisite task IDs via POST /tasks/:id/needs.
	SetTaskNeeds(ctx context.Context, id string, needs []string) (BoardMessage, error)
	// CancelTask cancels a task via POST /tasks/:id/cancel.
	CancelTask(ctx context.Context, id string, req BoardCancelRequest) (BoardMessage, error)
}

// BoardDiscovery is the response from GET / on a @vercel/board server.
type BoardDiscovery struct {
	// Version is the board server protocol or package version string.
	Version string `json:"version"`
	// URL is the canonical mount URL advertised by the board.
	URL string `json:"url"`
	// Audience is the expected OIDC audience for this board.
	Audience string `json:"audience"`
	// Name is the optional human-readable board name.
	Name string `json:"name,omitempty"`
}

// BoardMe is the response from GET /me describing the authenticated caller.
type BoardMe struct {
	// Actor is the caller's full actor identifier (principal or principal+profile).
	Actor string `json:"actor"`
	// Principal is the authenticated principal identifier.
	Principal string `json:"principal"`
	// Kind classifies the principal (for example, "person", "agent", "deployment").
	Kind string `json:"kind"`
	// Handle is the caller's handle.
	Handle string `json:"handle"`
	// Name is the caller's display name.
	Name string `json:"name"`
	// Profile is the active profile name, or nil when acting as the principal itself.
	Profile *string `json:"profile,omitempty"`
}

// BoardTasksQuery selects tasks from GET /tasks.
type BoardTasksQuery struct {
	// Channel restricts listing to an exact channel or subtree prefix ending in "/".
	Channel string
	// State filters by task state ("open", "all", "ready", "waiting", "claimed", "blocked", "completed", "failed", "canceled").
	State string
	// Labels filters by repeated label=key or label=key=value query parameters.
	Labels []string
	// After paginates past a task ID or cursor from a prior page.
	After string
	// Limit bounds the page size (1 to 500; zero uses the server default).
	Limit int
}

// BoardTasksPage is a page of task summaries returned by GET /tasks.
type BoardTasksPage struct {
	// Tasks contains thread summaries for matching tasks, oldest first.
	Tasks []BoardThreadSummary `json:"tasks"`
	// Cursor is the board cursor reflecting this read.
	Cursor string `json:"cursor"`
}

// BoardThreadSummary summarizes a task thread in GET /tasks results.
type BoardThreadSummary struct {
	// Message is the thread's root message carrying the Task metadata.
	Message BoardMessage `json:"message"`
	// Replies is the count of non-deleted replies in the thread.
	Replies int `json:"replies"`
	// Last is the most recent reply message, if any.
	Last *BoardMessage `json:"last,omitempty"`
}

// BoardThreadQuery controls reply pagination on GET /messages/:id.
type BoardThreadQuery struct {
	// After returns replies strictly after this reply message ID.
	After string
	// Limit bounds the number of replies returned in one page.
	Limit int
}

// BoardThread is the thread view returned by GET /messages/:id.
type BoardThread struct {
	// Message is the thread root message.
	Message BoardMessage `json:"message"`
	// Replies contains replies in the thread.
	Replies []BoardMessage `json:"replies"`
	// Cursor is the board cursor reflecting this read.
	Cursor string `json:"cursor"`
}

// BoardBy identifies the authenticated principal and optional profile that wrote a message.
type BoardBy struct {
	// Actor is the full actor identifier (principal or principal+profile).
	Actor string `json:"actor"`
	// Principal is the authenticated principal identifier.
	Principal string `json:"principal"`
	// Profile is the optional profile name under Principal.
	Profile *string `json:"profile,omitempty"`
}

// BoardActor describes display details for a message author.
type BoardActor struct {
	// Kind classifies the actor (for example, "person", "agent", "deployment").
	Kind string `json:"kind"`
	// Handle is the actor's handle.
	Handle string `json:"handle"`
	// Name is the actor's display name.
	Name string `json:"name"`
}

// BoardTaskClaim describes who currently holds a task lease in a task view.
type BoardTaskClaim struct {
	// Actor is the actor identifier currently holding the lease.
	Actor string `json:"actor"`
	// Until is the RFC 3339 timestamp when the current lease expires.
	Until string `json:"until"`
}

// BoardTaskBlocked describes why a task is currently held in the blocked state.
type BoardTaskBlocked struct {
	// Kind is the optional hold category (for example, "needs_input", "awaiting_approval").
	Kind *string `json:"kind,omitempty"`
	// Reason explains why the task is blocked.
	Reason string `json:"reason"`
}

// BoardTask is the task state attached to a task thread's root message.
type BoardTask struct {
	// State is the @vercel/board task state ("waiting", "ready", "claimed", "blocked", "completed", "failed", "canceled").
	State string `json:"state"`
	// Owner is the principal that created the task.
	Owner string `json:"owner"`
	// By is the actor that created the task.
	By string `json:"by"`
	// For is the actor assigned to claim the task, or nil when open to any claimer.
	For *string `json:"for,omitempty"`
	// Needs lists prerequisite task IDs that must complete before this task becomes ready.
	Needs []string `json:"needs"`
	// Epoch increments each time the task is claimed.
	Epoch int `json:"epoch"`
	// Claim identifies the current active lease holder, or nil when unclaimed.
	Claim *BoardTaskClaim `json:"claim,omitempty"`
	// Blocked carries the block kind and reason when State is "blocked".
	Blocked *BoardTaskBlocked `json:"blocked,omitempty"`
	// Result carries the completion summary when State is "completed".
	Result *string `json:"result,omitempty"`
	// Reason carries the failure or cancellation explanation when State is "failed" or "canceled".
	Reason *string `json:"reason,omitempty"`
}

// BoardMessage represents a board message or task root returned by @vercel/board.
type BoardMessage struct {
	// ID is the opaque message/task identifier.
	ID string `json:"id"`
	// Channel is the channel path containing the message.
	Channel string `json:"channel"`
	// Text is the markdown body of the message.
	Text string `json:"text"`
	// Re is the thread root ID for replies, or nil for root messages.
	Re *string `json:"re,omitempty"`
	// Version monotonically increases on every mutation to the message.
	Version int `json:"version"`
	// Revision monotonically increases on text edits and deletion.
	Revision int `json:"revision"`
	// Labels maps board label keys to their string values.
	Labels map[string]string `json:"labels,omitempty"`
	// By identifies the authenticated actor that wrote the message.
	By *BoardBy `json:"by,omitempty"`
	// Author holds optional display information for the author.
	Author *BoardActor `json:"author,omitempty"`
	// CreatedAt is the RFC 3339 creation timestamp.
	CreatedAt string `json:"createdAt"`
	// EditedAt is the RFC 3339 timestamp of the last edit, if any.
	EditedAt *string `json:"editedAt,omitempty"`
	// Deleted reports whether the message has been deleted.
	Deleted bool `json:"deleted"`
	// Task holds task state when this root message is a task.
	Task *BoardTask `json:"task,omitempty"`
}

// BoardClaim holds the fencing credentials returned once when a claim succeeds.
type BoardClaim struct {
	// Epoch is the task claim epoch issued by the board.
	Epoch int `json:"epoch"`
	// Token is the opaque fencing secret required by renew, release, complete, and claimed block calls.
	Token string `json:"token"`
	// Until is the RFC 3339 timestamp when the lease expires.
	Until string `json:"until"`
}

// BoardCreateTaskRequest is the JSON payload for POST /tasks.
type BoardCreateTaskRequest struct {
	// Channel is the destination channel path for the new task thread.
	Channel string `json:"channel"`
	// Text is the root message body (title and optional description).
	Text string `json:"text"`
	// Labels sets initial key-value labels on the task root message.
	Labels map[string]string `json:"labels,omitempty"`
	// Needs lists initial prerequisite task IDs.
	Needs []string `json:"needs,omitempty"`
	// For optionally assigns the task to a specific actor.
	For *string `json:"for,omitempty"`
}

// BoardCreateTaskResponse is the response from POST /tasks.
type BoardCreateTaskResponse struct {
	// Task is the created root message with its initial Task state.
	Task BoardMessage `json:"task"`
	// Claim is populated when the task was created with claim=true.
	Claim *BoardClaim `json:"claim,omitempty"`
}

// BoardEditRequest is the JSON payload for POST /messages/:id/edit.
type BoardEditRequest struct {
	// Text is the replacement markdown text.
	Text string `json:"text"`
	// Revision optionally guards the edit against concurrent modifications.
	Revision *int `json:"revision,omitempty"`
}

// BoardLabelRequest is the JSON payload for POST /messages/:id/labels.
type BoardLabelRequest struct {
	// Set adds or updates label key-value pairs.
	Set map[string]string `json:"set,omitempty"`
	// Unset removes the listed label keys.
	Unset []string `json:"unset,omitempty"`
	// If optionally specifies compare-and-set preconditions on label values.
	If map[string]*string `json:"if,omitempty"`
}

// BoardReplyRequest is the JSON payload for posting a reply in a task thread.
type BoardReplyRequest struct {
	// Text is the markdown comment body.
	Text string `json:"text"`
}

// BoardClaimRequest is the JSON payload for POST /tasks/:id/claim.
type BoardClaimRequest struct {
	// Lease optionally requests a lease duration in seconds.
	Lease int `json:"lease,omitempty"`
	// Token optionally provides a caller-derived claim token.
	Token string `json:"token,omitempty"`
}

// BoardClaimResponse is the response from POST /tasks/:id/claim.
type BoardClaimResponse struct {
	// Task is the updated task root message after the claim.
	Task BoardMessage `json:"task"`
	// Claim holds the epoch, token, and lease expiration for the claim.
	Claim BoardClaim `json:"claim"`
}

// BoardRenewRequest is the JSON payload for POST /tasks/:id/renew.
type BoardRenewRequest struct {
	// Epoch is the active claim epoch.
	Epoch int `json:"epoch"`
	// Token is the active claim token.
	Token string `json:"token"`
	// Lease optionally requests a renewed lease duration in seconds.
	Lease int `json:"lease,omitempty"`
}

// BoardRenewResponse is the response from POST /tasks/:id/renew.
type BoardRenewResponse struct {
	// Task is the updated task root message.
	Task BoardMessage `json:"task"`
	// Until is the renewed RFC 3339 lease expiration timestamp.
	Until string `json:"until"`
}

// BoardReleaseRequest is the JSON payload for POST /tasks/:id/release.
type BoardReleaseRequest struct {
	// Epoch is the active claim epoch.
	Epoch int `json:"epoch"`
	// Token is the active claim token.
	Token string `json:"token"`
}

// BoardCompleteRequest is the JSON payload for POST /tasks/:id/complete.
type BoardCompleteRequest struct {
	// Epoch is the active claim epoch.
	Epoch int `json:"epoch"`
	// Token is the active claim token.
	Token string `json:"token"`
	// Result optionally records the task completion summary.
	Result string `json:"result,omitempty"`
}

// BoardBlockRequest is the JSON payload for POST /tasks/:id/block.
type BoardBlockRequest struct {
	// Reason explains why the task is being held.
	Reason string `json:"reason"`
	// Kind optionally categorizes the hold (for example, "needs_input").
	Kind string `json:"kind,omitempty"`
	// Epoch is the active claim epoch when blocking a claimed task.
	Epoch *int `json:"epoch,omitempty"`
	// Token is the active claim token when blocking a claimed task.
	Token string `json:"token,omitempty"`
}

// BoardAssignRequest is the JSON payload for POST /tasks/:id/assign.
type BoardAssignRequest struct {
	// For is the actor ID to assign the task to, or nil to return it to the pool.
	For *string `json:"for"`
}

// BoardCancelRequest is the JSON payload for POST /tasks/:id/cancel.
type BoardCancelRequest struct {
	// Reason explains why the task is being canceled.
	Reason string `json:"reason"`
}

// BoardAPIError represents a structured HTTP error returned by a @vercel/board server.
type BoardAPIError struct {
	// Status is the HTTP status code returned by the board server.
	Status int
	// Code is the machine-readable @vercel/board error code (for example, "task_claimed", "message_not_found").
	Code string
	// Message is the human-readable error message from the board server.
	Message string
	// Hint is an optional remediation hint returned by the board server.
	Hint string
	// RetryAfter is the delay parsed from the HTTP Retry-After response header
	// (RFC 9110 delta-seconds or HTTP-date), or zero when absent or invalid.
	RetryAfter time.Duration
}

// Error implements error.
func (e *BoardAPIError) Error() string {
	code := strings.TrimSpace(e.Code)
	msg := strings.TrimSpace(e.Message)
	switch {
	case code != "" && msg != "":
		return fmt.Sprintf("board http %d (%s): %s", e.Status, code, msg)
	case code != "":
		return fmt.Sprintf("board http %d (%s)", e.Status, code)
	case msg != "":
		return fmt.Sprintf("board http %d: %s", e.Status, msg)
	default:
		return fmt.Sprintf("board http %d", e.Status)
	}
}

// BoardHTTPConfig configures [BoardHTTPBackend] for HTTP communication with a @vercel/board server.
type BoardHTTPConfig struct {
	// URL is the base mount URL of the board HTTP API (e.g., "http://127.0.0.1:4100/api/board"
	// or "https://api.vercel.com/v1/messageboard/boards/General?teamId=team_abc").
	// Must use http or https without userinfo or fragments. Query parameters are
	// preserved on every request; parameters the adapter sets itself (channel,
	// state, label, after, limit) are rejected.
	URL string
	// Token is the Bearer token sent in the Authorization header.
	Token string
	// Profile is the optional x-board-profile header value (for example, "worker-1").
	Profile string
	// CFAccessClientID optionally sets the CF-Access-Client-Id header for Cloudflare Access.
	CFAccessClientID string
	// CFAccessClientSecret optionally sets the CF-Access-Client-Secret header for Cloudflare Access.
	CFAccessClientSecret string
	// Headers specifies optional extra static HTTP headers sent on every request.
	// Authorization and X-Board-Profile are rejected here and must be configured via Token and Profile.
	Headers map[string]string
	// Timeout bounds each HTTP request when > 0 (defaults to [DefaultTimeout]).
	Timeout time.Duration
	// MaxOutputBytes caps the bytes read from a board response body; values
	// <= 0 default to [DefaultMaxOutputBytes]. Exceeding the cap fails the call
	// with an error matching [ErrOutputLimit].
	MaxOutputBytes int
	// HTTPClient overrides the underlying *http.Client. When HTTPClient is nil or has
	// no CheckRedirect configured, redirects are disabled so credentials and proxy
	// headers cannot leak across redirect hops.
	HTTPClient *http.Client
}

// BoardHTTPBackend implements [BoardBackend] over the @vercel/board (0.87.1) HTTP API.
type BoardHTTPBackend struct {
	base           *url.URL
	baseQuery      url.Values
	token          string
	profile        string
	headers        map[string]string
	timeout        time.Duration
	maxOutputBytes int
	client         *http.Client
}

var _ BoardBackend = (*BoardHTTPBackend)(nil)

// boardReservedQueryKeys lists the query parameters the adapter sets per
// request; a base URL carrying any of them would silently collide.
var boardReservedQueryKeys = []string{"channel", "state", "label", "after", "limit"}

func disallowBoardRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

// isTrustedBoardRedirect reports whether a redirect the caller's client follows
// may carry the board's credentials. net/http applies the same host rule to
// Authorization, but forwards every other header, Cloudflare Access secrets
// included, to any host, and all of them from https to http.
func isTrustedBoardRedirect(from, to *url.URL) bool {
	if from.Scheme == "https" && to.Scheme != "https" {
		return false
	}
	fromHost, toHost := strings.ToLower(from.Hostname()), strings.ToLower(to.Hostname())
	return toHost == fromHost || strings.HasSuffix(toHost, "."+fromHost)
}

// NewBoardHTTPBackend validates cfg and constructs an HTTP [BoardBackend].
func NewBoardHTTPBackend(cfg BoardHTTPConfig) (*BoardHTTPBackend, error) {
	rawURL := strings.TrimSpace(cfg.URL)
	if rawURL == "" {
		return nil, fmt.Errorf("%w: board url is required (set Board.URL or BOARD_URL)", ErrInvalidConfig)
	}
	parsed, err := url.Parse(rawURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("%w: invalid board url (expected http or https URL with host)", ErrInvalidConfig)
	}
	if parsed.User != nil {
		return nil, fmt.Errorf("%w: board url must not include userinfo credentials", ErrInvalidConfig)
	}
	if parsed.Fragment != "" {
		return nil, fmt.Errorf("%w: board url must not include a fragment", ErrInvalidConfig)
	}
	baseQuery, err := url.ParseQuery(parsed.RawQuery)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid board url query parameters", ErrInvalidConfig)
	}
	for _, key := range boardReservedQueryKeys {
		if _, ok := baseQuery[key]; ok {
			return nil, fmt.Errorf("%w: board url query parameter %q is set by the adapter and must not be configured", ErrInvalidConfig, key)
		}
	}
	base := *parsed
	base.Path = strings.TrimRight(parsed.Path, "/")
	base.RawPath = strings.TrimRight(parsed.RawPath, "/")
	base.ForceQuery = false

	cfID := strings.TrimSpace(cfg.CFAccessClientID)
	cfSecret := strings.TrimSpace(cfg.CFAccessClientSecret)
	if (cfID == "") != (cfSecret == "") {
		return nil, fmt.Errorf("%w: both CF-Access-Client-Id and CF-Access-Client-Secret must be set together", ErrInvalidConfig)
	}

	profile := strings.TrimSpace(cfg.Profile)
	if profile != "" && !isValidBoardProfile(profile) {
		return nil, fmt.Errorf("%w: invalid board profile %q", ErrInvalidConfig, profile)
	}

	hdrs := make(map[string]string, len(cfg.Headers)+2)
	for k, v := range cfg.Headers {
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}
		canon := http.CanonicalHeaderKey(k)
		if canon == "Authorization" || canon == "X-Board-Profile" {
			return nil, fmt.Errorf("%w: configure %s via Board.Token / Config.Actor rather than Board.Headers", ErrInvalidConfig, canon)
		}
		hdrs[canon] = v
	}
	if cfID != "" {
		hdrs[http.CanonicalHeaderKey("CF-Access-Client-Id")] = cfID
		hdrs[http.CanonicalHeaderKey("CF-Access-Client-Secret")] = cfSecret
	}

	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	maxOutput := cfg.MaxOutputBytes
	if maxOutput <= 0 {
		maxOutput = DefaultMaxOutputBytes
	}
	var client *http.Client
	if cfg.HTTPClient == nil {
		client = &http.Client{CheckRedirect: disallowBoardRedirect}
	} else {
		cp := *cfg.HTTPClient
		if follow := cp.CheckRedirect; follow == nil {
			cp.CheckRedirect = disallowBoardRedirect
		} else {
			cp.CheckRedirect = func(req *http.Request, via []*http.Request) error {
				if len(via) > 0 && !isTrustedBoardRedirect(via[0].URL, req.URL) {
					req.Header.Del("Authorization")
					req.Header.Del("X-Board-Profile")
					for k := range hdrs {
						req.Header.Del(k)
					}
				}
				return follow(req, via)
			}
		}
		client = &cp
	}

	return &BoardHTTPBackend{
		base:           &base,
		baseQuery:      baseQuery,
		token:          strings.TrimSpace(cfg.Token),
		profile:        profile,
		headers:        hdrs,
		timeout:        timeout,
		maxOutputBytes: maxOutput,
		client:         client,
	}, nil
}

// requestURL merges the parsed base URL with a route path and per-request query
// parameters. The base path and query are preserved on every request, and route
// paths keep their existing percent-encoding (IDs are url.PathEscape'd by the
// callers).
func (b *BoardHTTPBackend) requestURL(path string, query url.Values) (string, error) {
	route, err := url.Parse(path)
	if err != nil {
		return "", fmt.Errorf("%w: invalid board request path", ErrInvalidConfig)
	}
	u := *b.base
	u.Path = b.base.Path + route.Path
	if escaped := b.base.EscapedPath() + route.EscapedPath(); escaped != u.Path {
		u.RawPath = escaped
	} else {
		u.RawPath = ""
	}

	merged := make(url.Values, len(b.baseQuery)+len(query))
	for k, vals := range b.baseQuery {
		merged[k] = append([]string(nil), vals...)
	}
	if route.RawQuery != "" {
		routeQuery, err := url.ParseQuery(route.RawQuery)
		if err != nil {
			return "", fmt.Errorf("%w: invalid board request query", ErrInvalidConfig)
		}
		for k, vals := range routeQuery {
			merged[k] = append(merged[k], vals...)
		}
	}
	for k, vals := range query {
		merged[k] = append([]string(nil), vals...)
	}
	u.RawQuery = merged.Encode()
	return u.String(), nil
}

// isValidBoardProfile checks @vercel/board's x-board-profile name rules:
// up to 128 characters, slash-separated segments where the first segment starts
// with a letter followed by letters/digits/hyphens, subsequent segments may
// start with a digit and include underscores, and every segment ends with a
// letter or digit.
func isValidBoardProfile(profile string) bool {
	if len(profile) == 0 || len(profile) > 128 {
		return false
	}
	parts := strings.Split(profile, "/")
	for idx, seg := range parts {
		if len(seg) == 0 {
			return false
		}
		for i := 0; i < len(seg); i++ {
			c := seg[i]
			isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
			isDigit := c >= '0' && c <= '9'
			if i == 0 {
				if idx == 0 && !isLetter {
					return false
				}
				if idx > 0 && !isLetter && !isDigit {
					return false
				}
				continue
			}
			if i == len(seg)-1 {
				if !isLetter && !isDigit {
					return false
				}
				continue
			}
			if idx == 0 {
				if !isLetter && !isDigit && c != '-' {
					return false
				}
			} else {
				if !isLetter && !isDigit && c != '-' && c != '_' {
					return false
				}
			}
		}
	}
	return true
}

func validateBoardPathID(id string) error {
	if id == "" || id == "." || id == ".." {
		return fmt.Errorf("%w: invalid board task id %q", ErrInvalidConfig, id)
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if c < 0x20 || c == 0x7f || c == '/' || c == '\\' || c == '?' || c == '#' {
			return fmt.Errorf("%w: invalid board task id %q", ErrInvalidConfig, id)
		}
	}
	return nil
}

func (b *BoardHTTPBackend) doJSON(ctx context.Context, method, path string, query url.Values, auth bool, reqBody any, respOut any) error {
	runCtx := ctx
	var cancel context.CancelFunc
	if b.timeout > 0 {
		runCtx, cancel = context.WithTimeout(ctx, b.timeout)
		defer cancel()
	}

	var bodyReader io.Reader
	if reqBody != nil {
		data, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("encode board %s %s request: %w", method, path, err)
		}
		bodyReader = bytes.NewReader(data)
	}

	reqURL, err := b.requestURL(path, query)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(runCtx, method, reqURL, bodyReader)
	if err != nil {
		return &AdapterError{Category: "board_api", Cause: err}
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range b.headers {
		req.Header.Set(k, v)
	}
	if auth && b.token != "" {
		req.Header.Set("Authorization", "Bearer "+b.token)
	}
	if auth && b.profile != "" {
		req.Header.Set("x-board-profile", b.profile)
	}

	resp, err := b.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return &AdapterError{Category: "board_api", Cause: ctx.Err()}
		}
		if runCtx.Err() != nil {
			return &AdapterError{Category: "board_api", Cause: runCtx.Err()}
		}
		// *url.Error prints the whole URL, whose query may carry a secret.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return &AdapterError{Category: "board_api", Cause: fmt.Errorf("board %s %s: %w", method, path, err)}
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, readLimit(int64(b.maxOutputBytes))))
	if err != nil {
		return &AdapterError{Category: "board_api", Cause: fmt.Errorf("read board response: %w", err)}
	}
	if len(raw) > b.maxOutputBytes {
		return &AdapterError{Category: "board_api", Cause: fmt.Errorf("%w: board response exceeds %d bytes", ErrOutputLimit, b.maxOutputBytes)}
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		retryAfter := parseBoardRetryAfter(resp.Header.Get("Retry-After"), time.Now())
		if resp.StatusCode >= 300 && resp.StatusCode < 400 {
			return &BoardAPIError{
				Status:     resp.StatusCode,
				Code:       "unexpected_redirect",
				Message:    fmt.Sprintf("unexpected redirect from %s %s (check board URL and authentication)", method, path),
				RetryAfter: retryAfter,
			}
		}
		err := decodeBoardAPIError(resp.StatusCode, raw)
		if apiErr, ok := err.(*BoardAPIError); ok {
			apiErr.RetryAfter = retryAfter
		}
		return err
	}

	if respOut == nil {
		return nil
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return &AdapterError{
			Category: "board_api",
			Cause:    fmt.Errorf("empty board %s %s response (http %d)", method, path, resp.StatusCode),
		}
	}
	if err := json.Unmarshal(raw, respOut); err != nil {
		return &AdapterError{Category: "board_api", Cause: fmt.Errorf("decode board %s %s response: %w", method, path, err)}
	}
	return nil
}

// errBoardIncomplete reports a 2xx response without the object it must carry,
// so that a bare {} never passes for a finished call.
func errBoardIncomplete(method, path, missing string) error {
	return &AdapterError{Category: "board_api", Cause: fmt.Errorf("board %s %s response has no %s", method, path, missing)}
}

// parseBoardRetryAfter parses an RFC 9110 Retry-After value: either
// delay-seconds (non-negative decimal digits) or an HTTP-date. Past, invalid,
// and out-of-range values yield zero.
func parseBoardRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	isDigits := true
	for i := 0; i < len(value); i++ {
		if value[i] < '0' || value[i] > '9' {
			isDigits = false
			break
		}
	}
	if isDigits {
		seconds, err := strconv.ParseInt(value, 10, 64)
		const maxSeconds = int64((1<<63 - 1) / int64(time.Second))
		if err != nil || seconds < 0 || seconds > maxSeconds {
			return 0
		}
		return time.Duration(seconds) * time.Second
	}
	when, err := http.ParseTime(value)
	if err != nil {
		return 0
	}
	if delay := when.Sub(now); delay > 0 {
		return delay
	}
	return 0
}

func decodeBoardAPIError(status int, raw []byte) error {
	var env struct {
		Error *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
			Hint    string `json:"hint"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &env); err == nil && env.Error != nil && (env.Error.Code != "" || env.Error.Message != "") {
		return &BoardAPIError{
			Status:  status,
			Code:    env.Error.Code,
			Message: env.Error.Message,
			Hint:    env.Error.Hint,
		}
	}
	snippet := strings.TrimSpace(string(raw))
	if len(snippet) > 256 {
		// Cut on a rune boundary: a split character would leave the message
		// invalid UTF-8.
		snippet = strings.ToValidUTF8(snippet[:256], "") + "..."
	}
	if snippet == "" {
		snippet = http.StatusText(status)
	}
	return &BoardAPIError{
		Status:  status,
		Message: snippet,
	}
}

func (b *BoardHTTPBackend) postTaskAction(ctx context.Context, id, verb string, reqBody any) (BoardMessage, error) {
	if err := validateBoardPathID(id); err != nil {
		return BoardMessage{}, err
	}
	var out struct {
		Task BoardMessage `json:"task"`
	}
	if err := b.doJSON(ctx, http.MethodPost, "/tasks/"+url.PathEscape(id)+"/"+verb, nil, true, reqBody, &out); err != nil {
		return BoardMessage{}, err
	}
	if out.Task.ID == "" {
		return BoardMessage{}, errBoardIncomplete(http.MethodPost, "/tasks/:id/"+verb, "task")
	}
	return out.Task, nil
}

// Discovery queries GET / on the board server.
func (b *BoardHTTPBackend) Discovery(ctx context.Context) (BoardDiscovery, error) {
	var out BoardDiscovery
	if err := b.doJSON(ctx, http.MethodGet, "/", nil, false, nil, &out); err != nil {
		return BoardDiscovery{}, err
	}
	return out, nil
}

// Me queries GET /me on the board server.
func (b *BoardHTTPBackend) Me(ctx context.Context) (BoardMe, error) {
	var out BoardMe
	if err := b.doJSON(ctx, http.MethodGet, "/me", nil, true, nil, &out); err != nil {
		return BoardMe{}, err
	}
	return out, nil
}

// ListTasks queries GET /tasks on the board server.
func (b *BoardHTTPBackend) ListTasks(ctx context.Context, query BoardTasksQuery) (BoardTasksPage, error) {
	q := url.Values{}
	if query.Channel != "" {
		q.Set("channel", query.Channel)
	}
	if query.State != "" {
		q.Set("state", query.State)
	}
	for _, lbl := range query.Labels {
		if lbl != "" {
			q.Add("label", lbl)
		}
	}
	if query.After != "" {
		q.Set("after", query.After)
	}
	if query.Limit > 0 {
		q.Set("limit", strconv.Itoa(query.Limit))
	}
	var raw struct {
		Tasks  json.RawMessage `json:"tasks"`
		Cursor string          `json:"cursor"`
	}
	if err := b.doJSON(ctx, http.MethodGet, "/tasks", q, true, nil, &raw); err != nil {
		return BoardTasksPage{}, err
	}
	if raw.Tasks == nil {
		return BoardTasksPage{}, errBoardIncomplete(http.MethodGet, "/tasks", "tasks")
	}
	out := BoardTasksPage{Cursor: raw.Cursor}
	if err := json.Unmarshal(raw.Tasks, &out.Tasks); err != nil {
		return BoardTasksPage{}, &AdapterError{Category: "board_api", Cause: fmt.Errorf("decode board GET /tasks response: %w", err)}
	}
	return out, nil
}

// GetThread queries GET /messages/:id on the board server.
func (b *BoardHTTPBackend) GetThread(ctx context.Context, id string, query BoardThreadQuery) (BoardThread, error) {
	if err := validateBoardPathID(id); err != nil {
		return BoardThread{}, err
	}
	q := url.Values{}
	if query.After != "" {
		q.Set("after", query.After)
	}
	if query.Limit > 0 {
		q.Set("limit", strconv.Itoa(query.Limit))
	}
	var out BoardThread
	if err := b.doJSON(ctx, http.MethodGet, "/messages/"+url.PathEscape(id), q, true, nil, &out); err != nil {
		return BoardThread{}, err
	}
	if out.Message.ID == "" {
		return BoardThread{}, errBoardIncomplete(http.MethodGet, "/messages/:id", "message")
	}
	return out, nil
}

// CreateTask creates a task thread via POST /tasks.
func (b *BoardHTTPBackend) CreateTask(ctx context.Context, req BoardCreateTaskRequest) (BoardCreateTaskResponse, error) {
	var out BoardCreateTaskResponse
	if err := b.doJSON(ctx, http.MethodPost, "/tasks", nil, true, req, &out); err != nil {
		return BoardCreateTaskResponse{}, err
	}
	if out.Task.ID == "" {
		return BoardCreateTaskResponse{}, errBoardIncomplete(http.MethodPost, "/tasks", "task")
	}
	return out, nil
}

// EditMessage updates a message's text via POST /messages/:id/edit.
func (b *BoardHTTPBackend) EditMessage(ctx context.Context, id string, req BoardEditRequest) error {
	if err := validateBoardPathID(id); err != nil {
		return err
	}
	var out struct {
		OK bool `json:"ok"`
	}
	if err := b.doJSON(ctx, http.MethodPost, "/messages/"+url.PathEscape(id)+"/edit", nil, true, req, &out); err != nil {
		return err
	}
	if !out.OK {
		return &AdapterError{Category: "board_api", Cause: fmt.Errorf("board edit %s returned ok=false", id)}
	}
	return nil
}

// UpdateLabels sets or unsets message labels via POST /messages/:id/labels.
func (b *BoardHTTPBackend) UpdateLabels(ctx context.Context, id string, req BoardLabelRequest) error {
	if err := validateBoardPathID(id); err != nil {
		return err
	}
	var out struct {
		OK bool `json:"ok"`
	}
	if err := b.doJSON(ctx, http.MethodPost, "/messages/"+url.PathEscape(id)+"/labels", nil, true, req, &out); err != nil {
		return err
	}
	if !out.OK {
		return &AdapterError{Category: "board_api", Cause: fmt.Errorf("board labels %s returned ok=false", id)}
	}
	return nil
}

// PostReply posts a reply in a task thread via POST /messages.
func (b *BoardHTTPBackend) PostReply(ctx context.Context, id string, req BoardReplyRequest) (BoardMessage, error) {
	if err := validateBoardPathID(id); err != nil {
		return BoardMessage{}, err
	}
	payload := struct {
		Re   string `json:"re"`
		Text string `json:"text"`
	}{
		Re:   id,
		Text: req.Text,
	}
	var out struct {
		Message BoardMessage `json:"message"`
	}
	if err := b.doJSON(ctx, http.MethodPost, "/messages", nil, true, payload, &out); err != nil {
		return BoardMessage{}, err
	}
	if out.Message.ID == "" {
		return BoardMessage{}, errBoardIncomplete(http.MethodPost, "/messages", "message")
	}
	return out.Message, nil
}

// ClaimTask claims a task via POST /tasks/:id/claim.
func (b *BoardHTTPBackend) ClaimTask(ctx context.Context, id string, req BoardClaimRequest) (BoardClaimResponse, error) {
	if err := validateBoardPathID(id); err != nil {
		return BoardClaimResponse{}, err
	}
	var out BoardClaimResponse
	if err := b.doJSON(ctx, http.MethodPost, "/tasks/"+url.PathEscape(id)+"/claim", nil, true, req, &out); err != nil {
		return BoardClaimResponse{}, err
	}
	if out.Task.ID == "" || out.Claim.Epoch <= 0 {
		return BoardClaimResponse{}, errBoardIncomplete(http.MethodPost, "/tasks/:id/claim", "claim")
	}
	return out, nil
}

// RenewTask extends a task lease via POST /tasks/:id/renew.
func (b *BoardHTTPBackend) RenewTask(ctx context.Context, id string, req BoardRenewRequest) (BoardRenewResponse, error) {
	if err := validateBoardPathID(id); err != nil {
		return BoardRenewResponse{}, err
	}
	var out BoardRenewResponse
	if err := b.doJSON(ctx, http.MethodPost, "/tasks/"+url.PathEscape(id)+"/renew", nil, true, req, &out); err != nil {
		return BoardRenewResponse{}, err
	}
	if out.Until == "" {
		return BoardRenewResponse{}, errBoardIncomplete(http.MethodPost, "/tasks/:id/renew", "until")
	}
	return out, nil
}

// ReleaseTask releases a task claim via POST /tasks/:id/release.
func (b *BoardHTTPBackend) ReleaseTask(ctx context.Context, id string, req BoardReleaseRequest) (BoardMessage, error) {
	return b.postTaskAction(ctx, id, "release", req)
}

// CompleteTask completes a claimed task via POST /tasks/:id/complete.
func (b *BoardHTTPBackend) CompleteTask(ctx context.Context, id string, req BoardCompleteRequest) (BoardMessage, error) {
	return b.postTaskAction(ctx, id, "complete", req)
}

// BlockTask blocks a task via POST /tasks/:id/block.
func (b *BoardHTTPBackend) BlockTask(ctx context.Context, id string, req BoardBlockRequest) (BoardMessage, error) {
	return b.postTaskAction(ctx, id, "block", req)
}

// UnblockTask unblocks a task via POST /tasks/:id/unblock.
func (b *BoardHTTPBackend) UnblockTask(ctx context.Context, id string) (BoardMessage, error) {
	return b.postTaskAction(ctx, id, "unblock", struct{}{})
}

// ReopenTask reopens a failed task via POST /tasks/:id/reopen.
func (b *BoardHTTPBackend) ReopenTask(ctx context.Context, id string) (BoardMessage, error) {
	return b.postTaskAction(ctx, id, "reopen", struct{}{})
}

// AssignTask assigns a task to an actor (or returns it to the pool when For is nil) via POST /tasks/:id/assign.
func (b *BoardHTTPBackend) AssignTask(ctx context.Context, id string, req BoardAssignRequest) (BoardMessage, error) {
	return b.postTaskAction(ctx, id, "assign", req)
}

// SetTaskNeeds replaces a task's prerequisite IDs via POST /tasks/:id/needs.
func (b *BoardHTTPBackend) SetTaskNeeds(ctx context.Context, id string, needs []string) (BoardMessage, error) {
	if needs == nil {
		needs = []string{}
	}
	return b.postTaskAction(ctx, id, "needs", struct {
		Needs []string `json:"needs"`
	}{Needs: needs})
}

// CancelTask cancels a task via POST /tasks/:id/cancel.
func (b *BoardHTTPBackend) CancelTask(ctx context.Context, id string, req BoardCancelRequest) (BoardMessage, error) {
	return b.postTaskAction(ctx, id, "cancel", req)
}

func isBoardAPIError(err error) (*BoardAPIError, bool) {
	var apiErr *BoardAPIError
	if errors.As(err, &apiErr) {
		return apiErr, true
	}
	return nil, false
}
