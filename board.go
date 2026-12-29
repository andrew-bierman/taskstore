package taskstore

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

const (
	defaultBoardChannel = "tasks"
	boardPageLimit      = 500
	maxBoardPages       = 1000
	minBoardLease       = 30 * time.Second
	maxBoardLease       = 3600 * time.Second
	// boardLabelPrefix and boardMetaPrefix are the default label-key namespaces
	// for bare task tags and task metadata. BoardConfig.LabelPrefix and
	// BoardConfig.MetadataPrefix override them.
	boardLabelPrefix      = "label."
	boardMetaPrefix       = "meta."
	boardPriorityLabelKey = "taskstore.priority"
	boardTypeLabelKey     = "taskstore.type"
	boardDeferLabelKey    = "taskstore.defer_until"
	// boardReservedAdapterPrefix is the namespace reserved for the adapter's own
	// taskstore.* label keys; a configured prefix must never start with it.
	boardReservedAdapterPrefix = "taskstore."
	// maxBoardLabelKeyLen mirrors the @vercel/board label-key length limit
	// enforced by isValidBoardLabelKey.
	maxBoardLabelKeyLen = 64
	// boardLabelHashSuffixLen is the length of the hex digest suffix appended to
	// a sanitized label slug when the plain slug would not round-trip.
	boardLabelHashSuffixLen = 8
	// boardLabelFallbackSlug replaces an empty sanitized slug.
	boardLabelFallbackSlug = "tag"
	// maxBoardLabelPrefixLen is the longest configured label or metadata prefix
	// that still leaves room for the encoder's worst-case key
	// (prefix + boardLabelFallbackSlug + "-" + boardLabelHashSuffixLen).
	maxBoardLabelPrefixLen = maxBoardLabelKeyLen - len(boardLabelFallbackSlug) - 1 - boardLabelHashSuffixLen

	// defaultBoardName is the hosted Vercel Board name used when hosted mode is
	// selected without an explicit name. A team may have several boards; the
	// default one is named "General" (names match case-insensitively).
	defaultBoardName = "General"
	// defaultBoardAPI is the hosted Vercel API origin.
	defaultBoardAPI = "https://api.vercel.com"
	// hostedBoardPath is the hosted board mount path prefix; the board name or
	// ID is appended as a single URL-escaped path segment.
	hostedBoardPath = "/v1/messageboard/boards/"
	// maxBoardNameLen bounds a hosted board name.
	maxBoardNameLen = 64
)

// BoardConfig configures the @vercel/board (Boardwalk / Vercel Board / board-beads) adapter.
type BoardConfig struct {
	// URL is the base mount URL of the board HTTP API (for example,
	// "http://127.0.0.1:4100/api/board" or "https://board.example.com/api/board").
	// Query parameters on the base URL (for example the hosted "?teamId=…"
	// scope) are preserved on every request. When empty in HTTP mode, NewBoard
	// falls back to the BOARD_URL environment variable and then to the hosted
	// Vercel Board mount when Name or Team is configured.
	URL string `yaml:"url,omitempty" json:"url,omitempty"`
	// Token is the Bearer credential sent in the Authorization header.
	// When empty in HTTP mode, NewBoard falls back to the BOARD_TOKEN and then
	// the VERCEL_AUTH_TOKEN environment variables (never VERCEL_TOKEN).
	Token string `yaml:"token,omitempty" json:"token,omitempty"`
	// Name is the hosted Vercel Board name (or board ID) used to build the
	// hosted mount URL when no explicit URL is configured. It defaults to
	// "General" in hosted mode. Names match case-insensitively; a value
	// starting with "brd_" is read by the API as a board ID and is passed
	// through unchanged. Hosted mode is only selected when Name or Team (or
	// BOARD_NAME / BOARD_TEAM / VERCEL_ORG_ID) is configured.
	Name string `yaml:"name,omitempty" json:"name,omitempty"`
	// Team scopes hosted board requests to a Vercel team: a team ID ("team_…")
	// is sent as ?teamId=, any other value (a slug) is sent as ?slug=.
	Team string `yaml:"team,omitempty" json:"team,omitempty"`
	// API is the hosted API origin used to build the hosted mount URL
	// (defaults to "https://api.vercel.com").
	API string `yaml:"api,omitempty" json:"api,omitempty"`
	// Channel is the default board channel path for creating and listing tasks
	// (defaults to "tasks"). Segments must match [a-z0-9][a-z0-9_-]* joined by "/".
	Channel string `yaml:"channel,omitempty" json:"channel,omitempty"`
	// LabelPrefix overrides the label-key namespace bare task tags are stored
	// under (defaults to "label."). MetadataPrefix overrides the namespace task
	// metadata keys are stored under (defaults to "meta."). Configure them when
	// a deployment already uses the default namespaces for its own labels.
	//
	// Both prefixes must differ, must be at most maxBoardLabelPrefixLen (52)
	// characters so prefix+slug still fits the 64-character board label-key
	// limit, must satisfy the @vercel/board label-key rules, and must not be
	// whitespace-only, contain whitespace, control characters, or "=", or start
	// with the reserved "taskstore." namespace. Labels in namespaces the adapter
	// does not own are left untouched and surface as plain board labels.
	LabelPrefix string `yaml:"label_prefix,omitempty" json:"label_prefix,omitempty"`
	// MetadataPrefix overrides the label-key namespace task metadata is stored
	// under (defaults to "meta."); see LabelPrefix for the validation rules.
	MetadataPrefix string `yaml:"metadata_prefix,omitempty" json:"metadata_prefix,omitempty"`
	// Lease is the requested claim lease duration, rounded to whole seconds.
	// Zero defers to the board server's default; non-zero values must be between 30s and 1h.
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
	// ClaimStore optionally persists the {epoch, token} claim credentials
	// outside this process so Heartbeat, Release, and Close work across
	// processes and Board instances sharing the same board. When nil (the
	// default), claims are kept in this process's memory only.
	ClaimStore BoardClaimStore `yaml:"-" json:"-"`
}

// BoardClaimStore persists the {epoch, token} fencing credentials a claim
// returns so a lease can be renewed, released, or completed from any process or
// [Board] instance that shares the store.
//
// Implementations must be safe for concurrent use, including across processes.
// The highest Epoch wins: a SetClaim carrying a lower epoch than the stored
// claim must not replace it, and DeleteClaim must only remove a claim whose
// epoch still matches. Every method receives the caller's context and may
// return an error, which the adapter propagates to the caller.
type BoardClaimStore interface {
	// GetClaim returns the claim stored for taskID and whether one is stored.
	GetClaim(ctx context.Context, taskID string) (BoardClaim, bool, error)
	// SetClaim stores claim for taskID without ever replacing a stored claim
	// that carries a higher epoch.
	SetClaim(ctx context.Context, taskID string, claim BoardClaim) error
	// DeleteClaim removes the claim stored for taskID when its epoch matches.
	DeleteClaim(ctx context.Context, taskID string, epoch int) error
}

// memoryBoardClaimStore is the default in-process [BoardClaimStore] used when
// BoardConfig.ClaimStore is nil.
type memoryBoardClaimStore struct {
	mu     sync.Mutex
	claims map[string]BoardClaim
}

func (m *memoryBoardClaimStore) GetClaim(_ context.Context, taskID string) (BoardClaim, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.claims[taskID]
	return c, ok, nil
}

func (m *memoryBoardClaimStore) SetClaim(_ context.Context, taskID string, claim BoardClaim) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur, ok := m.claims[taskID]; ok && claim.Epoch < cur.Epoch {
		return nil
	}
	if m.claims == nil {
		m.claims = make(map[string]BoardClaim)
	}
	m.claims[taskID] = claim
	return nil
}

func (m *memoryBoardClaimStore) DeleteClaim(_ context.Context, taskID string, epoch int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur, ok := m.claims[taskID]; ok && cur.Epoch == epoch {
		delete(m.claims, taskID)
	}
	return nil
}

// Board implements [TaskStore] against a @vercel/board (0.87.1) backend,
// supporting both HTTP mode (Vercel Board, Boardwalk / boardwalk-cf, board-beads,
// or local @vercel/board servers) and direct [BoardBackend] injection.
type Board struct {
	backend      BoardBackend
	channel      string
	leaseSeconds int
	readOnly     bool
	claimStore   BoardClaimStore
	namespaces   boardNamespaces

	mu        sync.Mutex
	principal string
	// pendingClaims holds the token of a claim whose outcome is unknown,
	// by task ID. See claimTask.
	pendingClaims map[string]string

	// claimMu keeps a renewed expiry from being written back over a claim that
	// was removed after refreshClaimUntil read it.
	claimMu sync.Mutex
}

var _ TaskStore = (*Board)(nil)

// NewBoard validates cfg and constructs a [Board] adapter.
//
// If cfg.Board.Backend is non-nil, the adapter uses it directly without
// constructing an HTTP client. Otherwise it configures a [BoardHTTPBackend]
// from cfg.Board with environment fallbacks for BOARD_URL, BOARD_TOKEN,
// VERCEL_AUTH_TOKEN, CF_ACCESS_CLIENT_ID, and CF_ACCESS_CLIENT_SECRET.
//
// The base URL resolves in order: Board.URL, then BOARD_URL, then the hosted
// Vercel Board mount (Board.API + /v1/messageboard/boards/<name> plus a
// ?teamId= or ?slug= team scope). The hosted mount is only used when the
// caller opted in by configuring Board.Name or Board.Team (or the BOARD_NAME,
// BOARD_TEAM, or VERCEL_ORG_ID environment variables); otherwise a missing URL
// still fails with [ErrInvalidConfig].
func NewBoard(cfg Config) (*Board, error) {
	resolved := ResolveConfig(cfg)
	env, err := newEnvPolicy(resolved)
	if err != nil {
		return nil, err
	}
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
	leaseSeconds := 0
	if bc.Lease > 0 {
		if bc.Lease < minBoardLease || bc.Lease > maxBoardLease {
			return nil, fmt.Errorf("%w: board lease %v must be between %v and %v", ErrInvalidConfig, bc.Lease, minBoardLease, maxBoardLease)
		}
		leaseSeconds = int(bc.Lease / time.Second)
	}
	if err := validateBoardHostedConfig(bc); err != nil {
		return nil, err
	}
	namespaces, err := resolveBoardNamespaces(bc)
	if err != nil {
		return nil, err
	}

	backend := bc.Backend
	if backend == nil {
		boardURL, err := resolveBoardURL(bc, env)
		if err != nil {
			return nil, err
		}
		httpBackend, err := NewBoardHTTPBackend(BoardHTTPConfig{
			URL:                  boardURL,
			Token:                firstNonEmpty(bc.Token, env.getenv("BOARD_TOKEN"), env.getenv("VERCEL_AUTH_TOKEN")),
			Profile:              resolved.Actor,
			CFAccessClientID:     firstNonEmpty(bc.CFAccessClientID, env.getenv("CF_ACCESS_CLIENT_ID")),
			CFAccessClientSecret: firstNonEmpty(bc.CFAccessClientSecret, env.getenv("CF_ACCESS_CLIENT_SECRET")),
			Headers:              bc.Headers,
			Timeout:              resolved.Timeout,
			MaxOutputBytes:       resolved.MaxOutputBytes,
			HTTPClient:           bc.HTTPClient,
		})
		if err != nil {
			return nil, err
		}
		backend = httpBackend
	}

	claimStore := bc.ClaimStore
	if claimStore == nil {
		claimStore = &memoryBoardClaimStore{claims: make(map[string]BoardClaim)}
	}

	return &Board{
		backend:      backend,
		channel:      channel,
		leaseSeconds: leaseSeconds,
		readOnly:     resolved.ReadOnly,
		claimStore:   claimStore,
		namespaces:   namespaces,
	}, nil
}

// validateBoardHostedConfig validates the explicitly configured hosted board
// fields, including when an explicit board URL makes them unused.
func validateBoardHostedConfig(bc BoardConfig) error {
	if bc.Name != "" {
		if err := validateBoardName(bc.Name); err != nil {
			return err
		}
	}
	if bc.Team != "" {
		if err := validateBoardTeam(bc.Team); err != nil {
			return err
		}
	}
	if strings.TrimSpace(bc.API) != "" {
		if _, err := parseBoardAPIOrigin(bc.API); err != nil {
			return err
		}
	}
	return nil
}

// boardNamespaces holds the label-key namespaces the adapter stores bare task
// tags and task metadata under.
type boardNamespaces struct {
	label string
	meta  string
}

// defaultBoardNamespaces returns the namespaces used when neither prefix is
// configured.
func defaultBoardNamespaces() boardNamespaces {
	return boardNamespaces{label: boardLabelPrefix, meta: boardMetaPrefix}
}

// withDefaults fills in the default namespaces for a zero value so a Board
// built without NewBoard still encodes and decodes the documented defaults.
func (n boardNamespaces) withDefaults() boardNamespaces {
	defaults := defaultBoardNamespaces()
	if n.label == "" {
		n.label = defaults.label
	}
	if n.meta == "" {
		n.meta = defaults.meta
	}
	return n
}

// resolveBoardNamespaces validates the configured label namespaces and returns
// the namespaces every encode and decode site must use.
func resolveBoardNamespaces(bc BoardConfig) (boardNamespaces, error) {
	defaults := defaultBoardNamespaces()
	label, err := resolveBoardPrefix("label", bc.LabelPrefix, defaults.label)
	if err != nil {
		return boardNamespaces{}, err
	}
	meta, err := resolveBoardPrefix("metadata", bc.MetadataPrefix, defaults.meta)
	if err != nil {
		return boardNamespaces{}, err
	}
	if label == meta {
		return boardNamespaces{}, fmt.Errorf("%w: board label prefix and metadata prefix must differ (both %q)", ErrInvalidConfig, label)
	}
	return boardNamespaces{label: label, meta: meta}, nil
}

// resolveBoardPrefix validates one configured namespace prefix and falls back to
// the default when the field is empty. An explicitly empty prefix means "use
// the default", so only whitespace-only values are rejected.
func resolveBoardPrefix(kind, configured, fallback string) (string, error) {
	if configured == "" {
		return fallback, nil
	}
	if strings.TrimSpace(configured) == "" {
		return "", fmt.Errorf("%w: board %s prefix must not be whitespace-only", ErrInvalidConfig, kind)
	}
	for _, r := range configured {
		if unicode.IsSpace(r) || unicode.IsControl(r) || r == '=' {
			return "", fmt.Errorf("%w: board %s prefix must not contain whitespace, control characters, or %q", ErrInvalidConfig, kind, "=")
		}
	}
	if strings.HasPrefix(configured, boardReservedAdapterPrefix) {
		return "", fmt.Errorf("%w: board %s prefix must not start with the reserved %q namespace", ErrInvalidConfig, kind, boardReservedAdapterPrefix)
	}
	if !isValidBoardLabelKey(configured) {
		return "", fmt.Errorf("%w: board %s prefix %q does not satisfy @vercel/board label key rules", ErrInvalidConfig, kind, configured)
	}
	if len(configured) > maxBoardLabelPrefixLen {
		return "", fmt.Errorf("%w: board %s prefix must be at most %d characters so prefix+slug still fits the %d-character label key limit",
			ErrInvalidConfig, kind, maxBoardLabelPrefixLen, maxBoardLabelKeyLen)
	}
	return configured, nil
}

// ns returns the namespaces this adapter encodes and decodes with.
func (b *Board) ns() boardNamespaces {
	return b.namespaces.withDefaults()
}

// validateBoardName enforces the hosted board name rules: 1-64 characters, no
// "/" path separators, and never "." or ".." (which the API reads as path
// steps). Names starting with "brd_" are board IDs and pass through unchanged.
func validateBoardName(name string) error {
	if name == "" || utf8.RuneCountInString(name) > maxBoardNameLen {
		return fmt.Errorf("%w: board name must be 1-%d characters", ErrInvalidConfig, maxBoardNameLen)
	}
	if strings.Contains(name, "/") {
		return fmt.Errorf("%w: board name must not contain %q", ErrInvalidConfig, "/")
	}
	if name == "." || name == ".." {
		return fmt.Errorf("%w: board name must not be %q (the API reads it as a path step)", ErrInvalidConfig, name)
	}
	return nil
}

// validateBoardTeam enforces the hosted team selector rules: non-empty and free
// of whitespace, control characters, "/", "?", and "#".
func validateBoardTeam(team string) error {
	if team == "" {
		return fmt.Errorf("%w: board team must not be empty", ErrInvalidConfig)
	}
	for _, r := range team {
		if unicode.IsSpace(r) || unicode.IsControl(r) || r == '/' || r == '?' || r == '#' {
			return fmt.Errorf("%w: board team must not contain whitespace, control characters, '/', '?', or '#'", ErrInvalidConfig)
		}
	}
	return nil
}

// parseBoardAPIOrigin validates a hosted API origin, defaulting to
// https://api.vercel.com when api is empty.
func parseBoardAPIOrigin(api string) (*url.URL, error) {
	origin := strings.TrimSpace(api)
	if origin == "" {
		origin = defaultBoardAPI
	}
	parsed, err := url.Parse(origin)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("%w: invalid board api origin (expected http or https URL with host)", ErrInvalidConfig)
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, fmt.Errorf("%w: board api origin must not include userinfo, query parameters, or fragments", ErrInvalidConfig)
	}
	return parsed, nil
}

// resolveBoardURL resolves the board base URL: explicit Board.URL, then
// BOARD_URL, then the hosted Vercel Board mount when the caller opted in by
// configuring Name or Team (or BOARD_NAME / BOARD_TEAM / VERCEL_ORG_ID). It
// returns "" when nothing is configured, leaving [NewBoardHTTPBackend] to
// report the missing-URL error.
func resolveBoardURL(bc BoardConfig, env envPolicy) (string, error) {
	if explicit := strings.TrimSpace(bc.URL); explicit != "" {
		return explicit, nil
	}
	if fromEnv := strings.TrimSpace(env.getenv("BOARD_URL")); fromEnv != "" {
		return fromEnv, nil
	}

	name, team := bc.Name, bc.Team
	optedIn := name != "" || team != ""

	if name == "" {
		if envName := env.getenv("BOARD_NAME"); envName != "" {
			if err := validateBoardName(envName); err != nil {
				return "", err
			}
			name = envName
			optedIn = true
		}
	}
	if team == "" {
		for _, key := range []string{"BOARD_TEAM", "VERCEL_ORG_ID"} {
			envTeam := env.getenv(key)
			if envTeam == "" {
				continue
			}
			if err := validateBoardTeam(envTeam); err != nil {
				return "", err
			}
			team = envTeam
			optedIn = true
			break
		}
	}
	if !optedIn {
		return "", nil
	}
	if name == "" {
		name = defaultBoardName
	}
	return hostedBoardURL(bc.API, name, team)
}

// hostedBoardURL builds the hosted Vercel Board mount URL from the API origin,
// the URL-escaped board name or ID, and the optional team scope query parameter.
func hostedBoardURL(api, name, team string) (string, error) {
	origin, err := parseBoardAPIOrigin(api)
	if err != nil {
		return "", err
	}
	u := *origin
	u.Path = strings.TrimRight(origin.Path, "/") + hostedBoardPath + name
	escaped := strings.TrimRight(origin.EscapedPath(), "/") + hostedBoardPath + url.PathEscape(name)
	if escaped == u.Path {
		u.RawPath = ""
	} else {
		u.RawPath = escaped
	}
	if team != "" {
		q := url.Values{}
		if strings.HasPrefix(team, "team_") {
			q.Set("teamId", team)
		} else {
			q.Set("slug", team)
		}
		u.RawQuery = q.Encode()
	}
	return u.String(), nil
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

// loadClaim reads the claim stored for id through the configured claim store.
func (b *Board) loadClaim(ctx context.Context, id string) (BoardClaim, bool, error) {
	claim, ok, err := b.claimStore.GetClaim(ctx, id)
	if err != nil {
		return BoardClaim{}, false, fmt.Errorf("read board claim for task %s: %w", id, err)
	}
	return claim, ok, nil
}

// storeClaim writes claim for id through the configured claim store, never
// replacing a stored claim that carries a higher epoch.
func (b *Board) storeClaim(ctx context.Context, id string, claim BoardClaim) error {
	cur, ok, err := b.loadClaim(ctx, id)
	if err != nil {
		return err
	}
	if ok && claim.Epoch < cur.Epoch {
		return nil
	}
	if err := b.claimStore.SetClaim(ctx, id, claim); err != nil {
		return fmt.Errorf("store board claim for task %s: %w", id, err)
	}
	return nil
}

// removeClaim deletes the claim stored for id when its epoch still matches.
func (b *Board) removeClaim(ctx context.Context, id string, epoch int) error {
	b.claimMu.Lock()
	defer b.claimMu.Unlock()
	return b.deleteClaim(ctx, id, epoch)
}

// deleteClaim deletes the claim under claimMu.
func (b *Board) deleteClaim(ctx context.Context, id string, epoch int) error {
	if err := b.claimStore.DeleteClaim(ctx, id, epoch); err != nil {
		return fmt.Errorf("delete board claim for task %s: %w", id, err)
	}
	return nil
}

// refreshClaimUntil records a renewed lease expiration, leaving the stored
// claim untouched when it is missing, carries another epoch, or already
// expires later than until.
func (b *Board) refreshClaimUntil(ctx context.Context, id string, epoch int, until string) error {
	b.claimMu.Lock()
	defer b.claimMu.Unlock()
	cur, ok, err := b.loadClaim(ctx, id)
	if err != nil {
		return err
	}
	if !ok || cur.Epoch != epoch {
		return nil
	}
	if curT, newT := parseFlexibleTime(cur.Until), parseFlexibleTime(until); curT != nil && newT != nil && newT.Before(*curT) {
		return nil
	}
	cur.Until = until
	if err := b.claimStore.SetClaim(ctx, id, cur); err != nil {
		return fmt.Errorf("store board claim for task %s: %w", id, err)
	}
	return nil
}

// evictStaleClaim deletes the claim stored for id when its lease already
// expired at now. The expired read and delete are one critical section so a
// concurrent renewal cannot be deleted based on the old expiry.
func (b *Board) evictStaleClaim(ctx context.Context, id string, now time.Time) error {
	b.claimMu.Lock()
	defer b.claimMu.Unlock()
	cur, ok, err := b.loadClaim(ctx, id)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	if until := parseFlexibleTime(cur.Until); until != nil && !until.After(now) {
		return b.deleteClaim(ctx, id, cur.Epoch)
	}
	return nil
}

// errBoardNoPrincipal marks a board whose GET /me response carries no
// principal, meaning the deployment has no principal+profile actor concept.
var errBoardNoPrincipal = errors.New("board /me response did not include principal")

func (b *Board) callerPrincipal(ctx context.Context) (string, error) {
	b.mu.Lock()
	cached := b.principal
	b.mu.Unlock()
	if cached != "" {
		return cached, nil
	}
	me, err := b.backend.Me(ctx)
	if err != nil {
		return "", mapBoardError("", err)
	}
	p := strings.TrimSpace(me.Principal)
	if p == "" {
		return "", fmt.Errorf("%w: %w", ErrInvalidConfig, errBoardNoPrincipal)
	}
	b.mu.Lock()
	b.principal = p
	b.mu.Unlock()
	return p, nil
}

// qualifyAssignee converts a bare profile name (e.g., "worker-1") into
// "<principal>+<lowercase-profile>" as required by @vercel/board's task `for`
// and `assign` APIs, while preserving already-qualified actor IDs containing ":".
// On a board that reports no principal there is nothing to qualify against, so
// the validated raw assignee passes through unchanged.
func (b *Board) qualifyAssignee(ctx context.Context, raw string) (string, error) {
	assignee := strings.TrimSpace(raw)
	if assignee == "" {
		return "", nil
	}
	if strings.Contains(assignee, ":") {
		return assignee, nil
	}
	if !isValidBoardProfile(assignee) {
		return "", fmt.Errorf("%w: invalid board assignee %q", ErrInvalidConfig, raw)
	}
	principal, err := b.callerPrincipal(ctx)
	if err != nil {
		if errors.Is(err, errBoardNoPrincipal) {
			return assignee, nil
		}
		return "", err
	}
	return principal + "+" + strings.ToLower(assignee), nil
}

func (b *Board) matchesAssignee(ctx context.Context, current, expected string) (bool, error) {
	expected = strings.TrimSpace(expected)
	if current == expected {
		return true, nil
	}
	if current == "" || expected == "" || strings.Contains(expected, ":") || !isValidBoardProfile(expected) {
		return false, nil
	}
	principal, profile, ok := strings.Cut(current, "+")
	if !ok || profile == "" || !strings.EqualFold(profile, expected) {
		return false, nil
	}
	callerPrincipal, err := b.callerPrincipal(ctx)
	if err != nil {
		if errors.Is(err, errBoardNoPrincipal) {
			// Without a principal the caller's own profile cannot be proven,
			// so a bare profile never matches.
			return false, nil
		}
		return false, err
	}
	return principal == callerPrincipal, nil
}

// handleClaimError reports whether err means the claim was lost, the error
// from removing the stale local claim (nil when it was removed), and the
// mapped error for the caller.
func (b *Board) handleClaimError(ctx context.Context, id string, epoch int, err error) (lost bool, cleanupErr error, mapped error) {
	apiErr, ok := isBoardAPIError(err)
	if !ok {
		return false, nil, mapBoardError(id, err)
	}
	if apiErr.Code == "claim_lost" || apiErr.Code == "task_not_owned" {
		delErr := b.removeClaim(ctx, id, epoch)
		mapped = fmt.Errorf("%w: %s", ErrNotOwner, apiErr.Error())
		if delErr != nil {
			mapped = fmt.Errorf("%w (%w)", mapped, delErr)
		}
		return true, delErr, mapped
	}
	return false, nil, mapBoardError(id, err)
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
// When query.IncludeComments is true, tasks with non-zero thread replies are
// hydrated via Comments(id) (Capabilities.BulkComments is false).
func (b *Board) List(ctx context.Context, query ListQuery) ([]Task, error) {
	state := "open"
	if query.includesClosed() {
		state = "all"
	}
	tasks, repliesByID, err := b.listByState(ctx, state)
	if err != nil {
		return nil, err
	}
	filtered := filterTasks(tasks, query)
	if query.IncludeComments {
		if err := b.hydrateComments(ctx, filtered, repliesByID); err != nil {
			return nil, err
		}
	}
	return filtered, nil
}

// Ready returns unblocked, unclaimed, non-deferred open tasks (board state "ready") matching query.
func (b *Board) Ready(ctx context.Context, query ListQuery) ([]Task, error) {
	tasks, repliesByID, err := b.listByState(ctx, "ready")
	if err != nil {
		return nil, err
	}
	ready := make([]Task, 0, len(tasks))
	for _, t := range tasks {
		if t.Status == StatusDeferred {
			continue
		}
		ready = append(ready, t)
	}
	filtered := filterTasks(ready, query)
	if query.IncludeComments {
		if err := b.hydrateComments(ctx, filtered, repliesByID); err != nil {
			return nil, err
		}
	}
	return filtered, nil
}

func (b *Board) hydrateComments(ctx context.Context, tasks []Task, repliesByID map[string]int) error {
	for i := range tasks {
		if repliesByID[tasks[i].ID] == 0 {
			continue
		}
		comments, err := b.Comments(ctx, tasks[i].ID)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				continue
			}
			return err
		}
		tasks[i].Comments = comments
	}
	return nil
}

func (b *Board) listByState(ctx context.Context, state string) ([]Task, map[string]int, error) {
	var (
		out         []Task
		seen        = make(map[string]struct{})
		repliesByID = make(map[string]int)
		after       string
		now         = time.Now().UTC()
	)
	ns := b.ns()
	for pageNum := 0; pageNum < maxBoardPages; pageNum++ {
		page, err := b.backend.ListTasks(ctx, BoardTasksQuery{
			Channel: b.channel,
			State:   state,
			After:   after,
			Limit:   boardPageLimit,
		})
		if err != nil {
			return nil, nil, mapBoardError("", err)
		}
		if len(page.Tasks) == 0 {
			return out, repliesByID, nil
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
			repliesByID[msg.ID] = summary.Replies
			out = append(out, ns.messageToTaskAt(msg, now))
		}
		if lastID == "" || lastID == after {
			return out, repliesByID, nil
		}
		after = lastID
	}
	return nil, nil, &AdapterError{
		Category: "board_api",
		Cause:    fmt.Errorf("board list exceeded maximum page count (%d)", maxBoardPages),
	}
}

// Get retrieves a single task by ID via GET /messages/:id.
func (b *Board) Get(ctx context.Context, id string) (Task, error) {
	msg, err := b.taskMessage(ctx, id)
	if err != nil {
		return Task{}, err
	}
	return b.ns().messageToTask(msg), nil
}

// taskMessage fetches the root message of task id. The board's label and reply
// routes accept any message, so writes through them check here first.
func (b *Board) taskMessage(ctx context.Context, id string) (BoardMessage, error) {
	thread, err := b.backend.GetThread(ctx, id, BoardThreadQuery{Limit: 1})
	if err != nil {
		return BoardMessage{}, mapBoardError(id, err)
	}
	if thread.Message.Task == nil || thread.Message.Deleted || thread.Message.ID != id {
		return BoardMessage{}, fmt.Errorf("%w: message %s is not a task", ErrNotFound, id)
	}
	return thread.Message, nil
}

// Create creates a new task thread in the configured board channel via POST /tasks.
func (b *Board) Create(ctx context.Context, input CreateInput) (Task, error) {
	if b.readOnly {
		return Task{}, fmt.Errorf("%w: Create", ErrReadOnly)
	}
	if strings.TrimSpace(input.Title) == "" {
		return Task{}, fmt.Errorf("%w: title is required", ErrInvalidConfig)
	}
	labels, err := b.ns().encodeCreateLabels(input)
	if err != nil {
		return Task{}, err
	}
	req := BoardCreateTaskRequest{
		Channel: b.channel,
		Text:    formatBoardTaskText(input.Title, input.Description),
		Labels:  labels,
	}
	if strings.TrimSpace(input.Assignee) != "" {
		qualified, err := b.qualifyAssignee(ctx, input.Assignee)
		if err != nil {
			return Task{}, err
		}
		req.For = &qualified
	}
	resp, err := b.backend.CreateTask(ctx, req)
	if err != nil {
		return Task{}, mapBoardError("", err)
	}
	return b.ns().messageToTask(resp.Task), nil
}

// Update modifies mutable task fields on the board.
//
// Title and Description updates edit the task's root message using optimistic
// revision checking; Priority and DeferUntil updates write adapter labels;
// Assignee updates call assign; Status updates invoke the corresponding board
// task transition. An empty UpdateInput returns the current task without
// issuing any mutation.
func (b *Board) Update(ctx context.Context, id string, input UpdateInput) (Task, error) {
	if b.readOnly {
		return Task{}, fmt.Errorf("%w: Update", ErrReadOnly)
	}
	if input.Title == nil && input.Description == nil && input.Status == nil &&
		input.Priority == nil && input.Assignee == nil && input.DeferUntil == nil && !input.ClearDefer {
		return b.Get(ctx, id)
	}

	// Validate inputs before issuing any partial mutations.
	if input.Title != nil && strings.TrimSpace(*input.Title) == "" {
		return Task{}, fmt.Errorf("%w: title must not be empty", ErrInvalidConfig)
	}
	if input.Status != nil {
		if err := validateBoardTargetStatus(*input.Status); err != nil {
			return Task{}, err
		}
	}
	var qualifiedAssignee *string
	if input.Assignee != nil && strings.TrimSpace(*input.Assignee) != "" {
		q, err := b.qualifyAssignee(ctx, *input.Assignee)
		if err != nil {
			return Task{}, err
		}
		qualifiedAssignee = &q
	}

	cur, err := b.Get(ctx, id)
	if err != nil {
		return Task{}, err
	}
	if input.Title != nil || input.Description != nil {
		title := cur.Title
		if input.Title != nil {
			title = *input.Title
		}
		desc := cur.Description
		if input.Description != nil {
			desc = *input.Description
		}
		editReq := BoardEditRequest{Text: formatBoardTaskText(title, desc)}
		if cur.Revision != "" {
			if rev, convErr := strconv.Atoi(cur.Revision); convErr == nil && rev > 0 {
				editReq.Revision = &rev
			}
		}
		if err := b.backend.EditMessage(ctx, id, editReq); err != nil {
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
		if _, err := b.backend.AssignTask(ctx, id, BoardAssignRequest{For: qualifiedAssignee}); err != nil {
			return Task{}, mapBoardError(id, err)
		}
	}

	if input.Status != nil {
		if err := b.transitionStatus(ctx, id, *input.Status); err != nil {
			return Task{}, err
		}
	}

	updated, err := b.Get(ctx, id)
	if err != nil {
		return Task{}, err
	}
	// A task still deferred was not opened, unless this call deferred it.
	if input.Status != nil && *input.Status == StatusOpen && input.DeferUntil == nil && updated.Status == StatusDeferred {
		if err := b.backend.UpdateLabels(ctx, id, BoardLabelRequest{Unset: []string{boardDeferLabelKey}}); err != nil {
			return Task{}, mapBoardError(id, err)
		}
		return b.Get(ctx, id)
	}
	return updated, nil
}

func validateBoardTargetStatus(target Status) error {
	switch target {
	case StatusOpen, StatusInProgress, StatusBlocked, StatusNeedsHuman, StatusClosed:
		return nil
	default:
		return fmt.Errorf("%w: board adapter does not support status %q", ErrUnsupported, target)
	}
}

// transitionStatus applies a board task transition for target.
//
// Reopening a task whose board state is "claimed" while its lease already
// expired evicts the stale local claim and fails with an error matching
// [ErrLostRace]: the board still shows the task as claimed, so reporting
// success would hide the lost lease from the caller.
func (b *Board) transitionStatus(ctx context.Context, id string, target Status) error {
	switch target {
	case StatusInProgress:
		// The board refuses a second claim even from the holder, so a claim
		// held here is renewed instead.
		_, held, err := b.loadClaim(ctx, id)
		if err != nil {
			return err
		}
		if held {
			if err := b.Heartbeat(ctx, id); !errors.Is(err, ErrNotOwner) {
				return err
			}
		}
		_, err = b.Claim(ctx, id)
		return err
	case StatusClosed:
		return b.Close(ctx, id, CloseInput{})
	case StatusBlocked, StatusNeedsHuman:
		req := BoardBlockRequest{Reason: string(target)}
		if target == StatusNeedsHuman {
			req.Kind = "needs_input"
		}
		claim, hasClaim, err := b.loadClaim(ctx, id)
		if err != nil {
			return err
		}
		cur, err := b.Get(ctx, id)
		if err != nil {
			return err
		}
		if cur.State == "blocked" {
			// The board will not block a blocked task again, not even to
			// change the kind, and blocking ended any claim held here.
			if hasClaim {
				if err := b.removeClaim(ctx, id, claim.Epoch); err != nil {
					return err
				}
				hasClaim = false
			}
			if cur.Status == target {
				return nil
			}
			if _, err := b.backend.UnblockTask(ctx, id); err != nil {
				return mapBoardError(id, err)
			}
		}
		if hasClaim {
			epoch := claim.Epoch
			req.Epoch = &epoch
			req.Token = claim.Token
		}
		if _, err := b.backend.BlockTask(ctx, id, req); err != nil {
			if hasClaim {
				_, _, mapped := b.handleClaimError(ctx, id, claim.Epoch, err)
				return mapped
			}
			return mapBoardError(id, err)
		}
		if hasClaim {
			if err := b.removeClaim(ctx, id, claim.Epoch); err != nil {
				return err
			}
		}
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
			if cur.Status != StatusInProgress {
				// The server-side lease already expired, so no backend call
				// can reopen the task. Evict the stale local claim and report
				// the lost lease instead of silently succeeding.
				if err := b.evictStaleClaim(ctx, id, time.Now().UTC()); err != nil {
					return err
				}
				return fmt.Errorf("%w: task %s still has an expired lease on the board and was not reopened", ErrLostRace, id)
			}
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
	if b.readOnly {
		return Task{}, fmt.Errorf("%w: Claim", ErrReadOnly)
	}
	resp, err := b.claimTask(ctx, id)
	if err != nil {
		if apiErr, ok := isBoardAPIError(err); ok && isBoardLostRaceCode(apiErr.Code) {
			return Task{}, b.lostRaceError(ctx, id)
		}
		return Task{}, mapBoardError(id, err)
	}
	if err := b.storeClaim(ctx, id, resp.Claim); err != nil {
		// Nothing could release the claim without its token, so give it back.
		relCtx, cancel := boardCleanupContext(ctx)
		defer cancel()
		_, _ = b.backend.ReleaseTask(relCtx, id, BoardReleaseRequest{Epoch: resp.Claim.Epoch, Token: resp.Claim.Token})
		return Task{}, err
	}
	return b.ns().messageToTask(resp.Task), nil
}

// boardCleanupContext outlives a canceled ctx for a short follow-up call.
func boardCleanupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
}

// claimTask claims a task under a token chosen here. If the outcome is unknown
// (the response was lost, say), the next call for the task sends the same
// token again: the board then returns the claim it already granted, instead of
// refusing it as held by someone else until the lease expires.
func (b *Board) claimTask(ctx context.Context, id string) (BoardClaimResponse, error) {
	b.mu.Lock()
	token := b.pendingClaims[id]
	// Taken out while in use, so concurrent callers never share a token.
	delete(b.pendingClaims, id)
	b.mu.Unlock()
	if token == "" {
		var raw [32]byte
		if _, err := rand.Read(raw[:]); err != nil {
			return BoardClaimResponse{}, &AdapterError{Category: "board_api", Cause: fmt.Errorf("generate claim token: %w", err)}
		}
		token = base64.RawURLEncoding.EncodeToString(raw[:])
	}
	resp, err := b.backend.ClaimTask(ctx, id, BoardClaimRequest{Lease: b.leaseSeconds, Token: token})
	if err != nil {
		apiErr, answered := isBoardAPIError(err)
		if (!answered || apiErr.Status >= 500) && !errors.Is(err, ErrInvalidConfig) {
			b.mu.Lock()
			if b.pendingClaims == nil {
				b.pendingClaims = make(map[string]string)
			}
			b.pendingClaims[id] = token
			b.mu.Unlock()
		}
		return BoardClaimResponse{}, err
	}
	if resp.Claim.Token == "" {
		resp.Claim.Token = token
	}
	return resp, nil
}

func (b *Board) lostRaceError(ctx context.Context, id string) error {
	owner := ""
	if cur, err := b.Get(ctx, id); err == nil && cur.Status != StatusClosed {
		owner = cur.Assignee
	}
	return &LostRaceError{ID: id, Owner: owner}
}

// Release releases an active claim via POST /tasks/:id/release using the claim
// token held in the configured claim store.
func (b *Board) Release(ctx context.Context, id string) error {
	if b.readOnly {
		return fmt.Errorf("%w: Release", ErrReadOnly)
	}
	claim, ok, err := b.loadClaim(ctx, id)
	if err != nil {
		return err
	}
	if !ok {
		if _, err := b.Get(ctx, id); err != nil {
			return err
		}
		return fmt.Errorf("%w: no active claim for task %s", ErrNotOwner, id)
	}
	_, err = b.backend.ReleaseTask(ctx, id, BoardReleaseRequest{
		Epoch: claim.Epoch,
		Token: claim.Token,
	})
	if err != nil {
		_, _, mapped := b.handleClaimError(ctx, id, claim.Epoch, err)
		return mapped
	}
	return b.removeClaim(ctx, id, claim.Epoch)
}

// Heartbeat renews the active claim lease via POST /tasks/:id/renew.
func (b *Board) Heartbeat(ctx context.Context, id string) error {
	if b.readOnly {
		return fmt.Errorf("%w: Heartbeat", ErrReadOnly)
	}
	claim, ok, err := b.loadClaim(ctx, id)
	if err != nil {
		return err
	}
	if !ok {
		if _, err := b.Get(ctx, id); err != nil {
			return err
		}
		return fmt.Errorf("%w: no active claim for task %s", ErrNotOwner, id)
	}
	resp, err := b.backend.RenewTask(ctx, id, BoardRenewRequest{
		Epoch: claim.Epoch,
		Token: claim.Token,
		Lease: b.leaseSeconds,
	})
	if err != nil {
		_, _, mapped := b.handleClaimError(ctx, id, claim.Epoch, err)
		return mapped
	}
	return b.refreshClaimUntil(ctx, id, claim.Epoch, resp.Until)
}

func isBoardTerminalClaimReleaseError(err error) bool {
	apiErr, ok := isBoardAPIError(err)
	if !ok {
		return false
	}
	if apiErr.Status == http.StatusNotFound && apiErr.Code != "" {
		return true
	}
	switch apiErr.Code {
	case "claim_lost", "task_not_owned", "message_not_found", "not_found", "not_a_task":
		return true
	default:
		return false
	}
}

// Close completes or cancels a task.
//
// When this adapter holds an active claim, Close calls POST /tasks/:id/complete
// so dependent tasks waiting on this task become ready. When no local claim is
// held, Close acquires a temporary claim and completes it (releasing or caching
// the temporary claim if completion fails); waiting or blocked tasks (and
// claimed tasks when Force is true) fall back to POST /tasks/:id/cancel.
//
// The errors a caller can see:
//
//   - A store opened with [Config.ReadOnly] returns an error matching
//     [ErrReadOnly] before any board request.
//   - A [CloseInput.IfAssignee] that does not match the task's current assignee
//     returns an error matching [ErrLostRace].
//   - With an active local claim, Close completes the task; if that claim was
//     lost, it returns an error matching [ErrLostRace] unless
//     [CloseInput.Force] is set, in which case it cancels the task instead.
//     A claim that already completed the task (an earlier Close whose response
//     was lost) is not lost: Close returns nil.
//   - With no local claim, Close claims the task first and then completes it,
//     persisting nothing in the claim store on success. A claim rejected with
//     task_finished returns nil, so closing an already-finished task is
//     idempotent; task_waiting and task_blocked fall back to cancel; and
//     task_claimed or task_assigned return an error matching [ErrLostRace]
//     unless [CloseInput.Force] is set, in which case the task is canceled.
//   - Every other board failure is mapped to the usual sentinel errors
//     ([ErrNotFound], [ErrNotOwner], [ErrUnsupported], [ErrLostRace]) or to a
//     board_api [*AdapterError].
func (b *Board) Close(ctx context.Context, id string, input CloseInput) error {
	if b.readOnly {
		return fmt.Errorf("%w: Close", ErrReadOnly)
	}
	if strings.TrimSpace(input.IfAssignee) != "" {
		cur, err := b.Get(ctx, id)
		if err != nil {
			return err
		}
		matched, err := b.matchesAssignee(ctx, cur.Assignee, input.IfAssignee)
		if err != nil {
			return err
		}
		if !matched {
			// A completed task has no holder left to match.
			if claim, held, err := b.loadClaim(ctx, id); err != nil {
				return err
			} else if held && b.completedByClaim(ctx, id, claim) {
				return b.removeClaim(ctx, id, claim.Epoch)
			}
			return fmt.Errorf("%w: assignee %q != %q", ErrLostRace, cur.Assignee, input.IfAssignee)
		}
	}

	reason := strings.TrimSpace(input.Reason)

	claim, hasClaim, err := b.loadClaim(ctx, id)
	if err != nil {
		return err
	}
	if hasClaim {
		_, err := b.backend.CompleteTask(ctx, id, BoardCompleteRequest{
			Epoch:  claim.Epoch,
			Token:  claim.Token,
			Result: reason,
		})
		if err == nil {
			return b.removeClaim(ctx, id, claim.Epoch)
		}
		if lost, cleanupErr, mapped := b.handleClaimError(ctx, id, claim.Epoch, err); lost {
			if b.completedByClaim(ctx, id, claim) {
				return cleanupErr
			}
			if !input.Force {
				lostErr := b.lostRaceError(ctx, id)
				if cleanupErr != nil {
					return fmt.Errorf("%w (%w)", lostErr, cleanupErr)
				}
				return lostErr
			}
			cancelErr := b.cancelTask(ctx, id, reason)
			if cancelErr != nil && cleanupErr != nil {
				return fmt.Errorf("%w (%w)", cancelErr, cleanupErr)
			}
			if cancelErr != nil {
				return cancelErr
			}
			return cleanupErr
		} else {
			return mapped
		}
	}

	claimResp, err := b.claimTask(ctx, id)
	if err == nil {
		_, completeErr := b.backend.CompleteTask(ctx, id, BoardCompleteRequest{
			Epoch:  claimResp.Claim.Epoch,
			Token:  claimResp.Claim.Token,
			Result: reason,
		})
		if completeErr == nil {
			return nil
		}
		if apiErr, ok := isBoardAPIError(completeErr); !ok || (apiErr.Code != "claim_lost" && apiErr.Code != "task_not_owned") {
			relCtx, relCancel := boardCleanupContext(ctx)
			defer relCancel()
			_, relErr := b.backend.ReleaseTask(relCtx, id, BoardReleaseRequest{
				Epoch: claimResp.Claim.Epoch,
				Token: claimResp.Claim.Token,
			})
			if relErr != nil && !isBoardTerminalClaimReleaseError(relErr) {
				if storeErr := b.storeClaim(context.WithoutCancel(ctx), id, claimResp.Claim); storeErr != nil {
					return storeErr
				}
			}
		}
		return mapBoardError(id, completeErr)
	}

	if apiErr, ok := isBoardAPIError(err); ok {
		switch apiErr.Code {
		case "task_finished":
			return nil
		case "task_waiting", "task_blocked":
			return b.cancelTask(ctx, id, reason)
		case "task_claimed", "task_assigned":
			if input.Force {
				return b.cancelTask(ctx, id, reason)
			}
			return b.lostRaceError(ctx, id)
		}
	}
	return mapBoardError(id, err)
}

// completedByClaim reports whether claim is the one that completed task id.
// Every claim raises the task's epoch and only the claim holding a task can
// complete it, so a completed task still at claim's epoch was completed by it.
func (b *Board) completedByClaim(ctx context.Context, id string, claim BoardClaim) bool {
	msg, err := b.taskMessage(ctx, id)
	return err == nil && claim.Epoch > 0 && msg.Task.State == "completed" && msg.Task.Epoch == claim.Epoch
}

func (b *Board) cancelTask(ctx context.Context, id, reason string) error {
	r := strings.TrimSpace(reason)
	if r == "" {
		r = "closed"
	}
	_, err := b.backend.CancelTask(ctx, id, BoardCancelRequest{Reason: r})
	if apiErr, ok := isBoardAPIError(err); ok && apiErr.Code == "task_finished" {
		return nil
	}
	return mapBoardError(id, err)
}

// AddDependency adds dependsOnID to the task's prerequisite set via POST /tasks/:id/needs.
// Note that @vercel/board replaces the full needs list on write, so concurrent
// dependency mutations on the same task are last-write-wins.
func (b *Board) AddDependency(ctx context.Context, id, dependsOnID string) error {
	if b.readOnly {
		return fmt.Errorf("%w: AddDependency", ErrReadOnly)
	}
	if strings.TrimSpace(dependsOnID) == "" {
		return fmt.Errorf("%w: dependency id is required", ErrInvalidConfig)
	}
	if err := validateBoardPathID(dependsOnID); err != nil {
		return err
	}
	if id == dependsOnID {
		return fmt.Errorf("%w: task %s cannot depend on itself", ErrInvalidConfig, id)
	}
	cur, err := b.Get(ctx, id)
	if err != nil {
		return err
	}
	needs := make([]string, 0, len(cur.BlockedBy)+1)
	for _, d := range cur.BlockedBy {
		needs = append(needs, d.ID)
	}
	if slices.Contains(needs, dependsOnID) {
		return nil
	}
	needs = append(needs, dependsOnID)
	_, err = b.backend.SetTaskNeeds(ctx, id, needs)
	return mapBoardError(id, err)
}

// RemoveDependency removes dependsOnID from the task's prerequisite set via POST /tasks/:id/needs.
func (b *Board) RemoveDependency(ctx context.Context, id, dependsOnID string) error {
	if b.readOnly {
		return fmt.Errorf("%w: RemoveDependency", ErrReadOnly)
	}
	if strings.TrimSpace(dependsOnID) == "" {
		return fmt.Errorf("%w: dependency id is required", ErrInvalidConfig)
	}
	if err := validateBoardPathID(dependsOnID); err != nil {
		return err
	}
	cur, err := b.Get(ctx, id)
	if err != nil {
		return err
	}
	needs := make([]string, 0, len(cur.BlockedBy))
	removed := false
	for _, d := range cur.BlockedBy {
		if d.ID == dependsOnID {
			removed = true
			continue
		}
		needs = append(needs, d.ID)
	}
	if !removed {
		return nil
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
// Labels of the form "key=value" (with non-empty value and a valid non-reserved
// board key) are stored natively so @vercel/board label filters match them
// directly; bare tags are stored under the configured label-key namespace
// (BoardConfig.LabelPrefix, "label." by default).
func (b *Board) AddLabel(ctx context.Context, id, label string) error {
	if b.readOnly {
		return fmt.Errorf("%w: AddLabel", ErrReadOnly)
	}
	k, v, err := b.ns().encodeLabel(label)
	if err != nil {
		return err
	}
	if _, err := b.taskMessage(ctx, id); err != nil {
		return err
	}
	return mapBoardError(id, b.backend.UpdateLabels(ctx, id, BoardLabelRequest{
		Set: map[string]string{k: v},
	}))
}

// RemoveLabel detaches a label from a task via POST /messages/:id/labels.
//
// Only board labels that read back as label are removed, so "env=prod" leaves
// "env=staging" alone; a label the task does not carry is a no-op. If a value
// changes in between, the error matches [ErrLostRace].
func (b *Board) RemoveLabel(ctx context.Context, id, label string) error {
	if b.readOnly {
		return fmt.Errorf("%w: RemoveLabel", ErrReadOnly)
	}
	if _, _, err := b.ns().encodeLabel(label); err != nil {
		return err
	}
	msg, err := b.taskMessage(ctx, id)
	if err != nil {
		return err
	}
	req := BoardLabelRequest{If: make(map[string]*string)}
	for k, v := range msg.Labels {
		if got, ok := b.ns().decodeLabel(k, v); ok && got == strings.TrimSpace(label) {
			req.Unset = append(req.Unset, k)
			req.If[k] = &v
		}
	}
	if len(req.Unset) == 0 {
		return nil
	}
	return mapBoardError(id, b.backend.UpdateLabels(ctx, id, req))
}

// AddComment appends a reply to the task thread via POST /messages.
func (b *Board) AddComment(ctx context.Context, id, body string) error {
	if b.readOnly {
		return fmt.Errorf("%w: AddComment", ErrReadOnly)
	}
	if strings.TrimSpace(body) == "" {
		return fmt.Errorf("%w: comment body must not be empty", ErrInvalidConfig)
	}
	if _, err := b.taskMessage(ctx, id); err != nil {
		return err
	}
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
		if thread.Message.Task == nil || thread.Message.Deleted || thread.Message.ID != id {
			return nil, fmt.Errorf("%w: message %s is not a task", ErrNotFound, id)
		}
		if len(thread.Replies) == 0 {
			return out, nil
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
			return out, nil
		}
		after = lastID
	}
	return nil, &AdapterError{
		Category: "board_api",
		Cause:    fmt.Errorf("board comments exceeded maximum page count (%d)", maxBoardPages),
	}
}

// GetMetadata reads a metadata value stored under the configured metadata
// label namespace (BoardConfig.MetadataPrefix, "meta." by default).
func (b *Board) GetMetadata(ctx context.Context, id, key string) (string, error) {
	if _, err := b.ns().encodeMetadataKey(key); err != nil {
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

// SetMetadata writes a metadata key-value pair under the configured metadata
// label namespace (BoardConfig.MetadataPrefix, "meta." by default).
func (b *Board) SetMetadata(ctx context.Context, id, key, value string) error {
	if b.readOnly {
		return fmt.Errorf("%w: SetMetadata", ErrReadOnly)
	}
	labelKey, err := b.ns().encodeMetadataKey(key)
	if err != nil {
		return err
	}
	if !isValidBoardLabelValue(value) {
		return fmt.Errorf("%w: invalid board metadata value for key %q", ErrInvalidConfig, key)
	}
	if _, err := b.taskMessage(ctx, id); err != nil {
		return err
	}
	return mapBoardError(id, b.backend.UpdateLabels(ctx, id, BoardLabelRequest{
		Set: map[string]string{labelKey: value},
	}))
}

func (n boardNamespaces) messageToTask(msg BoardMessage) Task {
	return n.messageToTaskAt(msg, time.Now().UTC())
}

func (n boardNamespaces) messageToTaskAt(msg BoardMessage, now time.Time) Task {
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
		claimActive := isBoardClaimActive(bt.Claim, now)
		t.Status = mapBoardTaskState(bt, claimActive)
		t.Owner = bt.Owner
		if t.Owner == "" {
			t.Owner = bt.By
		}
		if claimActive && bt.Claim.Actor != "" {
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
		case k == boardPriorityLabelKey:
			if p, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
				t.Priority = p
			}
		case k == boardTypeLabelKey:
			t.Type = v
		case k == boardDeferLabelKey:
			t.DeferUntil = parseFlexibleTime(v)
		case strings.HasPrefix(k, n.meta):
			if meta == nil {
				meta = make(map[string]string)
			}
			meta[strings.TrimPrefix(k, n.meta)] = v
		default:
			if label, ok := n.decodeLabel(k, v); ok {
				labels = append(labels, label)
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
	if t.Status == StatusOpen && t.DeferUntil != nil && t.DeferUntil.After(now) {
		t.Status = StatusDeferred
	}
	return t
}

// decodeLabel returns the task label a board label reads back as. It reports
// false for labels that carry other task fields or belong to the board.
func (n boardNamespaces) decodeLabel(key, value string) (string, bool) {
	switch {
	case strings.HasPrefix(key, n.meta):
		return "", false
	case strings.HasPrefix(key, n.label):
		trimmed := strings.TrimSpace(value)
		return trimmed, trimmed != ""
	case n.isReserved(key):
		return "", false
	case value == "":
		return key, true
	default:
		return key + "=" + value, true
	}
}

func isBoardClaimActive(claim *BoardTaskClaim, now time.Time) bool {
	if claim == nil {
		return false
	}
	if claim.Until == "" {
		return true
	}
	until := parseFlexibleTime(claim.Until)
	if until == nil {
		return true
	}
	return until.After(now)
}

func mapBoardTaskState(bt *BoardTask, claimActive bool) Status {
	switch bt.State {
	case "ready", "waiting":
		return StatusOpen
	case "claimed":
		if !claimActive {
			return StatusOpen
		}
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

// boardTitleBreaks folds line breaks out of titles: the first line of a task's
// text is its title and everything after it is the description.
var boardTitleBreaks = strings.NewReplacer("\r\n", " ", "\n", " ", "\r", " ")

func formatBoardTaskText(title, description string) string {
	title = boardTitleBreaks.Replace(strings.TrimSpace(title))
	description = trimBoardDescription(description)
	if description == "" {
		return title
	}
	return title + "\n\n" + description
}

// trimBoardDescription drops blank lines around a description but keeps the
// first line's indentation, which is meaningful in Markdown.
func trimBoardDescription(s string) string {
	s = strings.TrimRightFunc(s, unicode.IsSpace)
	for {
		line, rest, more := strings.Cut(s, "\n")
		if !more || strings.TrimSpace(line) != "" {
			return s
		}
		s = rest
	}
}

func splitBoardTaskText(text string) (string, string) {
	normalized := strings.ReplaceAll(strings.TrimSpace(text), "\r\n", "\n")
	if normalized == "" {
		return "", ""
	}
	if idx := strings.IndexByte(normalized, '\n'); idx != -1 {
		return strings.TrimSpace(normalized[:idx]), trimBoardDescription(normalized[idx+1:])
	}
	return normalized, ""
}

func (n boardNamespaces) encodeCreateLabels(input CreateInput) (map[string]string, error) {
	labels := make(map[string]string)
	for _, lbl := range input.Labels {
		lbl = strings.TrimSpace(lbl)
		if lbl == "" {
			continue
		}
		k, v, err := n.encodeLabel(lbl)
		if err != nil {
			return nil, err
		}
		if prev, dup := labels[k]; dup && prev != v {
			return nil, fmt.Errorf("%w: labels %q and %q share the board key %q", ErrInvalidConfig, k+"="+prev, lbl, k)
		}
		labels[k] = v
	}
	for k, v := range input.Metadata {
		labelKey, err := n.encodeMetadataKey(k)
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

func (n boardNamespaces) encodeLabel(raw string) (string, string, error) {
	label := strings.TrimSpace(raw)
	if label == "" {
		return "", "", fmt.Errorf("%w: label must not be empty", ErrInvalidConfig)
	}
	if !isValidBoardLabelValue(label) {
		return "", "", fmt.Errorf("%w: invalid board label %q", ErrInvalidConfig, raw)
	}
	if k, v, hasEq := strings.Cut(label, "="); hasEq && v != "" {
		if isValidBoardLabelKey(k) && !n.isReserved(k) && isValidBoardLabelValue(v) {
			return k, v, nil
		}
	}
	slug, changed := sanitizeBoardLabelSlug(label)
	maxSlugWithoutHash := maxBoardLabelKeyLen - len(n.label)
	if !changed && slug != "" && len(slug) <= maxSlugWithoutHash {
		return n.guardLabelKey(n.label+slug, raw, label)
	}
	sum := sha256.Sum256([]byte(label))
	hashSuffix := hex.EncodeToString(sum[:4])
	maxSlug := maxBoardLabelKeyLen - len(n.label) - 1 - len(hashSuffix)
	if maxSlug < 1 {
		return "", "", fmt.Errorf("%w: board label prefix %q is too long to encode label %q", ErrInvalidConfig, n.label, raw)
	}
	if len(slug) > maxSlug {
		slug = slug[:maxSlug]
	}
	if slug == "" {
		slug = boardLabelFallbackSlug
	}
	return n.guardLabelKey(n.label+slug+"-"+hashSuffix, raw, label)
}

// guardLabelKey rejects an encoded bare-tag key that would land in the
// configured metadata namespace, where decoding would read it back as metadata.
// It never fires for the default namespaces, whose prefixes are disjoint.
func (n boardNamespaces) guardLabelKey(key, raw, value string) (string, string, error) {
	if strings.HasPrefix(key, n.meta) {
		return "", "", fmt.Errorf("%w: board label %q collides with the board metadata namespace %q", ErrInvalidConfig, raw, n.meta)
	}
	return key, value, nil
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

func (n boardNamespaces) encodeMetadataKey(key string) (string, error) {
	if strings.TrimSpace(key) == "" || key != strings.TrimSpace(key) {
		return "", fmt.Errorf("%w: invalid metadata key %q", ErrInvalidConfig, key)
	}
	full := n.meta + key
	if !isValidBoardLabelKey(full) {
		return "", fmt.Errorf("%w: metadata key %q does not satisfy @vercel/board label key rules", ErrInvalidConfig, key)
	}
	// The encoded key must live in the configured metadata namespace only: a
	// key that also falls inside the configured label namespace or the reserved
	// taskstore.* namespace would decode back as a bare tag or adapter field.
	if strings.HasPrefix(full, n.label) || strings.HasPrefix(full, boardReservedAdapterPrefix) {
		return "", fmt.Errorf("%w: metadata key %q collides with a reserved board label namespace", ErrInvalidConfig, key)
	}
	return full, nil
}

// isReserved reports whether key belongs to a namespace the adapter owns: the
// board.* server namespace, the configured label or metadata namespace, or one
// of the reserved taskstore.* adapter keys.
func (n boardNamespaces) isReserved(key string) bool {
	return strings.HasPrefix(key, "board.") ||
		strings.HasPrefix(key, n.label) ||
		strings.HasPrefix(key, n.meta) ||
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
	if len(key) == 0 || len(key) > maxBoardLabelKeyLen {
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

// isValidBoardLabelValue applies the board's limit of 256 characters, which it
// counts in UTF-16 units. Invalid UTF-8 cannot be sent as JSON unchanged.
func isValidBoardLabelValue(value string) bool {
	if !utf8.ValidString(value) {
		return false
	}
	units := 0
	for _, r := range value {
		units += utf16.RuneLen(r)
	}
	if units > 256 {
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
	case "task_claimed", "task_assigned", "task_waiting", "task_blocked", "task_finished", "claim_lost", "revision_conflict":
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
	case "message_not_found", "message_deleted", "not_a_task", "not_found":
		return fmt.Errorf("%w: %s", ErrNotFound, apiErr.Error())
	case "task_not_owned", "claim_lost":
		return fmt.Errorf("%w: %s", ErrNotOwner, apiErr.Error())
	case "task_claimed", "task_assigned", "task_waiting", "task_blocked", "task_finished", "revision_conflict", "label_conflict":
		return &LostRaceError{ID: id}
	case "no_tasks", "not_supported":
		return fmt.Errorf("%w: %s", ErrUnsupported, apiErr.Error())
	}
	// A 404 without a board error code came from something else (a proxy or a
	// wrong mount path) and says nothing about the task.
	if apiErr.Status == http.StatusNotFound && apiErr.Code != "" {
		return fmt.Errorf("%w: %s", ErrNotFound, apiErr.Error())
	}
	if apiErr.Status == http.StatusNotImplemented {
		return fmt.Errorf("%w: %s", ErrUnsupported, apiErr.Error())
	}
	return &AdapterError{Category: "board_api", Cause: apiErr}
}
