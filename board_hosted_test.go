package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// hostedBoardRequest records one request seen by the hosted board test server.
type hostedBoardRequest struct {
	Method      string
	Path        string
	EscapedPath string
	Query       url.Values
	Auth        string
	Profile     string
}

// clearHostedBoardEnv blanks every environment variable the board adapter
// consults so hosted tests never inherit ambient values.
func clearHostedBoardEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"BOARD_URL", "BOARD_TOKEN", "BOARD_NAME", "BOARD_TEAM",
		"VERCEL_ORG_ID", "VERCEL_AUTH_TOKEN", "VERCEL_TOKEN",
		"CF_ACCESS_CLIENT_ID", "CF_ACCESS_CLIENT_SECRET",
	} {
		t.Setenv(key, "")
	}
}

// newHostedBoardServer starts an httptest stand-in for a @vercel/board mount
// that records every request and answers the routes these tests exercise.
func newHostedBoardServer(t *testing.T) (*httptest.Server, func() []hostedBoardRequest) {
	t.Helper()

	var mu sync.Mutex
	var requests []hostedBoardRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests = append(requests, hostedBoardRequest{
			Method:      r.Method,
			Path:        r.URL.Path,
			EscapedPath: r.URL.EscapedPath(),
			Query:       r.URL.Query(),
			Auth:        r.Header.Get("Authorization"),
			Profile:     r.Header.Get("x-board-profile"),
		})
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		path := r.URL.Path
		switch {
		case strings.HasSuffix(path, "/me"):
			_ = json.NewEncoder(w).Encode(BoardMe{
				Actor:     "local:user:tester",
				Principal: "local:user:tester",
				Kind:      "person",
				Handle:    "tester",
				Name:      "Tester",
			})
		case strings.HasSuffix(path, "/tasks") && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(BoardTasksPage{Tasks: nil, Cursor: "0"})
		case strings.HasSuffix(path, "/tasks") && r.Method == http.MethodPost:
			_ = json.NewEncoder(w).Encode(BoardCreateTaskResponse{
				Task: BoardMessage{ID: "1", Channel: "tasks", Text: "created"},
			})
		case strings.HasSuffix(path, "/claim"):
			_ = json.NewEncoder(w).Encode(BoardClaimResponse{
				Task:  BoardMessage{ID: "1", Channel: "tasks"},
				Claim: BoardClaim{Epoch: 1, Token: "claim-token", Until: "2099-01-01T00:00:00Z"},
			})
		case strings.HasSuffix(path, "/messages") && r.Method == http.MethodPost:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"message": BoardMessage{ID: "2", Channel: "tasks", Text: "reply"},
			})
		case strings.Contains(path, "/messages/"):
			if r.Method == http.MethodGet {
				_ = json.NewEncoder(w).Encode(BoardThread{
					Message: BoardMessage{
						ID:      "1",
						Channel: "tasks",
						Text:    "root",
						Task:    &BoardTask{State: "ready", Owner: "owner", By: "by", Needs: []string{}},
					},
					Replies: nil,
					Cursor:  "0",
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			_ = json.NewEncoder(w).Encode(BoardDiscovery{
				Version:  "0.87.1",
				URL:      "https://api.vercel.com/v1/messageboard/boards/General",
				Audience: "https://api.vercel.com/v1/messageboard/boards/General",
				Name:     "General",
			})
		}
	}))
	t.Cleanup(srv.Close)

	return srv, func() []hostedBoardRequest {
		mu.Lock()
		defer mu.Unlock()
		return append([]hostedBoardRequest(nil), requests...)
	}
}

func TestBoardHostedURLResolution(t *testing.T) {
	clearHostedBoardEnv(t)

	const hosted = "https://api.vercel.com/v1/messageboard/boards/"

	cases := []struct {
		name string
		cfg  BoardConfig
		env  map[string]string
		want string
	}{
		{"team_only_defaults_to_general", BoardConfig{Team: "team_abc"}, nil, hosted + "General?teamId=team_abc"},
		{"name_only", BoardConfig{Name: "Roadmap"}, nil, hosted + "Roadmap"},
		{"name_escapes_spaces", BoardConfig{Name: "Team Board"}, nil, hosted + "Team%20Board"},
		{"name_escapes_reserved_characters", BoardConfig{Name: "a?b#c%d e"}, nil, hosted + "a%3Fb%23c%25d%20e"},
		{"board_id_passed_through", BoardConfig{Name: "brd_abc123"}, nil, hosted + "brd_abc123"},
		{"team_id_uses_teamId", BoardConfig{Name: "General", Team: "team_abc"}, nil, hosted + "General?teamId=team_abc"},
		{"slug_uses_slug", BoardConfig{Name: "General", Team: "acme"}, nil, hosted + "General?slug=acme"},
		{
			"custom_api_origin",
			BoardConfig{Name: "General", Team: "acme", API: "https://board.example.com"},
			nil,
			"https://board.example.com/v1/messageboard/boards/General?slug=acme",
		},
		{
			"custom_api_origin_with_base_path",
			BoardConfig{Name: "General", API: "https://board.example.com/base/"},
			nil,
			"https://board.example.com/base/v1/messageboard/boards/General",
		},
		{
			"explicit_url_wins_over_hosted",
			BoardConfig{URL: "http://127.0.0.1:4100/api/board", Name: "General", Team: "acme"},
			nil,
			"http://127.0.0.1:4100/api/board",
		},
		{
			"board_url_env_wins_over_hosted",
			BoardConfig{Name: "General"},
			map[string]string{"BOARD_URL": "http://127.0.0.1:9000/api/board"},
			"http://127.0.0.1:9000/api/board",
		},
		{"board_name_env_opts_in", BoardConfig{}, map[string]string{"BOARD_NAME": "Ops"}, hosted + "Ops"},
		{"board_team_env_opts_in", BoardConfig{}, map[string]string{"BOARD_TEAM": "team_env"}, hosted + "General?teamId=team_env"},
		{"vercel_org_id_env_opts_in", BoardConfig{}, map[string]string{"VERCEL_ORG_ID": "team_org"}, hosted + "General?teamId=team_org"},
		{"vercel_org_id_slug_env_opts_in", BoardConfig{}, map[string]string{"VERCEL_ORG_ID": "acme"}, hosted + "General?slug=acme"},
		{
			"explicit_name_beats_board_name_env",
			BoardConfig{Name: "Roadmap"},
			map[string]string{"BOARD_NAME": "Ops"},
			hosted + "Roadmap",
		},
		{
			"board_team_env_beats_vercel_org_id",
			BoardConfig{},
			map[string]string{"BOARD_TEAM": "team_a", "VERCEL_ORG_ID": "team_b"},
			hosted + "General?teamId=team_a",
		},
		{"no_opt_in_resolves_no_url", BoardConfig{}, nil, ""},
		{"vercel_token_env_does_not_opt_in", BoardConfig{}, map[string]string{"VERCEL_TOKEN": "tok"}, ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			got, err := resolveBoardURL(tc.cfg, envPolicy{})
			if err != nil {
				t.Fatalf("resolveBoardURL(%+v) error = %v", tc.cfg, err)
			}
			if got != tc.want {
				t.Fatalf("resolveBoardURL(%+v) = %q, want %q", tc.cfg, got, tc.want)
			}
		})
	}

	t.Run("no_opt_in_still_fails_with_invalid_config", func(t *testing.T) {
		if _, err := Open(Config{Adapter: AdapterBoard}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Open without URL or hosted opt-in = %v, want ErrInvalidConfig", err)
		}
	})
}

func TestBoardHostedRequestsPreserveBaseQueryAndAuth(t *testing.T) {
	clearHostedBoardEnv(t)
	ctx := context.Background()

	t.Run("hosted_default_reaches_api_with_team_scope", func(t *testing.T) {
		srv, requests := newHostedBoardServer(t)

		store, err := Open(Config{
			Adapter: AdapterBoard,
			Actor:   "worker-1",
			Board: &BoardConfig{
				Name:  "General",
				Team:  "team_abc",
				API:   srv.URL,
				Token: "hosted-token",
			},
		})
		if err != nil {
			t.Fatalf("Open hosted board: %v", err)
		}
		if _, err := store.Capabilities(ctx); err != nil {
			t.Fatalf("Capabilities: %v", err)
		}
		if _, err := store.List(ctx, ListQuery{}); err != nil {
			t.Fatalf("List: %v", err)
		}

		got := requests()
		if len(got) != 2 {
			t.Fatalf("recorded %d requests, want 2: %+v", len(got), got)
		}
		discovery, tasks := got[0], got[1]

		if discovery.Path != "/v1/messageboard/boards/General/" {
			t.Fatalf("discovery path = %q, want /v1/messageboard/boards/General/", discovery.Path)
		}
		if discovery.Query.Get("teamId") != "team_abc" {
			t.Fatalf("discovery query = %v, want teamId=team_abc", discovery.Query)
		}
		if discovery.Auth != "" {
			t.Fatalf("discovery sent Authorization %q, want none", discovery.Auth)
		}

		if tasks.Path != "/v1/messageboard/boards/General/tasks" {
			t.Fatalf("tasks path = %q, want /v1/messageboard/boards/General/tasks", tasks.Path)
		}
		if tasks.Query.Get("teamId") != "team_abc" {
			t.Fatalf("tasks query = %v, want preserved teamId=team_abc", tasks.Query)
		}
		if tasks.Query.Get("channel") != defaultBoardChannel || tasks.Query.Get("state") != "open" ||
			tasks.Query.Get("limit") != strconv.Itoa(boardPageLimit) {
			t.Fatalf("tasks query = %v, want channel/state/limit from the adapter", tasks.Query)
		}
		if tasks.Auth != "Bearer hosted-token" {
			t.Fatalf("tasks Authorization = %q, want Bearer hosted-token", tasks.Auth)
		}
		if tasks.Profile != "worker-1" {
			t.Fatalf("tasks x-board-profile = %q, want worker-1", tasks.Profile)
		}
	})

	t.Run("base_query_preserved_on_routes_with_their_own_query", func(t *testing.T) {
		srv, requests := newHostedBoardServer(t)

		be, err := NewBoardHTTPBackend(BoardHTTPConfig{
			URL:   srv.URL + "/api/board?teamId=team_x&foo=bar",
			Token: "t",
		})
		if err != nil {
			t.Fatalf("NewBoardHTTPBackend with base query: %v", err)
		}

		if _, err := be.ListTasks(ctx, BoardTasksQuery{
			Channel: "work",
			State:   "ready",
			Labels:  []string{"a", "b=1"},
			After:   "cur",
			Limit:   25,
		}); err != nil {
			t.Fatalf("ListTasks: %v", err)
		}
		if _, err := be.GetThread(ctx, "a b", BoardThreadQuery{After: "r1", Limit: 5}); err != nil {
			t.Fatalf("GetThread: %v", err)
		}
		if _, err := be.ClaimTask(ctx, "a b", BoardClaimRequest{Lease: 60}); err != nil {
			t.Fatalf("ClaimTask: %v", err)
		}

		got := requests()
		if len(got) != 3 {
			t.Fatalf("recorded %d requests, want 3: %+v", len(got), got)
		}
		for _, req := range got {
			if req.Query.Get("teamId") != "team_x" || req.Query.Get("foo") != "bar" {
				t.Fatalf("%s %s query = %v, want preserved teamId=team_x and foo=bar", req.Method, req.Path, req.Query)
			}
		}

		list, thread, claim := got[0], got[1], got[2]
		if list.Path != "/api/board/tasks" {
			t.Fatalf("list path = %q, want /api/board/tasks", list.Path)
		}
		if list.Query.Get("channel") != "work" || list.Query.Get("state") != "ready" ||
			list.Query.Get("after") != "cur" || list.Query.Get("limit") != "25" {
			t.Fatalf("list query = %v, want channel/state/after/limit from the request", list.Query)
		}
		if labels := list.Query["label"]; len(labels) != 2 || labels[0] != "a" || labels[1] != "b=1" {
			t.Fatalf("list label query = %v, want [a b=1]", labels)
		}
		if thread.EscapedPath != "/api/board/messages/a%20b" {
			t.Fatalf("thread escaped path = %q, want /api/board/messages/a%%20b", thread.EscapedPath)
		}
		if thread.Query.Get("after") != "r1" || thread.Query.Get("limit") != "5" {
			t.Fatalf("thread query = %v, want after=r1 limit=5", thread.Query)
		}
		if claim.Method != http.MethodPost || claim.EscapedPath != "/api/board/tasks/a%20b/claim" {
			t.Fatalf("claim request = %s %s, want POST /api/board/tasks/a%%20b/claim", claim.Method, claim.EscapedPath)
		}
		if claim.Auth != "Bearer t" {
			t.Fatalf("claim Authorization = %q, want Bearer t", claim.Auth)
		}
	})

	t.Run("request_url_merges_base_and_route_query", func(t *testing.T) {
		be, err := NewBoardHTTPBackend(BoardHTTPConfig{URL: "https://board.example.com/api/board?teamId=team_x"})
		if err != nil {
			t.Fatalf("NewBoardHTTPBackend: %v", err)
		}
		got, err := be.requestURL("/tasks?state=open", url.Values{"channel": {"work"}})
		if err != nil {
			t.Fatalf("requestURL: %v", err)
		}
		want := "https://board.example.com/api/board/tasks?channel=work&state=open&teamId=team_x"
		if got != want {
			t.Fatalf("requestURL = %q, want %q", got, want)
		}
	})
}

func TestBoardHostedTokenFallbacks(t *testing.T) {
	clearHostedBoardEnv(t)
	ctx := context.Background()

	cases := []struct {
		name  string
		token string
		env   map[string]string
		want  string
	}{
		{
			"explicit_token_wins",
			"cfg-token",
			map[string]string{"BOARD_TOKEN": "board", "VERCEL_AUTH_TOKEN": "vercel"},
			"Bearer cfg-token",
		},
		{
			"board_token_beats_vercel_auth_token",
			"",
			map[string]string{"BOARD_TOKEN": "board", "VERCEL_AUTH_TOKEN": "vercel"},
			"Bearer board",
		},
		{"vercel_auth_token_fallback", "", map[string]string{"VERCEL_AUTH_TOKEN": "vercel"}, "Bearer vercel"},
		{"vercel_token_is_never_used", "", map[string]string{"VERCEL_TOKEN": "never"}, ""},
		{"no_token_sends_no_authorization", "", nil, ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			srv, requests := newHostedBoardServer(t)

			store, err := Open(Config{
				Adapter: AdapterBoard,
				Board:   &BoardConfig{URL: srv.URL + "/api/board", Token: tc.token},
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if _, err := store.List(ctx, ListQuery{}); err != nil {
				t.Fatalf("List: %v", err)
			}

			got := requests()
			if len(got) != 1 {
				t.Fatalf("recorded %d requests, want 1: %+v", len(got), got)
			}
			if got[0].Auth != tc.want {
				t.Fatalf("Authorization = %q, want %q", got[0].Auth, tc.want)
			}
		})
	}
}

func TestBoardHostedEnvPolicy(t *testing.T) {
	clearHostedBoardEnv(t)
	ctx := context.Background()

	t.Run("env_scrub_disables_board_url_and_hosted_opt_in", func(t *testing.T) {
		t.Setenv("BOARD_URL", "https://ambient.example/api/board")
		t.Setenv("BOARD_TOKEN", "ambient-secret")
		t.Setenv("BOARD_NAME", "Ops")
		t.Setenv("BOARD_TEAM", "team_env")

		if _, err := NewBoard(Config{Adapter: AdapterBoard, EnvScrub: []string{"BOARD_*"}}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("NewBoard with scrubbed BOARD_* = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("env_scrub_disables_board_token_fallback", func(t *testing.T) {
		srv, requests := newHostedBoardServer(t)
		t.Setenv("BOARD_TOKEN", "ambient-secret")

		store, err := NewBoard(Config{
			Adapter:  AdapterBoard,
			EnvScrub: []string{"BOARD_*"},
			Board:    &BoardConfig{URL: srv.URL + "/api/board"},
		})
		if err != nil {
			t.Fatalf("NewBoard: %v", err)
		}
		if _, err := store.List(ctx, ListQuery{}); err != nil {
			t.Fatalf("List: %v", err)
		}
		got := requests()
		if len(got) != 1 || got[0].Auth != "" {
			t.Fatalf("requests = %+v, want a single request without Authorization", got)
		}
	})

	t.Run("env_allow_restricts_token_fallbacks", func(t *testing.T) {
		srv, requests := newHostedBoardServer(t)
		t.Setenv("BOARD_TOKEN", "board")
		t.Setenv("VERCEL_AUTH_TOKEN", "vercel")

		store, err := NewBoard(Config{
			Adapter:  AdapterBoard,
			EnvAllow: []string{"VERCEL_AUTH_TOKEN"},
			Board:    &BoardConfig{URL: srv.URL + "/api/board"},
		})
		if err != nil {
			t.Fatalf("NewBoard: %v", err)
		}
		if _, err := store.List(ctx, ListQuery{}); err != nil {
			t.Fatalf("List: %v", err)
		}
		got := requests()
		if len(got) != 1 || got[0].Auth != "Bearer vercel" {
			t.Fatalf("requests = %+v, want Authorization Bearer vercel", got)
		}
	})

	t.Run("env_scrub_disables_vercel_org_id_opt_in", func(t *testing.T) {
		t.Setenv("VERCEL_ORG_ID", "team_org")

		if _, err := NewBoard(Config{Adapter: AdapterBoard, EnvScrub: []string{"VERCEL_*"}}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("NewBoard with scrubbed VERCEL_* = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("board_team_env_opts_in_with_vercel_scrubbed", func(t *testing.T) {
		t.Setenv("BOARD_TEAM", "team_env")
		t.Setenv("VERCEL_ORG_ID", "team_org")

		got, err := resolveBoardURL(BoardConfig{}, envPolicy{scrub: []string{"VERCEL_*"}})
		if err != nil {
			t.Fatalf("resolveBoardURL: %v", err)
		}
		want := "https://api.vercel.com/v1/messageboard/boards/General?teamId=team_env"
		if got != want {
			t.Fatalf("resolveBoardURL = %q, want %q", got, want)
		}
	})
}

func TestBoardHostedValidationErrors(t *testing.T) {
	clearHostedBoardEnv(t)

	const baseURL = "http://127.0.0.1:4100/api/board"

	t.Run("board_name", func(t *testing.T) {
		cases := []struct {
			name string
			cfg  BoardConfig
		}{
			{"too_long", BoardConfig{URL: baseURL, Name: strings.Repeat("a", maxBoardNameLen+1)}},
			{"contains_slash", BoardConfig{URL: baseURL, Name: "team/board"}},
			{"dot", BoardConfig{URL: baseURL, Name: "."}},
			{"dot_dot", BoardConfig{URL: baseURL, Name: ".."}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := Open(Config{Adapter: AdapterBoard, Board: &tc.cfg}); !errors.Is(err, ErrInvalidConfig) {
					t.Fatalf("Open(%+v) = %v, want ErrInvalidConfig", tc.cfg, err)
				}
			})
		}

		// Boundary: exactly maxBoardNameLen characters is accepted.
		if _, err := Open(Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: baseURL, Name: strings.Repeat("a", maxBoardNameLen)}}); err != nil {
			t.Fatalf("Open with %d-character name = %v, want nil", maxBoardNameLen, err)
		}
	})

	t.Run("board_name_from_env", func(t *testing.T) {
		t.Setenv("BOARD_NAME", "team/board")
		if _, err := Open(Config{Adapter: AdapterBoard, Board: &BoardConfig{Team: "team_abc"}}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Open with invalid BOARD_NAME = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("board_team", func(t *testing.T) {
		cases := []struct {
			name string
			team string
		}{
			{"whitespace_only", " "},
			{"tab", "\t"},
			{"internal_space", "team abc"},
			{"control_character", "team\x01abc"},
			{"slash", "team/abc"},
			{"question_mark", "team?abc"},
			{"hash", "team#abc"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cfg := BoardConfig{URL: baseURL, Team: tc.team}
				if _, err := Open(Config{Adapter: AdapterBoard, Board: &cfg}); !errors.Is(err, ErrInvalidConfig) {
					t.Fatalf("Open(team=%q) = %v, want ErrInvalidConfig", tc.team, err)
				}
			})
		}
	})

	t.Run("board_team_from_env", func(t *testing.T) {
		t.Setenv("VERCEL_ORG_ID", "team org")
		if _, err := Open(Config{Adapter: AdapterBoard, Board: &BoardConfig{Name: "General"}}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Open with invalid VERCEL_ORG_ID = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("board_api_origin", func(t *testing.T) {
		for _, api := range []string{
			"ftp://board.example.com",
			"https://",
			"https://board.example.com?teamId=team_abc",
			"https://board.example.com#frag",
			"https://user:secret@board.example.com",
		} {
			cfg := BoardConfig{Name: "General", API: api}
			if _, err := Open(Config{Adapter: AdapterBoard, Board: &cfg}); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Open(api=%q) = %v, want ErrInvalidConfig", api, err)
			}
		}
	})

	t.Run("base_url_reserved_query_parameters", func(t *testing.T) {
		for _, key := range boardReservedQueryKeys {
			rawURL := baseURL + "?" + key + "=x"
			if _, err := NewBoardHTTPBackend(BoardHTTPConfig{URL: rawURL}); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("NewBoardHTTPBackend(%q) = %v, want ErrInvalidConfig", rawURL, err)
			}
			if _, err := Open(Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: rawURL}}); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Open(%q) = %v, want ErrInvalidConfig", rawURL, err)
			}
		}
	})

	t.Run("base_url_query_is_accepted", func(t *testing.T) {
		be, err := NewBoardHTTPBackend(BoardHTTPConfig{URL: baseURL + "?teamId=team_x&foo=bar"})
		if err != nil {
			t.Fatalf("NewBoardHTTPBackend with non-reserved base query = %v, want nil", err)
		}
		got, err := be.requestURL("/me", nil)
		if err != nil {
			t.Fatalf("requestURL: %v", err)
		}
		want := baseURL + "/me?foo=bar&teamId=team_x"
		if got != want {
			t.Fatalf("requestURL = %q, want %q", got, want)
		}
	})
}
