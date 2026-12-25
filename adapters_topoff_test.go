package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestGHProjectsErrorMapping(t *testing.T) {
	for _, tc := range []struct {
		errType, msg string
		want         error // nil means an *AdapterError
	}{
		{"", "gh: Could not resolve to a User with the login of 'acme'.", ErrNotFound},
		{"", "gh: Not Found (HTTP 404)", ErrNotFound},
		{"NOT_FOUND", "gone", ErrNotFound},
		{"FORBIDDEN", "nope", ErrNotOwner},
		{"", "gh: Resource not accessible by integration", ErrNotOwner},
		{"", "gh: API rate limit exceeded (HTTP 403)", nil},
		{"", "could not resolve host: api.github.com", nil},
		{"", "failed on issue 4040", nil},
	} {
		err := mapGHError("gh_cli", tc.errType, tc.msg)
		var adapterErr *AdapterError
		if tc.want == nil && !errors.As(err, &adapterErr) {
			t.Errorf("%q: err = %v, want *AdapterError", tc.msg, err)
		}
		if tc.want != nil && !errors.Is(err, tc.want) {
			t.Errorf("%q: err = %v, want %v", tc.msg, err, tc.want)
		}
	}
}

func TestGHProjectsOrganizationFallback(t *testing.T) {
	runner := &fakeGHProjectsRunner{fn: func(_ []string, stdin []byte) ([]byte, []byte, int, error) {
		if strings.Contains(string(stdin), "user(login") {
			return nil, []byte("gh: Could not resolve to a User with the login of 'acme'."), 1, nil
		}
		return []byte(`{"data":{"organization":{"projectV2":{"id":"PVT_1","fields":{"nodes":[]}}}}}`), nil, 0, nil
	}}
	store, err := NewGHProjects(Config{GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1, Runner: runner}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Capabilities(context.Background()); err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
}

func TestGHProjectsStatusOptionResolution(t *testing.T) {
	store, err := NewGHProjects(Config{GHProjects: &GHProjectsConfig{
		Owner: "acme", ProjectNumber: 1, Runner: &fakeGHProjectsRunner{}, StatusMap: map[string]Status{"Shipped": StatusClosed},
	}})
	if err != nil {
		t.Fatal(err)
	}
	meta := &ghProjectsMeta{StatusFieldID: "F", StatusOptions: map[string]ghProjectsFieldOption{
		"backlog": {ID: "B"}, "shipped": {ID: "S"},
	}}
	if opt, ok := store.resolveStatusOption(meta, StatusClosed); !ok || opt.ID != "S" {
		t.Errorf("closed = %+v, %v; want the StatusMap option", opt, ok)
	}
	// Backlog reads back as open, so it must not stand in for deferred.
	if err := store.checkStatusOption(meta, StatusDeferred); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("deferred err = %v, want ErrInvalidConfig", err)
	}
}

func TestGHProjectsRejectsUnwritableFieldsBeforeMutating(t *testing.T) {
	runner := &fakeGHProjectsRunner{fn: func(_ []string, stdin []byte) ([]byte, []byte, int, error) {
		body := string(stdin)
		switch {
		case strings.Contains(body, "mutation"):
			t.Errorf("unexpected mutation: %s", body)
		case strings.Contains(body, "projectV2(number"):
			return []byte(`{"data":{"user":{"projectV2":{"id":"PVT_1","fields":{"nodes":[{"id":"F","name":"Status","options":[{"id":"R","name":"Ready"}]}]}}}}}`), nil, 0, nil
		}
		return []byte(`{"data":{"node":{"id":"PVTI_1","content":{"__typename":"DraftIssue","id":"DI_1","title":"d"}}}}`), nil, 0, nil
	}}
	store, err := NewGHProjects(Config{Actor: "me", GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1, Runner: runner}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	title, who, prio, done, when := "new", "me", 1, StatusClosed, time.Now()
	for name, tc := range map[string]struct {
		in   UpdateInput
		want error
	}{
		"defer":          {UpdateInput{DeferUntil: &when}, ErrUnsupported},
		"clear defer":    {UpdateInput{ClearDefer: true}, ErrUnsupported},
		"priority":       {UpdateInput{Title: &title, Priority: &prio}, ErrUnsupported},
		"draft assignee": {UpdateInput{Title: &title, Assignee: &who}, ErrUnsupported},
		"missing option": {UpdateInput{Title: &title, Status: &done}, ErrInvalidConfig},
	} {
		if _, err := store.Update(ctx, "PVTI_1", tc.in); !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", name, err, tc.want)
		}
	}
	if _, err := store.Create(ctx, CreateInput{Title: "x", Labels: []string{"a"}}); !errors.Is(err, ErrUnsupported) {
		t.Errorf("draft labels: err = %v, want ErrUnsupported", err)
	}
	if _, err := store.Create(ctx, CreateInput{Title: "x", Priority: &prio}); !errors.Is(err, ErrUnsupported) {
		t.Errorf("create priority: err = %v, want ErrUnsupported", err)
	}
	if err := store.Close(ctx, "PVTI_1", CloseInput{}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("close without done option: err = %v, want ErrInvalidConfig", err)
	}
}

func TestGHProjectsLoginsAndLabelRemoval(t *testing.T) {
	var deleted string
	runner := &fakeGHProjectsRunner{fn: func(args []string, _ []byte) ([]byte, []byte, int, error) {
		if args[1] != "graphql" {
			deleted = args[1]
			return nil, []byte("gh: Label does not exist (HTTP 404)"), 1, nil
		}
		return []byte(`{"data":{"node":{"id":"PVTI_1","content":{"__typename":"Issue","id":"I","number":7,
			"repository":{"nameWithOwner":"acme/repo"},"assignees":{"nodes":[{"login":"Octo"}]}}}}}`), nil, 0, nil
	}}
	store, err := NewGHProjects(Config{Actor: "octo", GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1, Runner: runner}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := store.RemoveLabel(ctx, "PVTI_1", "area/api #1"); err != nil {
		t.Fatalf("RemoveLabel absent: %v", err)
	}
	if want := "repos/acme/repo/issues/7/labels/area%2Fapi%20%231"; deleted != want {
		t.Errorf("endpoint = %q, want %q", deleted, want)
	}
	// Logins are case-insensitive: "Octo" is the actor "octo".
	if err := store.Close(ctx, "PVTI_1", CloseInput{IfAssignee: "someone"}); !errors.Is(err, ErrLostRace) {
		t.Errorf("Close other assignee: err = %v, want ErrLostRace", err)
	}
	if _, err := store.Claim(ctx, "PVTI_1"); errors.Is(err, ErrLostRace) {
		t.Errorf("Claim by same login: %v", err)
	}
}

func TestGHProjectsClaimDetectsIgnoredAssignee(t *testing.T) {
	runner := &fakeGHProjectsRunner{fn: func(args []string, stdin []byte) ([]byte, []byte, int, error) {
		if strings.Contains(string(stdin), "projectV2(number") {
			return []byte(`{"data":{"user":{"projectV2":{"id":"PVT_1","fields":{"nodes":[{"id":"F","name":"Status","options":[{"id":"P","name":"In progress"}]}]}}}}}`), nil, 0, nil
		}
		var req ghProjectsGraphQLRequest
		if args[1] != "graphql" || json.Unmarshal(stdin, &req) != nil || strings.Contains(req.Query, "mutation") {
			return []byte(`{"data":{}}`), nil, 0, nil
		}
		return []byte(`{"data":{"node":{"id":"PVTI_1","content":{"__typename":"Issue","id":"I","number":7,"repository":{"nameWithOwner":"acme/repo"}}}}}`), nil, 0, nil
	}}
	store, err := NewGHProjects(Config{Actor: "ghost", GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1, Runner: runner}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Claim(context.Background(), "PVTI_1"); !errors.Is(err, ErrLostRace) {
		t.Fatalf("Claim err = %v, want ErrLostRace", err)
	}
}

func TestOmnigentBlankIDAndURLValidation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request: %s %s", r.Method, r.URL)
	}))
	defer srv.Close()
	store, err := NewOmnigent(Config{Omnigent: &OmnigentConfig{URL: srv.URL, ProjectID: "p"}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	_, commentsErr := store.Comments(ctx, " ")
	for name, err := range map[string]error{
		"Close":       store.Close(ctx, "", CloseInput{}),
		"AddLabel":    store.AddLabel(ctx, "", "a"),
		"RemoveLabel": store.RemoveLabel(ctx, "", "a"),
		"AddComment":  store.AddComment(ctx, "", "a"),
		"Comments":    commentsErr,
	} {
		if !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s err = %v, want ErrInvalidConfig", name, err)
		}
	}
	for _, u := range []string{"http://host?x=1", "http://host#frag"} {
		if _, err := NewOmnigent(Config{Omnigent: &OmnigentConfig{URL: u, ProjectID: "p"}}); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s err = %v, want ErrInvalidConfig", u, err)
		}
	}
}
