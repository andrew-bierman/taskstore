package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func newTestOmnigent(t *testing.T, handler http.Handler, actor string) *Omnigent {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	store, err := NewOmnigent(Config{Actor: actor, Omnigent: &OmnigentConfig{URL: srv.URL, ProjectID: "proj-1"}})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestOmnigentConfigHardening(t *testing.T) {
	for name, oc := range map[string]OmnigentConfig{
		"userinfo":       {URL: "http://user:hunter2@127.0.0.1:6767", ProjectID: "p"},
		"dot project":    {ProjectID: ".."},
		"slash project":  {ProjectID: "a/b"},
		"auth header":    {ProjectID: "p", Token: "t", Headers: map[string]string{"authorization": "Bearer other"}},
		"content header": {ProjectID: "p", Headers: map[string]string{"Content-Type": "text/plain"}},
		"blank header":   {ProjectID: "p", Headers: map[string]string{" ": "x"}},
	} {
		_, err := NewOmnigent(Config{Omnigent: &oc})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: err = %v, want ErrInvalidConfig", name, err)
		}
		if err != nil && strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%s: error leaks the URL password: %v", name, err)
		}
	}
	if _, err := NewOmnigent(Config{Omnigent: &OmnigentConfig{ProjectID: "p", Headers: map[string]string{"X-Api-Key": "k", "Authorization": "Basic abc"}}}); err != nil {
		t.Errorf("custom header rejected: %v", err)
	}
}

func TestOmnigentDoesNotFollowRedirects(t *testing.T) {
	followed := false
	store := newTestOmnigent(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/elsewhere" {
			followed = true
			_, _ = w.Write([]byte(`{"id":"t-1"}`))
			return
		}
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	}), "")
	title := "new"
	_, err := store.Update(context.Background(), "t-1", UpdateInput{Title: &title})
	var adapterErr *AdapterError
	if !errors.As(err, &adapterErr) || !strings.Contains(err.Error(), `302: redirect to "/elsewhere"`) {
		t.Fatalf("Update through a redirect: err = %v, want HTTP 302 AdapterError", err)
	}
	if followed {
		t.Fatal("the redirect was followed, turning the PATCH into a GET")
	}
}

func TestOmnigentRejectsPathChangingIDs(t *testing.T) {
	requests := 0
	store := newTestOmnigent(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests++ }), "worker")
	ctx := context.Background()
	for _, id := range []string{"..", ".", "a/b", "a?b", "a#b", "a\nb", `a\b`} {
		for name, err := range map[string]error{
			"Get":        func() error { _, err := store.Get(ctx, id); return err }(),
			"Close":      store.Close(ctx, id, CloseInput{}),
			"Claim":      func() error { _, err := store.Claim(ctx, id); return err }(),
			"AddLabel":   store.AddLabel(ctx, id, "x"),
			"AddComment": store.AddComment(ctx, id, "hi"),
			"Comments":   func() error { _, err := store.Comments(ctx, id); return err }(),
		} {
			if !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("%s(%q): err = %v, want ErrInvalidConfig", name, id, err)
			}
		}
	}
	if requests != 0 {
		t.Fatalf("%d requests were sent for invalid ids", requests)
	}
}

func TestOmnigentRejectsResponsesThatAreNotTheTicket(t *testing.T) {
	body := ""
	store := newTestOmnigent(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(body))
	}), "worker")
	ctx := context.Background()
	for _, body = range []string{"", "{}", "null"} {
		var adapterErr *AdapterError
		if _, err := store.Get(ctx, "t-1"); !errors.As(err, &adapterErr) {
			t.Errorf("Get with body %q: err = %v, want *AdapterError", body, err)
		}
		if _, err := store.Create(ctx, CreateInput{Title: "x"}); !errors.As(err, &adapterErr) {
			t.Errorf("Create with body %q: err = %v, want *AdapterError", body, err)
		}
		// Before the check, {} read as an open, unclaimed ticket and was claimed.
		if _, err := store.Claim(ctx, "t-1"); !errors.As(err, &adapterErr) {
			t.Errorf("Claim with body %q: err = %v, want *AdapterError", body, err)
		}
	}
}

func TestOmnigentPaginationCursorLoop(t *testing.T) {
	requests := 0
	store := newTestOmnigent(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		next := "c1"
		if r.URL.Query().Get("after") == "c1" {
			next = "c2"
		}
		fmt.Fprintf(w, `{"data":[{"id":"t-%d","kind":"comment","payload":{"text":"x"}}],"next_cursor":%q}`, requests, next)
	}), "")
	ctx := context.Background()
	for name, call := range map[string]func() error{
		"List":     func() error { _, err := store.List(ctx, ListQuery{}); return err },
		"Comments": func() error { _, err := store.Comments(ctx, "t-1"); return err },
	} {
		requests = 0
		err := call()
		var adapterErr *AdapterError
		if !errors.As(err, &adapterErr) || !strings.Contains(err.Error(), "repeated cursor") {
			t.Errorf("%s: err = %v, want repeated cursor error", name, err)
		}
		if requests > 4 {
			t.Errorf("%s: %d requests before the loop was detected", name, requests)
		}
	}
}

func TestOmnigentReservedLabels(t *testing.T) {
	fake := newFakeOmnigentServer()
	store := newTestOmnigent(t, fake.handler(), "worker")
	ctx := context.Background()
	for name, err := range map[string]error{
		"steal claim": store.AddLabel(ctx, "t-review", "assignee=mallory"),
		"drop claim":  store.RemoveLabel(ctx, "t-review", "Assignee"),
		"flip status": store.AddLabel(ctx, "t-open", "blocked"),
		"create": func() error {
			_, err := store.Create(ctx, CreateInput{Title: "x", Labels: []string{"priority=0"}})
			return err
		}(),
		"create blank": func() error { _, err := store.Create(ctx, CreateInput{Title: "x", Labels: []string{"=v"}}); return err }(),
	} {
		if !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: err = %v, want ErrInvalidConfig", name, err)
		}
	}
	if got, _ := store.Get(ctx, "t-review"); got.Assignee != "Worker" {
		t.Fatalf("claim changed through the label API: %+v", got)
	}
}

func TestOmnigentReleaseDoesNotReopenClosedTicket(t *testing.T) {
	fake := newFakeOmnigentServer()
	store := newTestOmnigent(t, fake.handler(), "worker")
	ctx := context.Background()
	if _, err := store.Claim(ctx, "t-open"); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(ctx, "t-open", CloseInput{}); err != nil {
		t.Fatal(err)
	}
	if err := store.Release(ctx, "t-open"); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("Release after Close: err = %v, want ErrNotOwner", err)
	}
	if fake.tickets["t-open"].StageID != "done" {
		t.Fatalf("Release reopened the ticket: stage %q", fake.tickets["t-open"].StageID)
	}
}

func TestOmnigentClaimDetectsIgnoredAssignee(t *testing.T) {
	// A server that moves the ticket but does not apply the assignee label.
	stage := "open"
	store := newTestOmnigent(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req omnigentEditRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.StageID != nil {
			stage = *req.StageID
		}
		fmt.Fprintf(w, `{"id":"t-1","project_id":"proj-1","stage_id":%q}`, stage)
	}), "worker")
	if _, err := store.Claim(context.Background(), "t-1"); !errors.Is(err, ErrLostRace) {
		t.Fatalf("Claim: err = %v, want ErrLostRace", err)
	}
	if stage != "open" {
		t.Fatalf("failed claim left the ticket in stage %q with no owner", stage)
	}
}

func TestOmnigentDeferHandling(t *testing.T) {
	past := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	future := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	for value, want := range map[string]Status{past: StatusOpen, future: StatusDeferred, "": StatusDeferred} {
		if got := mapOmnigentStage("open", []omnigentLabel{{Key: "deferred", Value: value}}, false); got != want {
			t.Errorf("deferred=%q: status = %q, want %q", value, got, want)
		}
	}

	var sent omnigentEditRequest
	store := newTestOmnigent(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&sent)
		_, _ = w.Write([]byte(`{"id":"t-1"}`))
	}), "")
	ctx := context.Background()
	until := time.Now().Add(time.Hour)
	for _, status := range []Status{StatusDeferred, StatusOpen} {
		if _, err := store.Update(ctx, "t-1", UpdateInput{Status: &status, DeferUntil: &until}); err != nil {
			t.Fatal(err)
		}
		deferred := 0
		for _, lbl := range sent.AddLabels {
			if lbl.Key == "deferred" && lbl.Value != "" {
				deferred++
			} else if lbl.Key == "deferred" {
				t.Errorf("status %s: empty deferred label sent next to the timestamp", status)
			}
		}
		for _, key := range sent.RemoveLabels {
			if key == "deferred" {
				t.Errorf("status %s: deferred both added and removed", status)
			}
		}
		if deferred != 1 {
			t.Errorf("status %s: %d deferred timestamps sent, want 1", status, deferred)
		}
	}
	status := StatusDeferred
	if _, err := store.Update(ctx, "t-1", UpdateInput{Status: &status, ClearDefer: true}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("deferred + ClearDefer: err = %v, want ErrInvalidConfig", err)
	}
	// The guard must compare after normalization: case and surrounding
	// whitespace variants of "deferred" are the same status.
	for _, raw := range []Status{Status("Deferred"), Status(" DEFERRED "), Status("deferred "), Status(" Deferred")} {
		if _, err := store.Update(ctx, "t-1", UpdateInput{Status: &raw, ClearDefer: true}); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("ClearDefer + status %q: err = %v, want ErrInvalidConfig", string(raw), err)
		}
	}
	// A non-deferred status with ClearDefer is not a conflict.
	open := StatusOpen
	if _, err := store.Update(ctx, "t-1", UpdateInput{Status: &open, ClearDefer: true}); err != nil {
		t.Errorf("ClearDefer + open: err = %v, want nil", err)
	}
}

func TestOmnigentErrorBodyIsTruncated(t *testing.T) {
	store := newTestOmnigent(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(strings.Repeat("<html>", 5000)))
	}), "")
	_, err := store.Get(context.Background(), "t-1")
	if err == nil || len(err.Error()) > 400 {
		t.Fatalf("error length = %d, want a short message", len(fmt.Sprint(err)))
	}
}

// ghHardeningBoard is a one-item board whose item JSON and mutation results
// each test controls. It records the mutations it saw, in order.
type ghHardeningBoard struct {
	t         *testing.T
	item      string
	list      string
	mutations []string
	// fail returns a non-empty gh error message to fail that mutation.
	fail func(mutation string) string
	// onRest handles `gh api repos/...` calls.
	onRest func(args []string, stdin []byte) ([]byte, []byte, int, error)
}

const ghHardeningMeta = `{"data":{"user":{"projectV2":{"id":"PVT_1","fields":{"nodes":[
	{"__typename":"ProjectV2SingleSelectField","id":"FLD_STATUS","name":"Status","options":[
		{"id":"OPT_TODO","name":"Todo"},{"id":"OPT_PROG","name":"In progress"},{"id":"OPT_DONE","name":"Done"}]}]}}}}}`

func ghIssueItem(state, status, assignee string) string {
	assignees := ""
	if assignee != "" {
		assignees = fmt.Sprintf(`{"login":%q}`, assignee)
	}
	return fmt.Sprintf(`{"id":"PVTI_1","type":"ISSUE","project":{"id":"PVT_1"},
		"fieldValues":{"nodes":[{"name":%q,"field":{"id":"FLD_STATUS","name":"Status"}}]},
		"content":{"__typename":"Issue","id":"I_1","number":7,"title":"Task","state":%q,
			"repository":{"nameWithOwner":"acme/repo"},"assignees":{"nodes":[%s]}}}`, status, state, assignees)
}

func (b *ghHardeningBoard) Run(_ context.Context, args []string, stdin []byte) ([]byte, []byte, int, error) {
	if len(args) < 2 || args[1] != "graphql" {
		b.mutations = append(b.mutations, "rest "+args[1])
		if b.onRest != nil {
			return b.onRest(args, stdin)
		}
		return []byte(`{}`), nil, 0, nil
	}
	var req ghProjectsGraphQLRequest
	if err := json.Unmarshal(stdin, &req); err != nil {
		b.t.Fatalf("graphql stdin: %v", err)
	}
	switch {
	case strings.Contains(req.Query, "projectV2(number: $number)"):
		return []byte(ghHardeningMeta), nil, 0, nil
	case strings.Contains(req.Query, "items(first: $first"):
		return []byte(`{"data":{"node":{"items":{"nodes":[` + b.list + `]}}}}`), nil, 0, nil
	case strings.Contains(req.Query, "... on ProjectV2Item {"):
		return []byte(`{"data":{"node":` + b.item + `}}`), nil, 0, nil
	}
	name := strings.TrimSpace(req.Query[strings.Index(req.Query, "{")+1:])
	name = name[:strings.IndexAny(name, "( ")]
	b.mutations = append(b.mutations, name)
	if b.fail != nil {
		if msg := b.fail(name); msg != "" {
			return nil, []byte(msg), 1, nil
		}
	}
	return []byte(`{"data":{}}`), nil, 0, nil
}

func newHardeningGH(t *testing.T, board *ghHardeningBoard, actor, repo string) *GHProjects {
	t.Helper()
	board.t = t
	store, err := NewGHProjects(Config{Actor: actor, GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1, Repo: repo, Runner: board}})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestGHProjectsConfigHardening(t *testing.T) {
	for _, repo := range []string{"a/b?x=1", "{owner}/{repo}", "../user", "a/..", "a/b c", "a/b/c"} {
		_, err := NewGHProjects(Config{GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1, Repo: repo, Runner: &fakeGHProjectsRunner{}}})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("repo %q: err = %v, want ErrInvalidConfig", repo, err)
		}
	}
	if _, err := NewGHProjects(Config{GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1, Repo: "andrew-bierman/task.store_v2", Runner: &fakeGHProjectsRunner{}}}); err != nil {
		t.Errorf("valid repo rejected: %v", err)
	}
	for name, statusMap := range map[string]map[string]Status{
		"unknown status": {"Shipped": "done"},
		"blank option":   {" ": StatusClosed},
	} {
		_, err := NewGHProjects(Config{GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1, StatusMap: statusMap}})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: err = %v, want ErrInvalidConfig", name, err)
		}
	}
}

func TestGHProjectsRejectsItemsFromAnotherProject(t *testing.T) {
	board := &ghHardeningBoard{item: strings.Replace(ghIssueItem("OPEN", "Todo", ""), "PVT_1", "PVT_OTHER", 1)}
	store := newHardeningGH(t, board, "bot", "")
	ctx := context.Background()
	title := "hijacked"
	for name, err := range map[string]error{
		"Get":        func() error { _, err := store.Get(ctx, "PVTI_1"); return err }(),
		"Update":     func() error { _, err := store.Update(ctx, "PVTI_1", UpdateInput{Title: &title}); return err }(),
		"Close":      store.Close(ctx, "PVTI_1", CloseInput{Reason: "done"}),
		"AddComment": store.AddComment(ctx, "PVTI_1", "hi"),
	} {
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("%s: err = %v, want ErrNotFound", name, err)
		}
	}
	if len(board.mutations) != 0 {
		t.Fatalf("another project's item was mutated: %v", board.mutations)
	}
}

func TestGHProjectsListSkipsRedactedAndMapsPullRequests(t *testing.T) {
	board := &ghHardeningBoard{list: `
		{"id":"PVTI_R","type":"REDACTED","content":null},
		{"id":"PVTI_N","type":"ISSUE"},
		{"id":"PVTI_PR","type":"PULL_REQUEST","content":{"__typename":"PullRequest","id":"PR_1","title":"Merged work","state":"MERGED"}},
		{"id":"PVTI_OPEN","type":"PULL_REQUEST","content":{"__typename":"PullRequest","id":"PR_2","title":"Open work","state":"OPEN"}}`}
	store := newHardeningGH(t, board, "", "")
	ctx := context.Background()
	tasks, err := store.List(ctx, ListQuery{IncludeClosed: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 2 || tasks[0].ID != "PVTI_PR" || tasks[0].Status != StatusClosed || tasks[0].Type != "pull_request" || tasks[0].Title != "Merged work" {
		t.Fatalf("List = %+v", tasks)
	}
	ready, err := store.Ready(ctx, ListQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(ready) != 1 || ready[0].ID != "PVTI_OPEN" {
		t.Fatalf("Ready = %+v, want only the open pull request", ready)
	}
}

func TestGHProjectsClaimAssignsBeforeMovingTheCard(t *testing.T) {
	// GitHub ignores the unassignable login, so the item never shows an assignee.
	board := &ghHardeningBoard{item: ghIssueItem("OPEN", "Todo", "")}
	store := newHardeningGH(t, board, "ghost", "")
	if _, err := store.Claim(context.Background(), "PVTI_1"); !errors.Is(err, ErrLostRace) {
		t.Fatalf("Claim: err = %v, want ErrLostRace", err)
	}
	if got := strings.Join(board.mutations, ","); got != "rest repos/acme/repo/issues/7" {
		t.Fatalf("mutations = %q; the card must not move when the assignee did not stick", got)
	}

	// A board that cannot show "in progress" must fail before anyone is assigned.
	board = &ghHardeningBoard{item: ghIssueItem("OPEN", "Todo", "")}
	store, err := NewGHProjects(Config{Actor: "bot", GHProjects: &GHProjectsConfig{
		Owner: "acme", ProjectNumber: 1, Runner: board, StatusMap: map[string]Status{"In progress": StatusBlocked},
	}})
	if err != nil {
		t.Fatal(err)
	}
	board.t = t
	if _, err := store.Claim(context.Background(), "PVTI_1"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Claim without an in-progress option: err = %v, want ErrInvalidConfig", err)
	}
	if len(board.mutations) != 0 {
		t.Fatalf("Claim mutated before validating: %v", board.mutations)
	}
}

func TestGHProjectsReleaseDoesNotReopenClosedIssue(t *testing.T) {
	board := &ghHardeningBoard{item: ghIssueItem("CLOSED", "Done", "bot")}
	store := newHardeningGH(t, board, "bot", "")
	if err := store.Release(context.Background(), "PVTI_1"); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("Release: err = %v, want ErrNotOwner", err)
	}
	if len(board.mutations) != 0 {
		t.Fatalf("Release on a closed issue mutated it: %v", board.mutations)
	}
}

func TestGHProjectsCloseCommentsLast(t *testing.T) {
	board := &ghHardeningBoard{item: ghIssueItem("OPEN", "In progress", "bot")}
	store := newHardeningGH(t, board, "bot", "")
	ctx := context.Background()
	if err := store.Close(ctx, "PVTI_1", CloseInput{Reason: "shipped"}); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(board.mutations, ","); got != "closeIssue,updateProjectV2ItemFieldValue,addComment" {
		t.Fatalf("mutation order = %q", got)
	}

	// When the card cannot be moved, a retry must not find a comment already posted.
	board.mutations = nil
	board.fail = func(mutation string) string {
		if mutation == "updateProjectV2ItemFieldValue" {
			return "gh: something went wrong"
		}
		return ""
	}
	if err := store.Close(ctx, "PVTI_1", CloseInput{Reason: "shipped"}); err == nil {
		t.Fatal("Close succeeded although the status write failed")
	}
	if strings.Contains(strings.Join(board.mutations, ","), "addComment") {
		t.Fatalf("comment posted before the close finished: %v", board.mutations)
	}
}

func TestGHProjectsCreateFailureModes(t *testing.T) {
	ctx := context.Background()

	// A response without an item id must not flow into the field writes.
	draft := &ghHardeningBoard{}
	store := newHardeningGH(t, draft, "", "")
	var adapterErr *AdapterError
	if _, err := store.Create(ctx, CreateInput{Title: "x"}); !errors.As(err, &adapterErr) {
		t.Fatalf("Create without item id: err = %v, want *AdapterError", err)
	}
	if got := strings.Join(draft.mutations, ","); got != "addProjectV2DraftIssue" {
		t.Fatalf("mutations after a missing item id = %q", got)
	}

	// The issue was filed but could not be added: the error must name it.
	repo := &ghHardeningBoard{
		onRest: func([]string, []byte) ([]byte, []byte, int, error) {
			return []byte(`{"node_id":"I_9","html_url":"https://github.com/acme/repo/issues/9"}`), nil, 0, nil
		},
		fail: func(string) string { return "gh: boom" },
	}
	store = newHardeningGH(t, repo, "", "acme/repo")
	_, err := store.Create(ctx, CreateInput{Title: "x"})
	if err == nil || !strings.Contains(err.Error(), "https://github.com/acme/repo/issues/9") {
		t.Fatalf("Create: err = %v, want the orphaned issue URL", err)
	}
}

func TestGHProjectsReportsBothOwnerLookups(t *testing.T) {
	runner := &fakeGHProjectsRunner{fn: func(_ []string, stdin []byte) ([]byte, []byte, int, error) {
		if strings.Contains(string(stdin), "user(login") {
			return []byte(`{"data":{"user":{"projectV2":null}}}`), nil, 0, nil
		}
		return nil, []byte("gh: Could not resolve to an Organization with the login of 'acme'."), 1, nil
	}}
	store, err := NewGHProjects(Config{GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 99, Runner: runner}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.Capabilities(context.Background())
	if !errors.Is(err, ErrNotFound) || !strings.Contains(err.Error(), "as user") || !strings.Contains(err.Error(), "Organization") {
		t.Fatalf("Capabilities: err = %v, want both lookups reported", err)
	}
}
