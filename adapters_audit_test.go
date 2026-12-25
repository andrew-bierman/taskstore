package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// ---- gh-projects ----

// TestGHProjectsClassifiesRealSubprocessFailures drives the real runner. An
// injected one cannot return what os/exec does for a non-zero exit: an exit
// code and an error.
func TestGHProjectsClassifiesRealSubprocessFailures(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses a shell script")
	}
	dir := t.TempDir()
	meta := strings.Replace(strings.Join(strings.Fields(ghHardeningMeta), " "), `"user"`, `"organization"`, 1)
	script := `#!/bin/sh
case "$*" in
*DELETE*) echo "gh: Label does not exist (HTTP 404)" >&2; exit 1;;
*POST*) echo "gh: API rate limit exceeded (HTTP 403)" >&2; exit 1;;
esac
body=$(cat)
case "$body" in
*"user(login"*) echo "gh: Could not resolve to a User with the login of 'acme'." >&2; exit 1;;
*"organization(login"*) echo '` + meta + `';;
*PVTI_1*) echo '{"data":{"node":` + strings.Join(strings.Fields(ghIssueItem("OPEN", "Todo", "")), " ") + `}}';;
*) echo "gh: Could not resolve to a node with the global id of 'missing'" >&2; exit 1;;
esac
`
	bin := filepath.Join(dir, "gh")
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	store, err := NewGHProjects(Config{Path: dir, Binary: bin, Timeout: 20 * time.Second,
		GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := store.Capabilities(ctx); err != nil {
		t.Fatalf("organization-owned project: %v", err)
	}
	if _, err := store.Get(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get(missing) = %v, want ErrNotFound", err)
	}
	if err := store.RemoveLabel(ctx, "PVTI_1", "absent"); err != nil {
		t.Fatalf("RemoveLabel(absent) = %v, want a no-op", err)
	}
	if err := store.AddLabel(ctx, "PVTI_1", "x"); err == nil || errors.Is(err, ErrNotOwner) || !strings.Contains(err.Error(), "rate limit") {
		t.Fatalf("rate limited AddLabel = %v", err)
	}

	_, err = NewGHProjects(Config{Binary: filepath.Join(dir, "absent"), GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1}})
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing gh binary = %v, want ErrInvalidConfig", err)
	}
}

func TestGHProjectsRemoveLabelEscapesPlaceholders(t *testing.T) {
	board := &ghHardeningBoard{item: ghIssueItem("OPEN", "Todo", "")}
	if err := newHardeningGH(t, board, "bot", "").RemoveLabel(context.Background(), "PVTI_1", "area:repo"); err != nil {
		t.Fatal(err)
	}
	if want := []string{"rest repos/acme/repo/issues/7/labels/area%3Arepo"}; !slices.Equal(board.mutations, want) {
		t.Fatalf("calls = %q, want %q", board.mutations, want)
	}
}

func TestGHProjectsClaimLostWhileMovingTheCard(t *testing.T) {
	board := &ghHardeningBoard{item: ghIssueItem("OPEN", "Todo", "")}
	board.onRest = func([]string, []byte) ([]byte, []byte, int, error) {
		board.item = ghIssueItem("OPEN", "Todo", "bot")
		return []byte(`{}`), nil, 0, nil
	}
	board.fail = func(string) string {
		board.item = ghIssueItem("OPEN", "In progress", "rival")
		return ""
	}
	_, err := newHardeningGH(t, board, "bot", "").Claim(context.Background(), "PVTI_1")
	var lost *LostRaceError
	if !errors.As(err, &lost) || lost.Owner != "rival" {
		t.Fatalf("Claim = %v, want a race lost to rival", err)
	}
}

func TestGHProjectsRejectsWritesThatWouldDoNothing(t *testing.T) {
	ctx := context.Background()
	title, open := "New", StatusOpen
	pr := strings.Replace(ghIssueItem("MERGED", "Done", ""), `"Issue"`, `"PullRequest"`, 1)
	redacted := `{"id":"PVTI_1","type":"REDACTED","project":{"id":"PVT_1"}}`
	for name, tc := range map[string]struct {
		item  string
		input UpdateInput
	}{
		"pull request title": {pr, UpdateInput{Title: &title}},
		"pull request body":  {pr, UpdateInput{Description: &title}},
		"reopen merged":      {pr, UpdateInput{Status: &open}},
		"redacted title":     {redacted, UpdateInput{Title: &title}},
	} {
		board := &ghHardeningBoard{item: tc.item}
		if _, err := newHardeningGH(t, board, "", "").Update(ctx, "PVTI_1", tc.input); !errors.Is(err, ErrUnsupported) {
			t.Errorf("%s: err = %v, want ErrUnsupported", name, err)
		}
		if len(board.mutations) != 0 {
			t.Errorf("%s: mutations = %q", name, board.mutations)
		}
	}

	board := &ghHardeningBoard{}
	if _, err := newHardeningGH(t, board, "", "").Create(ctx, CreateInput{Title: "x", Type: "bug"}); !errors.Is(err, ErrUnsupported) || len(board.mutations) != 0 {
		t.Errorf("Create with a type: err = %v, mutations = %q", err, board.mutations)
	}

	// Without a status field nothing can record that a draft is closed.
	board = &ghHardeningBoard{t: t, item: strings.Replace(ghIssueItem("", "Todo", ""), `"Issue"`, `"DraftIssue"`, 1)}
	store, err := NewGHProjects(Config{GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1, StatusField: "Stage", Runner: board}})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(ctx, "PVTI_1", CloseInput{}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("Close without a status field = %v, want ErrInvalidConfig", err)
	}
}

func TestGHProjectsPartialCreateNamesWhatExists(t *testing.T) {
	ctx := context.Background()
	rest := func([]string, []byte) ([]byte, []byte, int, error) {
		return []byte(`{"node_id":"I_9","html_url":"https://github.com/acme/repo/issues/9"}`), nil, 0, nil
	}
	board := &ghHardeningBoard{onRest: rest, fail: func(m string) string {
		if m == "addProjectV2ItemById" {
			return "gh: Resource not accessible"
		}
		return ""
	}}
	_, err := newHardeningGH(t, board, "", "acme/repo").Create(ctx, CreateInput{Title: "x"})
	if err == nil || !strings.Contains(err.Error(), "issues/9") || board.mutations[len(board.mutations)-1] != "closeIssue" {
		t.Fatalf("err = %v, mutations = %q; want the orphaned issue named and closed", err, board.mutations)
	}

	runner := &fakeGHBoard{t: t, items: map[string]*fakeGHBoardItem{}}
	failing := &fakeGHProjectsRunner{fn: func(args []string, stdin []byte) ([]byte, []byte, int, error) {
		if strings.Contains(string(stdin), "updateProjectV2ItemFieldValue") {
			return nil, []byte("gh: API rate limit exceeded"), 1, nil
		}
		return runner.Run(ctx, args, stdin)
	}}
	store, err := NewGHProjects(Config{GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1, Runner: failing}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Create(ctx, CreateInput{Title: "x"}); err == nil || !strings.Contains(err.Error(), "PVTI_1") {
		t.Fatalf("err = %v, want it to name PVTI_1", err)
	}
}

func TestGHProjectsMapping(t *testing.T) {
	store := newHardeningGH(t, &ghHardeningBoard{}, "", "")
	for column, want := range map[string]Status{
		"To do": StatusOpen, "In-Progress": StatusInProgress, "in_review": StatusNeedsHuman,
		"needs_human": StatusNeedsHuman, "Cancelled": StatusClosed, "canceled": StatusClosed, "": StatusOpen,
	} {
		if got := store.mapGHProjectsStatus(column, nil); got != want {
			t.Errorf("column %q = %q, want %q", column, got, want)
		}
	}
	todo := ghProjectsFieldOption{ID: "OPT", Name: "To do"}
	if got, ok := store.resolveStatusOption(&ghProjectsMeta{StatusOptions: map[string]ghProjectsFieldOption{"to do": todo}}, StatusOpen); !ok || got != todo {
		t.Errorf("open on a To do board = %+v, %v", got, ok)
	}
	for name, want := range map[string]int{"P2 - Low": 2, "p1: high": 1, "3 (later)": 3, "P0": 0} {
		if got, ok := parseGHPriority(name); !ok || got != want {
			t.Errorf("priority %q = %d, %v, want %d", name, got, ok, want)
		}
	}
	if _, ok := parseGHPriority("Low"); ok {
		t.Error(`priority "Low" parsed as a number`)
	}

	item := ghProjectsItem{CreatedAt: "2026-12-20T00:00:00Z", UpdatedAt: "2026-12-21T00:00:00Z",
		Content: &ghProjectsItemContent{CreatedAt: "2024-01-01T00:00:00Z", UpdatedAt: "2026-12-24T00:00:00Z"}}
	got := store.itemToTask(item)
	if got.CreatedAt.Year() != 2024 || got.UpdatedAt.Day() != 24 {
		t.Errorf("times = %v, %v; want the issue's", got.CreatedAt, got.UpdatedAt)
	}
	item.Content.UpdatedAt = "2025-01-01T00:00:00Z"
	if got := store.itemToTask(item); got.UpdatedAt.Day() != 21 {
		t.Errorf("UpdatedAt = %v, want the later card time", got.UpdatedAt)
	}
}

func TestGHProjectsRefetchesOptionsAddedLater(t *testing.T) {
	board := &fakeGHBoard{t: t, items: map[string]*fakeGHBoardItem{}}
	id := board.add("Task", "OPT_TODO")
	metaCalls := 0
	runner := &fakeGHProjectsRunner{fn: func(args []string, stdin []byte) ([]byte, []byte, int, error) {
		out, errOut, code, err := board.Run(context.Background(), args, stdin)
		if strings.Contains(string(stdin), "projectV2(number: $number)") {
			if metaCalls++; metaCalls > 1 {
				out = []byte(strings.Replace(string(out), `"options":[`, `"options":[{"id":"OPT_BLOCK","name":"Blocked"},`, 1))
			}
		}
		return out, errOut, code, err
	}}
	store, err := NewGHProjects(Config{GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1, Runner: runner}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.List(context.Background(), ListQuery{}); err != nil {
		t.Fatal(err)
	}
	blocked := StatusBlocked
	if _, err := store.Update(context.Background(), id, UpdateInput{Status: &blocked}); err != nil {
		t.Fatalf("Update to an option added after the first call: %v", err)
	}
	if board.items[id].option != "OPT_BLOCK" || metaCalls != 2 {
		t.Fatalf("option = %q after %d metadata calls", board.items[id].option, metaCalls)
	}
}

// ---- omnigent ----

func TestOmnigentRemoveLabelMatchesValue(t *testing.T) {
	fake := newFakeOmnigentServer()
	fake.tickets["t-open"].Labels = []omnigentLabel{{Key: "area", Value: "ui"}}
	store := newTestOmnigent(t, fake.handler(), "bot")
	ctx := context.Background()
	for _, tc := range []struct {
		remove string
		left   int
	}{{"area=api", 1}, {"area=ui", 0}} {
		if err := store.RemoveLabel(ctx, "t-open", tc.remove); err != nil {
			t.Fatal(err)
		}
		if got, _ := store.Get(ctx, "t-open"); len(got.Labels) != tc.left {
			t.Fatalf("after removing %q: labels = %q", tc.remove, got.Labels)
		}
	}
}

func TestOmnigentClaimRefusesPendingQuestion(t *testing.T) {
	fake := newFakeOmnigentServer()
	fake.tickets["t-open"].Ask = json.RawMessage(`{"text":"which db?"}`)
	store := newTestOmnigent(t, fake.handler(), "bot")
	if _, err := store.Claim(context.Background(), "t-open"); !errors.Is(err, ErrLostRace) {
		t.Fatalf("Claim = %v, want ErrLostRace", err)
	}
	if tk := fake.tickets["t-open"]; tk.StageID != "open" || hasOmnigentLabel(tk.Labels, "assignee") {
		t.Fatalf("refused claim changed the ticket: %+v", tk)
	}
}

func TestOmnigentStatusRoundTripsFromEveryLabel(t *testing.T) {
	for _, start := range []string{"blocked", "needs-human", "deferred"} {
		for _, want := range []Status{StatusOpen, StatusInProgress, StatusBlocked, StatusDeferred, StatusNeedsHuman, StatusClosed} {
			fake := newFakeOmnigentServer()
			fake.tickets["t-open"].Labels = []omnigentLabel{{Key: start}}
			got, err := newTestOmnigent(t, fake.handler(), "bot").Update(context.Background(), "t-open", UpdateInput{Status: &want})
			if err != nil || got.Status != want {
				t.Errorf("%s label, set %s: got %s, %v", start, want, got.Status, err)
			}
		}
	}
}

func TestOmnigentRejectsResponsesThatAreNotAList(t *testing.T) {
	ctx := context.Background()
	for _, body := range []string{"", "null", "{}", `{"detail":"starting"}`, `{"data":[{}]}`} {
		store := newTestOmnigent(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) }), "bot")
		_, listErr := store.List(ctx, ListQuery{})
		_, readyErr := store.Ready(ctx, ListQuery{})
		errs := []error{listErr, readyErr}
		if !strings.Contains(body, "data") {
			_, commentsErr := store.Comments(ctx, "t-1")
			errs = append(errs, commentsErr)
		}
		for _, err := range errs {
			var ae *AdapterError
			if !errors.As(err, &ae) || ae.Category != "omnigent_response" {
				t.Errorf("body %q: err = %v, want an omnigent_response error", body, err)
			}
		}
	}
}

func TestOmnigentURLWithBareQueryIsRejected(t *testing.T) {
	_, err := NewOmnigent(Config{Omnigent: &OmnigentConfig{URL: "http://host?", ProjectID: "p"}})
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("err = %v, want ErrInvalidConfig", err)
	}
}

func TestHugeMaxOutputBytesDoesNotTruncate(t *testing.T) {
	ctx := context.Background()
	omniSrv := httptest.NewServer(newFakeOmnigentServer().handler())
	defer omniSrv.Close()
	mem := newMemBoardBackend()
	boardSrv := newFakeBoardHTTPServer(t, mem, "t", "", "")
	defer boardSrv.Close()

	omni, err := NewOmnigent(Config{MaxOutputBytes: math.MaxInt, Omnigent: &OmnigentConfig{URL: omniSrv.URL, ProjectID: "proj-1"}})
	if err != nil {
		t.Fatal(err)
	}
	board, err := NewBoard(Config{MaxOutputBytes: math.MaxInt, Board: &BoardConfig{URL: boardSrv.URL + "/api/board", Token: "t"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := board.Create(ctx, CreateInput{Title: "x"}); err != nil {
		t.Fatal(err)
	}
	for name, store := range map[string]TaskStore{"omnigent": omni, "board": board} {
		if tasks, err := store.List(ctx, ListQuery{}); err != nil || len(tasks) == 0 {
			t.Errorf("%s: %d tasks, %v", name, len(tasks), err)
		}
	}
}

// ---- board ----

func newMemBoard(t *testing.T, backend BoardBackend) *Board {
	t.Helper()
	board, err := NewBoardWithBackend(backend, Config{Actor: "w", Board: &BoardConfig{Channel: "tasks"}})
	if err != nil {
		t.Fatal(err)
	}
	return board
}

func mustCreate(t *testing.T, store TaskStore, input CreateInput) Task {
	t.Helper()
	task, err := store.Create(context.Background(), input)
	if err != nil {
		t.Fatalf("Create(%+v): %v", input, err)
	}
	return task
}

func TestBoardRemoveLabelRemovesOnlyThatLabel(t *testing.T) {
	ctx := context.Background()
	mem := newMemBoardBackend()
	board := newMemBoard(t, mem.forActor("w"))
	task := mustCreate(t, board, CreateInput{Title: "x", Labels: []string{"env=staging", "bare"}})
	// A label another client set without a value reads back as a bare tag.
	if err := mem.forActor("w").UpdateLabels(ctx, task.ID, BoardLabelRequest{Set: map[string]string{"urgent": ""}}); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		remove string
		want   []string
	}{
		{"env=prod", []string{"bare", "env=staging", "urgent"}},
		{"urgent", []string{"bare", "env=staging"}},
		{"bare", []string{"env=staging"}},
		{"env=staging", nil},
	} {
		if err := board.RemoveLabel(ctx, task.ID, step.remove); err != nil {
			t.Fatalf("RemoveLabel(%q): %v", step.remove, err)
		}
		if got, _ := board.Get(ctx, task.ID); !slices.Equal(got.Labels, step.want) {
			t.Fatalf("after removing %q: %q, want %q", step.remove, got.Labels, step.want)
		}
	}
	if err := mapBoardError("1", &BoardAPIError{Status: 409, Code: "label_conflict"}); !errors.Is(err, ErrLostRace) {
		t.Fatalf("label_conflict = %v, want ErrLostRace", err)
	}
	if _, err := board.Create(ctx, CreateInput{Title: "x", Labels: []string{"env=a", "env=b"}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Create with two values for one key = %v, want ErrInvalidConfig", err)
	}
	mustCreate(t, board, CreateInput{Title: "x", Labels: []string{"env=a", "env=a"}})
}

func TestBoardClaimIsReturnedWhenItCannotBeStored(t *testing.T) {
	mem := newMemBoardBackend()
	claims := newFakeBoardClaimStore()
	claims.setErr = errClaimStoreDown
	board := newClaimStoreBoard(t, mem, claims, "w")
	task := mustCreate(t, board, CreateInput{Title: "x"})
	if _, err := board.Claim(context.Background(), task.ID); !errors.Is(err, errClaimStoreDown) {
		t.Fatalf("Claim = %v", err)
	}
	if got, _ := board.Get(context.Background(), task.ID); got.Status != StatusOpen {
		t.Fatalf("task left %s with nobody able to release it", got.Status)
	}
}

// strictBoardBackend adds two server rules the in-memory backend leaves out:
// a blocked task cannot be blocked again, and a claim repeated with its own
// token returns the claim already granted. loseClaims drops that many claim
// responses after the claim was made.
type strictBoardBackend struct {
	BoardBackend
	loseClaims int
	granted    map[string]BoardClaimResponse
}

func (s *strictBoardBackend) BlockTask(ctx context.Context, id string, req BoardBlockRequest) (BoardMessage, error) {
	if th, err := s.GetThread(ctx, id, BoardThreadQuery{Limit: 1}); err == nil && th.Message.Task.State == "blocked" {
		return BoardMessage{}, &BoardAPIError{Status: 409, Code: "task_blocked", Message: "held already"}
	}
	return s.BoardBackend.BlockTask(ctx, id, req)
}

func (s *strictBoardBackend) ClaimTask(ctx context.Context, id string, req BoardClaimRequest) (BoardClaimResponse, error) {
	if len(req.Token) != 43 {
		return BoardClaimResponse{}, &BoardAPIError{Status: 400, Code: "invalid_request", Message: "a claim token is 43 characters"}
	}
	resp, ok := s.granted[id+req.Token]
	if !ok {
		var err error
		if resp, err = s.BoardBackend.ClaimTask(ctx, id, req); err != nil {
			return resp, err
		}
		if s.granted == nil {
			s.granted = map[string]BoardClaimResponse{}
		}
		s.granted[id+req.Token] = resp
	}
	if s.loseClaims > 0 {
		s.loseClaims--
		return BoardClaimResponse{}, &AdapterError{Category: "board_api", Cause: errors.New("unexpected EOF")}
	}
	return resp, nil
}

func TestBoardClaimRecoversFromLostResponse(t *testing.T) {
	ctx := context.Background()
	mem := newMemBoardBackend()
	board := newMemBoard(t, &strictBoardBackend{BoardBackend: mem.forActor("w"), loseClaims: 1})
	task := mustCreate(t, board, CreateInput{Title: "x"})
	if _, err := board.Claim(ctx, task.ID); err == nil {
		t.Fatal("first Claim should report the lost response")
	}
	if _, err := newMemBoard(t, mem.forActor("rival")).Claim(ctx, task.ID); !errors.Is(err, ErrLostRace) {
		t.Fatalf("rival Claim = %v, want ErrLostRace", err)
	}
	if _, err := board.Claim(ctx, task.ID); err != nil {
		t.Fatalf("second Claim: %v", err)
	}
	if err := board.Release(ctx, task.ID); err != nil {
		t.Fatalf("Release: %v", err)
	}
}

func TestBoardUpdateStatusTransitions(t *testing.T) {
	ctx := context.Background()
	board := newMemBoard(t, &strictBoardBackend{BoardBackend: newMemBoardBackend().forActor("w")})
	set := func(id string, input UpdateInput, want Status) Task {
		t.Helper()
		got, err := board.Update(ctx, id, input)
		if err != nil || got.Status != want {
			t.Fatalf("Update = %s, %v, want %s", got.Status, err, want)
		}
		return got
	}
	open, progress, blocked, human := StatusOpen, StatusInProgress, StatusBlocked, StatusNeedsHuman

	held := mustCreate(t, board, CreateInput{Title: "x"})
	for _, st := range []*Status{&blocked, &blocked, &human, &human, &blocked, &open, &progress, &human} {
		set(held.ID, UpdateInput{Status: st}, *st)
	}

	// The holder may say in_progress again, and still holds the claim after.
	claimed := mustCreate(t, board, CreateInput{Title: "x"})
	if _, err := board.Claim(ctx, claimed.ID); err != nil {
		t.Fatal(err)
	}
	title := "renamed"
	if got := set(claimed.ID, UpdateInput{Title: &title, Status: &progress}, progress); got.Title != title {
		t.Fatalf("title = %q", got.Title)
	}
	if err := board.Release(ctx, claimed.ID); err != nil {
		t.Fatalf("Release after a repeated in_progress: %v", err)
	}

	later := time.Now().Add(time.Hour)
	deferred := mustCreate(t, board, CreateInput{Title: "x"})
	set(deferred.ID, UpdateInput{DeferUntil: &later}, StatusDeferred)
	set(deferred.ID, UpdateInput{Status: &open}, StatusOpen)
	set(deferred.ID, UpdateInput{Status: &open, DeferUntil: &later}, StatusDeferred)
}

func TestBoardWritesRefuseMessagesThatAreNotTasks(t *testing.T) {
	ctx := context.Background()
	mem := newMemBoardBackend()
	board := newMemBoard(t, mem.forActor("w"))
	id := mustCreate(t, board, CreateInput{Title: "chat"}).ID
	mem.mu.Lock()
	mem.tasks[id].root.Task = nil
	before := len(mem.tasks[id].root.Labels)
	mem.mu.Unlock()
	priority := 1
	for name, err := range map[string]error{
		"AddLabel":    board.AddLabel(ctx, id, "x"),
		"RemoveLabel": board.RemoveLabel(ctx, id, "x"),
		"SetMetadata": board.SetMetadata(ctx, id, "k", "v"),
		"AddComment":  board.AddComment(ctx, id, "hi"),
		"Update":      func() error { _, err := board.Update(ctx, id, UpdateInput{Priority: &priority}); return err }(),
	} {
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("%s = %v, want ErrNotFound", name, err)
		}
	}
	if th := mem.tasks[id]; len(th.root.Labels) != before || len(th.replies) != 0 {
		t.Errorf("message changed: %+v", th.root)
	}
}

func TestBoardTitleIsTheFirstLine(t *testing.T) {
	if title, desc := splitBoardTaskText("Fix\n- step 1\n\nmore"); title != "Fix" || desc != "- step 1\n\nmore" {
		t.Fatalf("split = %q, %q", title, desc)
	}
	if title, desc := splitBoardTaskText(formatBoardTaskText("a\r\nb", "body")); title != "a b" || desc != "body" {
		t.Fatalf("round trip = %q, %q", title, desc)
	}
}

func TestBoardHTTPRejectsIncompleteSuccess(t *testing.T) {
	ctx := context.Background()
	for _, body := range []string{`{}`, `null`, `{"error":{"code":"internal"}}`} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) }))
		be, err := NewBoardHTTPBackend(BoardHTTPConfig{URL: srv.URL, Token: "t"})
		if err != nil {
			t.Fatal(err)
		}
		calls := map[string]func() error{
			"ListTasks":    func() error { _, err := be.ListTasks(ctx, BoardTasksQuery{}); return err },
			"GetThread":    func() error { _, err := be.GetThread(ctx, "1", BoardThreadQuery{}); return err },
			"CreateTask":   func() error { _, err := be.CreateTask(ctx, BoardCreateTaskRequest{}); return err },
			"PostReply":    func() error { _, err := be.PostReply(ctx, "1", BoardReplyRequest{}); return err },
			"ClaimTask":    func() error { _, err := be.ClaimTask(ctx, "1", BoardClaimRequest{}); return err },
			"RenewTask":    func() error { _, err := be.RenewTask(ctx, "1", BoardRenewRequest{}); return err },
			"ReleaseTask":  func() error { _, err := be.ReleaseTask(ctx, "1", BoardReleaseRequest{}); return err },
			"CompleteTask": func() error { _, err := be.CompleteTask(ctx, "1", BoardCompleteRequest{}); return err },
			"EditMessage":  func() error { return be.EditMessage(ctx, "1", BoardEditRequest{}) },
			"UpdateLabels": func() error { return be.UpdateLabels(ctx, "1", BoardLabelRequest{}) },
		}
		for name, call := range calls {
			var ae *AdapterError
			if err := call(); !errors.As(err, &ae) {
				t.Errorf("%s with body %s = %v, want *AdapterError", name, body, err)
			}
		}
		srv.Close()
	}
}

func TestBoardHTTPErrorClassification(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		status   int
		body     string
		notFound bool
	}{
		{404, "<html>no such page</html>", false},
		{404, `{"error":{"code":"message_not_found"}}`, true},
		{400, `{"error":{"code":"message_deleted"}}`, true},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = w.Write([]byte(tc.body))
		}))
		board, err := NewBoard(Config{Board: &BoardConfig{URL: srv.URL, Token: "t"}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := board.Get(ctx, "1"); err == nil || errors.Is(err, ErrNotFound) != tc.notFound {
			t.Errorf("%d %s: err = %v, want not found = %v", tc.status, tc.body, err, tc.notFound)
		}
		srv.Close()
	}

	// Nothing listens here once the server is closed.
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	be, err := NewBoardHTTPBackend(BoardHTTPConfig{URL: srv.URL + "/api?bypass=SECRET", Token: "t"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = be.ListTasks(ctx, BoardTasksQuery{})
	var opErr *net.OpError
	if err == nil || strings.Contains(err.Error(), "SECRET") || !errors.As(err, &opErr) {
		t.Fatalf("transport error = %v, want a *net.OpError without the query", err)
	}
}

// ---- sync ----

func TestSyncIgnoresExpiredBoardLease(t *testing.T) {
	ctx := context.Background()
	mem := newMemBoardBackend()
	board := newMemBoard(t, mem.forActor("sync"))
	a := newMemSyncStore("a", "Task")
	a.tasks["a-1"].Status = StatusInProgress
	state := mustSync(t, a, board, SyncOptions{}).State
	id := state.Links[0].B
	mem.expireClaim(id)
	if got, _ := board.Get(ctx, id); got.Status != StatusOpen {
		t.Fatalf("expired claim reads %s, want open", got.Status)
	}
	res := mustSync(t, a, board, SyncOptions{State: state})
	if len(res.Actions) != 0 || a.tasks["a-1"].Status != StatusInProgress {
		t.Fatalf("lease expiry synced as an edit: %q a=%s", syncKinds(res), a.tasks["a-1"].Status)
	}
	// A real change on the other side still goes through, or already agrees.
	a.tasks["a-1"].Status = StatusOpen
	if res = mustSync(t, a, board, SyncOptions{State: res.State}); len(res.Actions) != 0 {
		t.Fatalf("both sides open: %q", syncKinds(res))
	}
	// Close reports the lost lease once; the retry on the next run closes it.
	a.tasks["a-1"].Status = StatusClosed
	res, err := Sync(ctx, a, board, SyncOptions{State: res.State})
	if err != nil || !errors.Is(res.Err(), ErrLostRace) {
		t.Fatalf("err = %v, actions = %v, want the lost lease reported", err, res.Err())
	}
	res = mustSync(t, a, board, SyncOptions{State: res.State})
	if got, _ := board.Get(ctx, id); got.Status != StatusClosed {
		t.Fatalf("close not synced: %s %q", got.Status, syncKinds(res))
	}
}

// ctxSyncStore fails List once the context is done, as a real store does, and
// cancels it halfway through Create.
type ctxSyncStore struct {
	*memSyncStore
	cancel context.CancelFunc
}

func (c *ctxSyncStore) List(ctx context.Context, q ListQuery) ([]Task, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.memSyncStore.List(ctx, q)
}

func (c *ctxSyncStore) Create(ctx context.Context, input CreateInput) (Task, error) {
	created, err := c.memSyncStore.Create(ctx, input)
	if c.cancel != nil {
		c.cancel()
		return Task{}, ctx.Err()
	}
	return created, err
}

func TestSyncCanceledDuringCreateDoesNotDuplicate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a := newMemSyncStore("a", "Task")
	b := &ctxSyncStore{memSyncStore: newMemSyncStore("b"), cancel: cancel}
	res, _ := Sync(ctx, a, b, SyncOptions{})
	b.cancel = nil
	res = mustSync(t, a, b, SyncOptions{State: res.State})
	if len(a.tasks) != 1 || len(b.tasks) != 1 {
		t.Fatalf("a=%d b=%d tasks after a canceled run, actions %q", len(a.tasks), len(b.tasks), syncKinds(res))
	}
}

// noPrioritySyncStore refuses every priority before writing anything.
type noPrioritySyncStore struct{ *memSyncStore }

func (s noPrioritySyncStore) Create(ctx context.Context, input CreateInput) (Task, error) {
	if input.Priority != nil {
		return Task{}, fmt.Errorf("%w: priority", ErrUnsupported)
	}
	return s.memSyncStore.Create(ctx, input)
}

func (s noPrioritySyncStore) Update(ctx context.Context, id string, input UpdateInput) (Task, error) {
	if input.Priority != nil {
		return Task{}, fmt.Errorf("%w: priority", ErrUnsupported)
	}
	return s.memSyncStore.Update(ctx, id, input)
}

func TestSyncUnwritablePriorityDoesNotBlockOtherFields(t *testing.T) {
	ctx := context.Background()
	a := newMemSyncStore("a", "Task")
	b := noPrioritySyncStore{newMemSyncStore("b")}
	opts := SyncOptions{Fields: []SyncField{SyncTitle, SyncStatus, SyncPriority}}
	res, err := Sync(ctx, a, b, opts)
	if err != nil || len(res.State.Links) != 1 || !errors.Is(res.Err(), ErrUnsupported) {
		t.Fatalf("mirror: links = %d, err = %v, actions = %v", len(res.State.Links), err, res.Err())
	}

	task := a.tasks["a-1"]
	task.Title, task.Priority, task.Status = "Renamed", 2, StatusClosed
	opts.State = res.State
	if res, err = Sync(ctx, a, b, opts); err != nil || !errors.Is(res.Err(), ErrUnsupported) {
		t.Fatalf("err = %v, actions = %v; want the priority reported", err, res.Err())
	}
	if got := b.tasks["b-1"]; got.Title != "Renamed" || got.Status != StatusClosed {
		t.Fatalf("title and status held back by the priority: %+v", got)
	}
	opts.State = res.State
	if res = mustSync(t, a, b, opts); len(res.Actions) != 0 {
		t.Fatalf("settled pair synced again: %q", syncKinds(res))
	}
}
