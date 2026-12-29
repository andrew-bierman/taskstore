package taskstore

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// boardAuditFaults drops chosen responses after the backend handled the call.
type boardAuditFaults struct {
	BoardBackend
	loseComplete int
	onRenewed    func()
}

var errBoardAuditLost = errors.New("connection reset by peer")

func (f *boardAuditFaults) CompleteTask(ctx context.Context, id string, req BoardCompleteRequest) (BoardMessage, error) {
	msg, err := f.BoardBackend.CompleteTask(ctx, id, req)
	if err == nil && f.loseComplete > 0 {
		f.loseComplete--
		return BoardMessage{}, &AdapterError{Category: "board_api", Cause: errBoardAuditLost}
	}
	return msg, err
}

func (f *boardAuditFaults) RenewTask(ctx context.Context, id string, req BoardRenewRequest) (BoardRenewResponse, error) {
	resp, err := f.BoardBackend.RenewTask(ctx, id, req)
	if err == nil && f.onRenewed != nil {
		f.onRenewed()
	}
	return resp, err
}

func TestBoardAuditCloseRetryAfterLostCompleteResponse(t *testing.T) {
	ctx := context.Background()
	for name, input := range map[string]CloseInput{
		"plain":       {Reason: "done"},
		"if_assignee": {Reason: "done", IfAssignee: "w"},
	} {
		t.Run(name, func(t *testing.T) {
			claims := newFakeBoardClaimStore()
			board, err := NewBoardWithBackend(&boardAuditFaults{BoardBackend: newMemBoardBackend().forActor("w"), loseComplete: 1},
				Config{Actor: "w", Board: &BoardConfig{ClaimStore: claims}})
			if err != nil {
				t.Fatal(err)
			}
			task := mustCreate(t, board, CreateInput{Title: "x"})
			if _, err := board.Claim(ctx, task.ID); err != nil {
				t.Fatal(err)
			}
			if err := board.Close(ctx, task.ID, input); !errors.Is(err, errBoardAuditLost) {
				t.Fatalf("first Close = %v, want the lost response", err)
			}
			if err := board.Close(ctx, task.ID, input); err != nil {
				t.Fatalf("retried Close = %v, want nil: this claim completed the task", err)
			}
			if _, held, _ := claims.GetClaim(ctx, task.ID); held {
				t.Fatal("the finished claim is still stored")
			}
		})
	}
}

// A claim that ended without completing the task is still a lost race, even
// when someone else completed the task later.
func TestBoardAuditCloseReportsClaimTakenOver(t *testing.T) {
	ctx := context.Background()
	mem := newMemBoardBackend()
	board, rival := newMemBoard(t, mem.forActor("w")), newMemBoard(t, mem.forActor("rival"))
	task := mustCreate(t, board, CreateInput{Title: "x"})
	if _, err := board.Claim(ctx, task.ID); err != nil {
		t.Fatal(err)
	}
	mem.expireClaim(task.ID)
	if _, err := rival.Claim(ctx, task.ID); err != nil {
		t.Fatal(err)
	}
	if err := rival.Close(ctx, task.ID, CloseInput{}); err != nil {
		t.Fatal(err)
	}
	if err := board.Close(ctx, task.ID, CloseInput{}); !errors.Is(err, ErrLostRace) {
		t.Fatalf("Close = %v, want ErrLostRace", err)
	}
}

// boardAuditHookStore runs hook once, inside the first GetClaim after it is
// armed, once the claim was read.
type boardAuditHookStore struct {
	*fakeBoardClaimStore
	mu   sync.Mutex
	hook func()
}

func (s *boardAuditHookStore) arm(hook func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hook = hook
}

func (s *boardAuditHookStore) GetClaim(ctx context.Context, id string) (BoardClaim, bool, error) {
	claim, ok, err := s.fakeBoardClaimStore.GetClaim(ctx, id)
	s.mu.Lock()
	hook := s.hook
	s.hook = nil
	s.mu.Unlock()
	if hook != nil {
		hook()
	}
	return claim, ok, err
}

func TestBoardAuditHeartbeatDoesNotRestoreReleasedClaim(t *testing.T) {
	ctx := context.Background()
	claims := &boardAuditHookStore{fakeBoardClaimStore: newFakeBoardClaimStore()}
	backend := &boardAuditFaults{BoardBackend: newMemBoardBackend().forActor("w")}
	board, err := NewBoardWithBackend(backend, Config{Actor: "w", Board: &BoardConfig{ClaimStore: claims}})
	if err != nil {
		t.Fatal(err)
	}
	task := mustCreate(t, board, CreateInput{Title: "x"})
	if _, err := board.Claim(ctx, task.ID); err != nil {
		t.Fatal(err)
	}
	// Release while the heartbeat is between reading the claim and writing
	// its new expiry back. A Release that has to wait for it is fine too.
	released := make(chan error, 1)
	backend.onRenewed = func() {
		claims.arm(func() {
			done := make(chan struct{})
			go func() {
				released <- board.Release(ctx, task.ID)
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(200 * time.Millisecond):
			}
		})
	}
	if err := board.Heartbeat(ctx, task.ID); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if err := <-released; err != nil {
		t.Fatalf("Release: %v", err)
	}
	if claim, held, _ := claims.fakeBoardClaimStore.GetClaim(ctx, task.ID); held {
		t.Errorf("released claim is stored again: epoch %d", claim.Epoch)
	}
	if err := board.Close(ctx, task.ID, CloseInput{}); err != nil {
		t.Errorf("Close of the open task: %v", err)
	}
}

func TestBoardAuditRedirectKeepsCredentialsOnBoardHost(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]http.Header{}
	record := func(name string, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		seen[name] = r.Header.Clone()
	}
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		record("other", r)
		_, _ = w.Write([]byte(`{"tasks":[]}`))
	}))
	defer other.Close()
	// Same address, other host name.
	otherURL := strings.Replace(other.URL, "127.0.0.1", "localhost", 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/away/tasks":
			http.Redirect(w, r, otherURL, http.StatusTemporaryRedirect)
		case "/moved/tasks":
			http.Redirect(w, r, "/api/tasks", http.StatusTemporaryRedirect)
		default:
			record("same", r)
			_, _ = w.Write([]byte(`{"tasks":[]}`))
		}
	}))
	defer srv.Close()

	follows := 0
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { follows++; return nil }}
	for _, path := range []string{"/away", "/moved"} {
		be, err := NewBoardHTTPBackend(BoardHTTPConfig{
			URL: srv.URL + path, Token: "tok", CFAccessClientID: "cid", CFAccessClientSecret: "csec",
			Headers: map[string]string{"x-vercel-protection-bypass": "bypass"}, HTTPClient: client,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := be.ListTasks(context.Background(), BoardTasksQuery{}); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
	}
	if follows != 2 {
		t.Fatalf("caller's CheckRedirect ran %d times, want 2", follows)
	}
	for _, key := range []string{"Authorization", "Cf-Access-Client-Id", "Cf-Access-Client-Secret", "X-Vercel-Protection-Bypass"} {
		if got := seen["other"].Get(key); got != "" {
			t.Errorf("%s was sent to another host: %q", key, got)
		}
		if seen["same"].Get(key) == "" {
			t.Errorf("%s was dropped on a redirect within the board's host", key)
		}
	}
}

func TestBoardAuditRedirectTrust(t *testing.T) {
	for _, tc := range []struct {
		from, to string
		want     bool
	}{
		{"https://b.example/api", "https://b.example/v2", true},
		{"http://b.example/api", "https://b.example/api", true},
		{"https://b.example/api", "http://b.example/api", false},
		{"https://b.example/api", "https://evil.example/api", false},
		{"https://b.example/api", "https://evilb.example/api", false},
		{"https://b.example/api", "https://x.b.example/api", true},
		{"https://b.example/api", "https://b.example:8443/api", true},
	} {
		from, _ := url.Parse(tc.from)
		to, _ := url.Parse(tc.to)
		if got := isTrustedBoardRedirect(from, to); got != tc.want {
			t.Errorf("%s -> %s trusted = %v, want %v", tc.from, tc.to, got, tc.want)
		}
	}
}

func TestBoardAuditLabelValueLimitCountsCharacters(t *testing.T) {
	for value, want := range map[string]bool{
		strings.Repeat("界", 256):   true, // 768 bytes
		strings.Repeat("界", 257):   false,
		strings.Repeat("😀", 128):   true, // two UTF-16 units each, as the board counts
		strings.Repeat("😀", 129):   false,
		strings.Repeat("a", 256):   true,
		strings.Repeat("a", 257):   false,
		"stored as something \xff": false,
	} {
		if got := isValidBoardLabelValue(value); got != want {
			t.Errorf("isValidBoardLabelValue(%d bytes, %.12q) = %v, want %v", len(value), value, got, want)
		}
	}
}

func TestBoardAuditDescriptionKeepsIndentation(t *testing.T) {
	for in, want := range map[string]string{
		"    code\n    more":   "    code\n    more",
		"\n\n    code\n\n":     "    code",
		"\r\n  \r\n\tcode\r\n": "\tcode",
		"- a\n  - b":           "- a\n  - b",
		"   \n\t":              "",
	} {
		title, desc := splitBoardTaskText(formatBoardTaskText("t", in))
		if title != "t" || desc != want {
			t.Errorf("%q reads back as %q, %q, want %q", in, title, desc, want)
		}
	}
}

type boardAuditNeedsSpy struct {
	BoardBackend
	needsCalls int
}

func (s *boardAuditNeedsSpy) SetTaskNeeds(ctx context.Context, id string, needs []string) (BoardMessage, error) {
	s.needsCalls++
	return s.BoardBackend.SetTaskNeeds(ctx, id, needs)
}

func TestBoardAuditDependencyValidationAndNoOpWrites(t *testing.T) {
	ctx := context.Background()
	spy := &boardAuditNeedsSpy{BoardBackend: newMemBoardBackend().forActor("w")}
	board, err := NewBoardWithBackend(spy, Config{Actor: "w"})
	if err != nil {
		t.Fatal(err)
	}
	task := mustCreate(t, board, CreateInput{Title: "main"})
	dep := mustCreate(t, board, CreateInput{Title: "dep"})

	for _, bad := range []string{"", "   ", ".", "..", "a/b", "a?b", "a#b"} {
		if err := board.AddDependency(ctx, task.ID, bad); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("AddDependency(%q) = %v, want ErrInvalidConfig", bad, err)
		}
		if err := board.RemoveDependency(ctx, task.ID, bad); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("RemoveDependency(%q) = %v, want ErrInvalidConfig", bad, err)
		}
	}
	if err := board.AddDependency(ctx, task.ID, task.ID); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("self AddDependency = %v, want ErrInvalidConfig", err)
	}
	if spy.needsCalls != 0 {
		t.Fatalf("unexpected SetTaskNeeds calls on invalid input: %d", spy.needsCalls)
	}

	if err := board.RemoveDependency(ctx, task.ID, dep.ID); err != nil {
		t.Fatalf("RemoveDependency absent = %v", err)
	}
	if spy.needsCalls != 0 {
		t.Fatalf("RemoveDependency on absent edge wrote %d times", spy.needsCalls)
	}

	if err := board.AddDependency(ctx, task.ID, dep.ID); err != nil {
		t.Fatalf("AddDependency = %v", err)
	}
	if err := board.AddDependency(ctx, task.ID, dep.ID); err != nil {
		t.Fatalf("duplicate AddDependency = %v", err)
	}
	if spy.needsCalls != 1 {
		t.Fatalf("expected 1 SetTaskNeeds call after duplicate AddDependency, got %d", spy.needsCalls)
	}

	if err := board.RemoveDependency(ctx, task.ID, dep.ID); err != nil {
		t.Fatalf("RemoveDependency = %v", err)
	}
	if spy.needsCalls != 2 {
		t.Fatalf("expected 2 SetTaskNeeds calls after RemoveDependency, got %d", spy.needsCalls)
	}
}
