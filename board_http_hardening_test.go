package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestBoardHTTPMaxOutputBytesBoundary(t *testing.T) {
	ctx := context.Background()
	body := `{"tasks":[],"cursor":"0"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()

	// Exactly at the cap: the whole body fits.
	be, err := NewBoardHTTPBackend(BoardHTTPConfig{URL: srv.URL + "/api/board", MaxOutputBytes: len(body)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := be.ListTasks(ctx, BoardTasksQuery{}); err != nil {
		t.Fatalf("ListTasks with MaxOutputBytes == body length: %v", err)
	}
	// One byte short: the cap trips with ErrOutputLimit, not a decode error.
	be, err = NewBoardHTTPBackend(BoardHTTPConfig{URL: srv.URL + "/api/board", MaxOutputBytes: len(body) - 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := be.ListTasks(ctx, BoardTasksQuery{}); !errors.Is(err, ErrOutputLimit) {
		t.Fatalf("ListTasks with MaxOutputBytes one below body length = %v, want ErrOutputLimit", err)
	}
}

func TestBoardHTTPDefaultClientDoesNotFollowRedirect(t *testing.T) {
	var mu sync.Mutex
	var otherHeaders http.Header
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		otherHeaders = r.Header.Clone()
		mu.Unlock()
		_, _ = w.Write([]byte(`{"tasks":[],"cursor":"0"}`))
	}))
	defer other.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/api/board/tasks", http.StatusTemporaryRedirect)
	}))
	defer srv.Close()

	be, err := NewBoardHTTPBackend(BoardHTTPConfig{
		URL: srv.URL + "/api/board", Token: "tok",
		CFAccessClientID: "cid", CFAccessClientSecret: "csec",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = be.ListTasks(context.Background(), BoardTasksQuery{})
	var apiErr *BoardAPIError
	if !errors.As(err, &apiErr) || apiErr.Code != "unexpected_redirect" {
		t.Fatalf("ListTasks = %v, want BoardAPIError unexpected_redirect", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if otherHeaders != nil {
		t.Fatalf("redirect target received headers %v; default client must not follow redirects", otherHeaders)
	}
}

// TestBoardHTTPCrossOriginRedirectStripsCredentials follows a redirect to a
// different host (different httptest port) with a caller-supplied client and
// asserts the target sees none of the board's credentials or custom headers.
func TestBoardHTTPCrossOriginRedirectStripsCredentials(t *testing.T) {
	var mu sync.Mutex
	var targetHeaders http.Header
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		targetHeaders = r.Header.Clone()
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"tasks":[],"cursor":"0"}`))
	}))
	defer target.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/api/board/tasks", http.StatusFound)
	}))
	defer srv.Close()

	be, err := NewBoardHTTPBackend(BoardHTTPConfig{
		// Reach the first server via localhost and redirect to the
		// 127.0.0.1 server: different hostnames, so the redirect is
		// cross-origin even though both are loopback.
		URL: strings.Replace(srv.URL, "127.0.0.1", "localhost", 1) + "/api/board", Token: "tok", Profile: "worker-1",
		CFAccessClientID: "cid", CFAccessClientSecret: "csec",
		Headers:    map[string]string{"X-Custom": "custom-value"},
		HTTPClient: &http.Client{CheckRedirect: func(req *http.Request, via []*http.Request) error { return nil }},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := be.ListTasks(context.Background(), BoardTasksQuery{}); err != nil {
		t.Fatalf("ListTasks following cross-origin redirect: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if targetHeaders == nil {
		t.Fatal("redirect target never received a request")
	}
	for _, h := range []string{"Authorization", "X-Board-Profile", "Cf-Access-Client-Id", "Cf-Access-Client-Secret", "X-Custom"} {
		if got := targetHeaders.Get(h); got != "" {
			t.Errorf("cross-origin target received %s=%q, want it stripped", h, got)
		}
	}
}

func TestBoardHTTPLostCompleteTaskResponseRecovers(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	completeCalls := 0
	completed := false // server-side state: set by the first /complete
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/claim"):
			_ = json.NewEncoder(w).Encode(BoardClaimResponse{
				Task:  BoardMessage{ID: "1", Channel: "tasks", Text: "x", Task: &BoardTask{State: "claimed", Epoch: 1}},
				Claim: BoardClaim{Epoch: 1, Token: "tok", Until: "2099-01-01T00:00:00Z"},
			})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			mu.Lock()
			completeCalls++
			first := completeCalls == 1
			if first {
				completed = true // the completion lands server-side before the response is lost
			}
			landed := completed
			mu.Unlock()
			if first {
				// The task completes server-side, but the response is lost.
				w.WriteHeader(http.StatusServiceUnavailable)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": "unavailable", "message": "try again"}})
				return
			}
			if !landed {
				// A retry that arrives before any completion must not be
				// mistaken for a recovery: the first call really landed.
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": "not_completed", "message": "no completion recorded"}})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"task": BoardMessage{ID: "1", Channel: "tasks", Text: "x", Task: &BoardTask{State: "completed", Epoch: 1}},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	store, err := Open(Config{
		Adapter: AdapterBoard,
		Actor:   "w",
		Board: &BoardConfig{
			URL: srv.URL + "/api/board", Token: "t",
			ClaimStore: newFakeBoardClaimStore(),
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := store.Claim(ctx, "1"); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if err := store.Close(ctx, "1", CloseInput{}); err == nil {
		t.Fatal("first Close = nil, want the lost-response error")
	}
	if err := store.Close(ctx, "1", CloseInput{}); err != nil {
		t.Fatalf("retried Close = %v, want nil: the first complete landed", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if completeCalls != 2 {
		t.Fatalf("complete called %d times, want 2", completeCalls)
	}
	if !completed {
		t.Fatal("server never recorded the first completion; retry success would be vacuous")
	}
}
