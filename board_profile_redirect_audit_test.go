package taskstore

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// A redirect to another host must not carry the actor profile header either,
// while a redirect within the board host keeps it.
func TestBoardAuditRedirectDropsProfileOnOtherHost(t *testing.T) {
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

	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return nil }}
	for _, path := range []string{"/away", "/moved"} {
		be, err := NewBoardHTTPBackend(BoardHTTPConfig{
			URL:        srv.URL + path,
			Profile:    "worker-1",
			HTTPClient: client,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := be.ListTasks(context.Background(), BoardTasksQuery{}); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
	}
	if got := seen["other"].Get("X-Board-Profile"); got != "" {
		t.Errorf("X-Board-Profile was sent to another host: %q", got)
	}
	if got := seen["same"].Get("X-Board-Profile"); got != "worker-1" {
		t.Errorf("X-Board-Profile on the board host = %q, want worker-1", got)
	}
}
