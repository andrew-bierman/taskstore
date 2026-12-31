package taskstore

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func boardRetryAfterFromServer(t *testing.T, status int, retryAfter, body string) *BoardAPIError {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()
	backend, err := NewBoardHTTPBackend(BoardHTTPConfig{URL: srv.URL + "/api/board", Token: "t"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = backend.ListTasks(context.Background(), BoardTasksQuery{})
	if err == nil {
		t.Fatal("ListTasks returned nil, want BoardAPIError")
	}
	var apiErr *BoardAPIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("err = %T %v, want *BoardAPIError", err, err)
	}
	return apiErr
}

func TestBoardHTTPRetryAfterParsing(t *testing.T) {
	const rateLimitedBody = `{"error":{"code":"rate_limited","message":"slow down"}}`
	cases := []struct {
		name       string
		status     int
		retryAfter string
		body       string
		want       time.Duration
	}{
		{"delta_seconds", 429, "120", rateLimitedBody, 120 * time.Second},
		{"delta_seconds_zero", 429, "0", rateLimitedBody, 0},
		{"plain_error_body", 429, "15", "too many requests", 15 * time.Second},
		{"service_unavailable", 503, "30", rateLimitedBody, 30 * time.Second},
		{"absent", 429, "", rateLimitedBody, 0},
		{"invalid_text", 429, "soon", rateLimitedBody, 0},
		{"fractional", 429, "1.5", rateLimitedBody, 0},
		{"negative", 429, "-5", rateLimitedBody, 0},
		{"overflow", 429, "999999999999999999999999", rateLimitedBody, 0},
		{"too_large_duration", 429, "9223372037", rateLimitedBody, 0},
		{"http_date_past", 429, time.Now().UTC().Add(-time.Hour).Format(http.TimeFormat), rateLimitedBody, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			apiErr := boardRetryAfterFromServer(t, tc.status, tc.retryAfter, tc.body)
			if apiErr.Status != tc.status {
				t.Fatalf("Status = %d, want %d", apiErr.Status, tc.status)
			}
			if apiErr.RetryAfter != tc.want {
				t.Fatalf("RetryAfter = %v, want %v", apiErr.RetryAfter, tc.want)
			}
			if tc.body == rateLimitedBody && (apiErr.Code != "rate_limited" || apiErr.Message != "slow down") {
				t.Fatalf("error fields = (%q, %q), want rate_limited/slow down", apiErr.Code, apiErr.Message)
			}
		})
	}

	t.Run("http_date_future", func(t *testing.T) {
		when := time.Now().UTC().Add(90 * time.Second).Truncate(time.Second)
		apiErr := boardRetryAfterFromServer(t, 429, when.Format(http.TimeFormat), rateLimitedBody)
		if apiErr.RetryAfter <= 80*time.Second || apiErr.RetryAfter > 90*time.Second {
			t.Fatalf("RetryAfter = %v, want about 90s", apiErr.RetryAfter)
		}
	})
}

func TestParseBoardRetryAfterRFC9110(t *testing.T) {
	now := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	cases := []struct {
		value string
		want  time.Duration
	}{
		{" 42 ", 42 * time.Second},
		{"0", 0},
		{"-1", 0},
		{"+5", 0},
		{"1.25", 0},
		{"9223372036", 9223372036 * time.Second},
		{"9223372037", 0},
		{now.Add(75 * time.Second).Format(http.TimeFormat), 75 * time.Second},
		{now.Format(http.TimeFormat), 0},
		{now.Add(-time.Second).Format(http.TimeFormat), 0},
		{"not a date", 0},
		{"", 0},
	}
	for _, tc := range cases {
		if got := parseBoardRetryAfter(tc.value, now); got != tc.want {
			t.Errorf("parseBoardRetryAfter(%q) = %v, want %v", tc.value, got, tc.want)
		}
	}
}
