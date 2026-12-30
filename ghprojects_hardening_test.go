package taskstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func newGHHardeningStore(t *testing.T, runner ghProjectsRunner) *GHProjects {
	t.Helper()
	store, err := NewGHProjects(Config{GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1, Runner: runner}})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestGHProjectsHardeningRateLimitClassification(t *testing.T) {
	for _, tc := range []struct{ typ, msg string }{
		{"RATE_LIMITED", "API rate limit exceeded"},
		{"SECONDARY_RATE_LIMITED", "slow down"},
		{"ABUSE_DETECTED", "no message"},
		{"", "gh: You have exceeded a secondary rate limit (HTTP 403)"},
		{"", "gh: You have triggered an abuse detection mechanism."},
		{"", "HTTP 403: You have exceeded a primary rate limit"},
		{"", "HTTP 403: You have triggered an abuse detection mechanism."},
	} {
		err := mapGHError("gh_cli", tc.typ, tc.msg)
		var adapterErr *AdapterError
		if !errors.As(err, &adapterErr) || !errors.Is(err, errGHRateLimited) || errors.Is(err, ErrNotOwner) || errors.Is(err, ErrNotFound) {
			t.Errorf("mapGHError(%q, %q) = %v, want non-ownership AdapterError wrapping errGHRateLimited", tc.typ, tc.msg, err)
		}
	}
	if err := mapGHError("gh_cli", "FORBIDDEN", "nope"); !errors.Is(err, ErrNotOwner) {
		t.Errorf("plain FORBIDDEN = %v, want ErrNotOwner", err)
	}
}

func TestGHProjectsHardeningMutationErrorsDoNotRetryAsStaleField(t *testing.T) {
	for name, tc := range map[string]struct {
		msg     string
		wantErr error
	}{
		"rate limit": {`gh: You have triggered an abuse detection mechanism. Please wait.`, nil},
		"forbidden":  {`gh: Resource not accessible by integration`, ErrNotOwner},
	} {
		t.Run(name, func(t *testing.T) {
			metaCalls, writes, fail := 0, 0, true
			runner := &fakeGHProjectsRunner{fn: func(_ []string, stdin []byte) ([]byte, []byte, int, error) {
				req := string(stdin)
				switch {
				case strings.Contains(req, "projectV2(number: $number)"):
					metaCalls++
					prefix := "O_"
					if metaCalls > 1 {
						prefix = "N_"
					}
					return []byte(fmt.Sprintf(`{"data":{"user":{"projectV2":{"id":"PVT_1","fields":{"nodes":[{"__typename":"ProjectV2SingleSelectField","id":"FLD_STATUS","name":"Status","options":[{"id":"%sTODO","name":"Todo"},{"id":"%sPROG","name":"In progress"}]}]}}}}}`, prefix, prefix)), nil, 0, nil
				case strings.Contains(req, "... on ProjectV2Item {"):
					return []byte(`{"data":{"node":` + ghIssueItem("OPEN", "Todo", "") + `}}`), nil, 0, nil
				case strings.Contains(req, "updateProjectV2ItemFieldValue"):
					writes++
					if fail {
						return nil, []byte(tc.msg), 1, nil
					}
					return []byte(`{"data":{}}`), nil, 0, nil
				}
				t.Fatalf("unexpected gh request: %s", req)
				return nil, nil, 0, nil
			}}
			store := newGHHardeningStore(t, runner)
			ctx := context.Background()
			progress := StatusInProgress
			_, err := store.Update(ctx, "PVTI_1", UpdateInput{Status: &progress})
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("Update = %v, want %v", err, tc.wantErr)
			}
			var adapterErr *AdapterError
			if tc.wantErr == nil && (!errors.As(err, &adapterErr) || !errors.Is(err, errGHRateLimited) || errors.Is(err, ErrNotOwner)) {
				t.Fatalf("Update = %v, want non-ownership AdapterError wrapping errGHRateLimited", err)
			}
			if writes != 1 || metaCalls != 1 {
				t.Fatalf("writes = %d, metadata calls = %d; failed mutation retried", writes, metaCalls)
			}
			fail = false
			if _, err := store.Update(ctx, "PVTI_1", UpdateInput{Status: &progress}); err != nil {
				t.Fatal(err)
			}
			if metaCalls != 2 {
				t.Fatalf("metadata calls = %d, want cache invalidated and refetched", metaCalls)
			}
		})
	}
}

func TestGHProjectsHardeningPaginationCursorLoops(t *testing.T) {
	itemCalls, commentCalls := 0, 0
	runner := &fakeGHProjectsRunner{fn: func(_ []string, stdin []byte) ([]byte, []byte, int, error) {
		req := string(stdin)
		switch {
		case strings.Contains(req, "projectV2(number: $number)"):
			return []byte(ghHardeningMeta), nil, 0, nil
		case strings.Contains(req, "items(first: $first"):
			itemCalls++
			return []byte(`{"data":{"node":{"items":{"pageInfo":{"hasNextPage":true,"endCursor":"CUR"},"nodes":[]}}}}`), nil, 0, nil
		case strings.Contains(req, "... on ProjectV2Item {"):
			return []byte(`{"data":{"node":` + ghIssueItem("OPEN", "Todo", "") + `}}`), nil, 0, nil
		case strings.Contains(req, "comments(first: $first"):
			commentCalls++
			return []byte(`{"data":{"node":{"comments":{"pageInfo":{"hasNextPage":true,"endCursor":"CUR"},"nodes":[]}}}}`), nil, 0, nil
		}
		t.Fatalf("unexpected gh request: %s", req)
		return nil, nil, 0, nil
	}}
	store := newGHHardeningStore(t, runner)
	ctx := context.Background()
	for name, call := range map[string]func() error{
		"list":     func() error { _, err := store.List(ctx, ListQuery{}); return err },
		"comments": func() error { _, err := store.Comments(ctx, "PVTI_1"); return err },
	} {
		err := call()
		var adapterErr *AdapterError
		if !errors.As(err, &adapterErr) || !strings.Contains(err.Error(), "repeated cursor") {
			t.Errorf("%s: err = %v, want repeated cursor AdapterError", name, err)
		}
	}
	if itemCalls > 2 || commentCalls > 2 {
		t.Fatalf("calls = %d item, %d comment; cursor loop did not stop", itemCalls, commentCalls)
	}
}

func TestGHProjectsHardeningNullGraphQLNodes(t *testing.T) {
	item := `{"id":"PVTI_1","type":"ISSUE","project":{"id":"PVT_1"},"fieldValues":{"nodes":[null,{"name":"Todo","field":{"id":"FLD_STATUS","name":"Status"}}]},"content":{"__typename":"Issue","id":"I_1","number":7,"title":"Task","state":"OPEN","repository":{"nameWithOwner":"acme/repo"},"assignees":{"nodes":[null,{"login":"alice"},{"login":"bob"}]},"labels":{"nodes":[null,{"id":"L1","name":"bug"}]},"comments":{"totalCount":1}}}`
	meta := `{"data":{"user":{"projectV2":{"id":"PVT_1","fields":{"nodes":[null,{"__typename":"ProjectV2SingleSelectField","id":"FLD_STATUS","name":"Status","options":[{"id":"OPT_TODO","name":"Todo"}]},null]}}}}}`
	runner := &fakeGHProjectsRunner{fn: func(_ []string, stdin []byte) ([]byte, []byte, int, error) {
		req := string(stdin)
		switch {
		case strings.Contains(req, "projectV2(number: $number)"):
			return []byte(meta), nil, 0, nil
		case strings.Contains(req, "items(first: $first"):
			return []byte(`{"data":{"node":{"items":{"nodes":[null,` + item + `]}}}}`), nil, 0, nil
		case strings.Contains(req, "... on ProjectV2Item {"):
			return []byte(`{"data":{"node":` + item + `}}`), nil, 0, nil
		case strings.Contains(req, "comments(first: $first"):
			return []byte(`{"data":{"node":{"comments":{"nodes":[null,{"id":"c1","body":"hello","createdAt":"2026-12-20T00:00:00Z"},null]}}}}`), nil, 0, nil
		}
		t.Fatalf("unexpected gh request: %s", req)
		return nil, nil, 0, nil
	}}
	store := newGHHardeningStore(t, runner)
	tasks, err := store.List(context.Background(), ListQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 1 || tasks[0].Assignee != "alice" || len(tasks[0].Labels) != 1 || tasks[0].Labels[0] != "bug" {
		t.Fatalf("List decoded null nodes as %+v", tasks)
	}
	comments, err := store.Comments(context.Background(), "PVTI_1")
	if err != nil {
		t.Fatal(err)
	}
	if len(comments) != 1 || comments[0].Body != "hello" {
		t.Fatalf("Comments decoded null nodes as %+v", comments)
	}
}

func TestGHProjectsHardeningContextCancellationIsEager(t *testing.T) {
	calls := 0
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runner := &fakeGHProjectsRunner{fn: func(_ []string, stdin []byte) ([]byte, []byte, int, error) {
		calls++
		if strings.Contains(string(stdin), "projectV2(number: $number)") {
			return []byte(ghHardeningMeta), nil, 0, nil
		}
		if calls == 2 {
			cancel()
			return []byte(`{"data":{"node":{"items":{"pageInfo":{"hasNextPage":true,"endCursor":"C1"},"nodes":[]}}}}`), nil, 0, nil
		}
		return []byte(`{"data":{"node":{"items":{"pageInfo":{"hasNextPage":false},"nodes":[]}}}}`), nil, 0, nil
	}}
	store := newGHHardeningStore(t, runner)
	if _, err := store.List(ctx, ListQuery{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("List canceled between pages = %v, want context.Canceled", err)
	}
	if calls != 2 {
		t.Fatalf("runner called %d times, want pagination to stop before next page", calls)
	}
}
