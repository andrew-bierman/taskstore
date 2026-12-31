package taskstore

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

type restOnlyRunner struct{ t *testing.T }

func (r restOnlyRunner) Run(_ context.Context, args []string, _ []byte) ([]byte, []byte, int, error) {
	if args[0] != "api" || slices.Contains(args, "graphql") {
		r.t.Fatalf("unexpected gh call %v", args)
	}
	switch {
	case strings.HasPrefix(args[1], "users/o/projectsV2/5/fields"):
		return []byte(`[[{"id":1,"name":"Title"},{"id":2,"name":"Status"}]]`), nil, 0, nil
	case strings.HasPrefix(args[1], "users/o/projectsV2/5/items?"):
		if !strings.Contains(args[1], "q=repo%3Ao%2Fr") || !strings.Contains(args[1], "fields=1%2C2") {
			r.t.Fatalf("items path %q", args[1])
		}
		return []byte(`[[{"node_id":"PVTI_1","content_type":"Issue","content":{"title":"a","body":"b","state":"open","assignees":[{"login":"me"}],"labels":[{"name":"x"}]},
			"fields":[{"name":"Title","value":{"raw":"a"}},{"name":"Status","value":{"name":{"raw":"Blocked"}}}]}],
			[{"node_id":"PVTI_2","content_type":"Issue","content":{"title":"c","body":null,"state":"closed"},"fields":[{"name":"Status","value":null}]}]]`), nil, 0, nil
	}
	r.t.Fatalf("unexpected path %q", args[1])
	return nil, nil, 1, nil
}

func TestGHProjectsRESTRead(t *testing.T) {
	cfg := Config{ReadOnly: true, GHProjects: &GHProjectsConfig{Owner: "o", ProjectNumber: 5, Query: "repo:o/r", Runner: restOnlyRunner{t}}}
	h, err := NewGHProjects(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	tasks, err := h.List(ctx, ListQuery{IncludeClosed: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 2 || tasks[0].ID != "PVTI_1" || tasks[0].Status != StatusBlocked ||
		tasks[0].Description != "b" || tasks[0].Assignee != "me" || !slices.Equal(tasks[0].Labels, []string{"x"}) ||
		tasks[1].Status != StatusClosed {
		t.Fatalf("tasks = %+v", tasks)
	}
	if got, err := h.Get(ctx, "PVTI_2"); err != nil || got.Title != "c" {
		t.Fatalf("Get = %+v, %v", got, err)
	}
	if _, err := h.Get(ctx, "PVTI_3"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get missing: %v", err)
	}

	cfg.ReadOnly = false
	if _, err := NewGHProjects(cfg); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("writable query store: %v", err)
	}
}
