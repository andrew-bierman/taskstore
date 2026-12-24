package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

type fakeGHProjectsRunner struct {
	calls []string
	fn    func(args []string, stdin []byte) ([]byte, []byte, int, error)
}

func (f *fakeGHProjectsRunner) Run(_ context.Context, args []string, stdin []byte) ([]byte, []byte, int, error) {
	f.calls = append(f.calls, strings.Join(args, " "))
	return f.fn(args, stdin)
}

func TestGHProjectsAdapterLifecycle(t *testing.T) {
	itemStatus := "Ready"
	itemState := "OPEN"
	itemTitle := "Ship gh-projects adapter"
	var comments []map[string]any
	var wrotePriority string

	runner := &fakeGHProjectsRunner{}
	runner.fn = func(args []string, stdin []byte) ([]byte, []byte, int, error) {
		if len(args) >= 2 && args[0] == "api" && args[1] == "graphql" {
			var req ghProjectsGraphQLRequest
			if err := json.Unmarshal(stdin, &req); err != nil {
				t.Fatalf("unmarshal graphql stdin: %v", err)
			}
			switch {
			case strings.Contains(req.Query, "projectV2(number: $number)"):
				return []byte(`{
					"data": {
						"user": {
							"projectV2": {
								"id": "PVT_5",
								"fields": {
									"nodes": [
										{
											"__typename": "ProjectV2SingleSelectField",
											"id": "FLD_STATUS",
											"name": "Status",
											"options": [
												{"id": "OPT_READY", "name": "Ready"},
												{"id": "OPT_INPROG", "name": "In progress"},
												{"id": "OPT_REVIEW", "name": "In review"},
												{"id": "OPT_BLOCKED", "name": "Blocked"},
												{"id": "OPT_DONE", "name": "Done"}
											]
										},
										{
											"__typename": "ProjectV2SingleSelectField",
											"id": "FLD_PRIO",
											"name": "Priority",
											"options": [
												{"id": "OPT_P0", "name": "P0"},
												{"id": "OPT_P1", "name": "P1"}
											]
										}
									]
								}
							}
						}
					}
				}`), nil, 0, nil

			case strings.Contains(req.Query, "items(first: $first"):
				resp := map[string]any{
					"data": map[string]any{
						"node": map[string]any{
							"items": map[string]any{
								"pageInfo": map[string]any{"hasNextPage": false, "endCursor": ""},
								"nodes": []map[string]any{
									{
										"id":        "PVTI_1",
										"type":      "ISSUE",
										"createdAt": "2026-12-20T00:00:00Z",
										"updatedAt": "2026-12-20T01:00:00Z",
										"fieldValues": map[string]any{
											"nodes": []map[string]any{
												{
													"name":     itemStatus,
													"optionId": "OPT_READY",
													"field":    map[string]any{"id": "FLD_STATUS", "name": "Status"},
												},
												{
													"name":     "P1",
													"optionId": "OPT_P1",
													"field":    map[string]any{"id": "FLD_PRIO", "name": "Priority"},
												},
											},
										},
										"content": map[string]any{
											"__typename": "Issue",
											"id":         "I_1",
											"number":     42,
											"title":      itemTitle,
											"body":       "Implement gh-projects",
											"state":      itemState,
											"repository": map[string]any{"nameWithOwner": "andrew-bierman/taskstore"},
											"assignees":  map[string]any{"nodes": []any{}},
											"labels":     map[string]any{"nodes": []map[string]any{{"id": "L_1", "name": "enhancement"}}},
											"comments":   map[string]any{"totalCount": len(comments)},
										},
									},
									{
										"id":   "PVTI_2",
										"type": "DRAFT_ISSUE",
										"fieldValues": map[string]any{
											"nodes": []map[string]any{
												{
													"name":     "In review",
													"optionId": "OPT_REVIEW",
													"field":    map[string]any{"id": "FLD_STATUS", "name": "Status"},
												},
											},
										},
										"content": map[string]any{
											"__typename": "DraftIssue",
											"id":         "DI_2",
											"title":      "Draft launch kit",
											"body":       "Draft notes",
										},
									},
								},
							},
						},
					},
				}
				raw, _ := json.Marshal(resp)
				return raw, nil, 0, nil

			case strings.Contains(req.Query, "... on ProjectV2Item"):
				if req.Variables["id"] == "missing" {
					return []byte(`{"data":{"node":null}}`), nil, 0, nil
				}
				resp := map[string]any{
					"data": map[string]any{
						"node": map[string]any{
							"id":   "PVTI_1",
							"type": "ISSUE",
							"fieldValues": map[string]any{
								"nodes": []map[string]any{
									{
										"name":     itemStatus,
										"optionId": "OPT_READY",
										"field":    map[string]any{"id": "FLD_STATUS", "name": "Status"},
									},
								},
							},
							"content": map[string]any{
								"__typename": "Issue",
								"id":         "I_1",
								"number":     42,
								"title":      itemTitle,
								"body":       "Implement gh-projects",
								"state":      itemState,
								"repository": map[string]any{"nameWithOwner": "andrew-bierman/taskstore"},
								"assignees":  map[string]any{"nodes": []map[string]any{{"login": "andrew-bierman"}}},
								"labels":     map[string]any{"nodes": []any{}},
								"comments":   map[string]any{"totalCount": len(comments)},
							},
						},
					},
				}
				raw, _ := json.Marshal(resp)
				return raw, nil, 0, nil

			case strings.Contains(req.Query, "addProjectV2ItemById"):
				return []byte(`{"data":{"addProjectV2ItemById":{"item":{"id":"PVTI_1"}}}}`), nil, 0, nil

			case strings.Contains(req.Query, "updateProjectV2ItemFieldValue"):
				if req.Variables["fieldId"] == "FLD_PRIO" {
					wrotePriority, _ = req.Variables["optionId"].(string)
				}
				if opt, ok := req.Variables["optionId"].(string); ok {
					switch opt {
					case "OPT_INPROG":
						itemStatus = "In progress"
					case "OPT_DONE":
						itemStatus = "Done"
					case "OPT_READY":
						itemStatus = "Ready"
					}
				}
				return []byte(`{"data":{"updateProjectV2ItemFieldValue":{"projectV2Item":{"id":"PVTI_1"}}}}`), nil, 0, nil

			case strings.Contains(req.Query, "updateIssue"):
				if title, ok := req.Variables["title"].(string); ok {
					itemTitle = title
				}
				return []byte(`{"data":{"updateIssue":{"issue":{"id":"I_1"}}}}`), nil, 0, nil

			case strings.Contains(req.Query, "addComment"):
				body, _ := req.Variables["body"].(string)
				comments = append(comments, map[string]any{
					"id":        "IC_1",
					"body":      body,
					"createdAt": "2026-12-20T02:00:00Z",
					"author":    map[string]any{"login": "andrew-bierman"},
				})
				return []byte(`{"data":{"addComment":{"commentEdge":{"node":{"id":"IC_1"}}}}}`), nil, 0, nil

			case strings.Contains(req.Query, "closeIssue"):
				itemState = "CLOSED"
				return []byte(`{"data":{"closeIssue":{"issue":{"id":"I_1"}}}}`), nil, 0, nil

			case strings.Contains(req.Query, "comments(first: $first"):
				resp := map[string]any{
					"data": map[string]any{
						"node": map[string]any{
							"comments": map[string]any{
								"pageInfo": map[string]any{"hasNextPage": false, "endCursor": ""},
								"nodes":    comments,
							},
						},
					},
				}
				raw, _ := json.Marshal(resp)
				return raw, nil, 0, nil
			}
		}

		if len(args) >= 2 && args[0] == "api" && strings.HasPrefix(args[1], "repos/andrew-bierman/taskstore/issues") {
			return []byte(`{"node_id":"I_1"}`), nil, 0, nil
		}
		t.Fatalf("unexpected gh call: %v", args)
		return nil, nil, 1, nil
	}

	ctx := context.Background()
	store, err := Open(Config{
		Adapter: AdapterGHProjects,
		Actor:   "andrew-bierman",
		GHProjects: &GHProjectsConfig{
			Owner:         "andrew-bierman",
			ProjectNumber: 5,
			Repo:          "andrew-bierman/taskstore",
			Runner:        runner,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	caps, err := store.Capabilities(ctx)
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	if !caps.RenameTask || !caps.MoveTask || !caps.MutableLabels || !caps.ListComments {
		t.Fatalf("unexpected capabilities: %+v", caps)
	}

	tasks, err := store.List(ctx, ListQuery{})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(tasks) != 2 {
		t.Fatalf("List len = %d, want 2", len(tasks))
	}
	if tasks[0].Status != StatusOpen || tasks[0].Priority != 1 {
		t.Fatalf("unexpected task[0]: %+v", tasks[0])
	}
	if tasks[1].Status != StatusNeedsHuman || tasks[1].Type != "draft" {
		t.Fatalf("unexpected task[1]: %+v", tasks[1])
	}

	prio := 0
	created, err := store.Create(ctx, CreateInput{Title: "Ship gh-projects adapter", Priority: &prio})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if created.ID != "PVTI_1" {
		t.Fatalf("created.ID = %q, want PVTI_1", created.ID)
	}

	if wrotePriority != "OPT_P0" {
		t.Fatalf("priority option written = %q, want OPT_P0", wrotePriority)
	}

	claimed, err := store.Claim(ctx, "PVTI_1")
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if claimed.Status != StatusInProgress {
		t.Fatalf("claimed.Status = %q, want in_progress", claimed.Status)
	}
	if err := store.Heartbeat(ctx, "PVTI_1"); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}

	if err := store.AddComment(ctx, "PVTI_1", "Progress update"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}
	gotComments, err := store.Comments(ctx, "PVTI_1")
	if err != nil || len(gotComments) != 1 || gotComments[0].Body != "Progress update" {
		t.Fatalf("Comments = %+v, err=%v", gotComments, err)
	}

	if err := store.AddLabel(ctx, "PVTI_1", "priority:p0"); err != nil {
		t.Fatalf("AddLabel: %v", err)
	}
	if err := store.Close(ctx, "PVTI_1", CloseInput{Reason: "Merged"}); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closedTask, err := store.Get(ctx, "PVTI_1")
	if err != nil || closedTask.Status != StatusClosed {
		t.Fatalf("Get closed = %+v, err=%v", closedTask, err)
	}

	if _, err := store.Get(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get missing err = %v, want ErrNotFound", err)
	}
	if _, err := store.Dependencies(ctx, "PVTI_1"); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("Dependencies err = %v, want ErrUnsupported", err)
	}
}

func TestGHProjectsConfigAndReadOnly(t *testing.T) {
	if _, err := NewGHProjects(Config{Adapter: AdapterGHProjects}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing owner err = %v, want ErrInvalidConfig", err)
	}
	if _, err := NewGHProjects(Config{Adapter: AdapterGHProjects, GHProjects: &GHProjectsConfig{Owner: "andrew-bierman"}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing project_number err = %v, want ErrInvalidConfig", err)
	}
	if _, err := NewGHProjects(Config{Adapter: AdapterGHProjects, GHProjects: &GHProjectsConfig{Owner: "andrew-bierman", ProjectNumber: 5, Repo: "bad"}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("bad repo err = %v, want ErrInvalidConfig", err)
	}

	store, err := NewGHProjects(Config{
		Adapter:  AdapterGHProjects,
		ReadOnly: true,
		GHProjects: &GHProjectsConfig{
			Owner:         "andrew-bierman",
			ProjectNumber: 5,
			Runner:        &fakeGHProjectsRunner{},
		},
	})
	if err != nil {
		t.Fatalf("NewGHProjects ReadOnly: %v", err)
	}
	if _, err := store.Create(context.Background(), CreateInput{Title: "x"}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("ReadOnly Create err = %v, want ErrReadOnly", err)
	}
}
