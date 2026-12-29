package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/andrew-bierman/taskstore"
)

// call records one TaskStore method call and its arguments after ctx.
type call struct {
	method string
	args   []any
}

// fakeStore is an in-memory TaskStore that records every call and fails any
// method listed in errs.
type fakeStore struct {
	tasks    map[string]taskstore.Task
	comments []taskstore.Comment
	deps     []taskstore.DependencyRef
	caps     taskstore.Capabilities
	metadata string
	errs     map[string]error
	calls    []call
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		tasks: map[string]taskstore.Task{
			"T-1": {ID: "T-1", Title: "First task", Status: taskstore.StatusOpen, Priority: 1},
			"T-2": {ID: "T-2", Title: "Second", Status: taskstore.StatusInProgress, Assignee: "worker-1"},
		},
		errs: map[string]error{},
	}
}

func (s *fakeStore) record(method string, args ...any) error {
	s.calls = append(s.calls, call{method, args})
	return s.errs[method]
}

func (s *fakeStore) all() []taskstore.Task {
	var tasks []taskstore.Task
	for _, id := range slices.Sorted(maps.Keys(s.tasks)) {
		tasks = append(tasks, s.tasks[id])
	}
	return tasks
}

func (s *fakeStore) lookup(id string) (taskstore.Task, error) {
	task, ok := s.tasks[id]
	if !ok {
		return taskstore.Task{}, fmt.Errorf("%w: %s", taskstore.ErrNotFound, id)
	}
	return task, nil
}

func (s *fakeStore) Capabilities(context.Context) (taskstore.Capabilities, error) {
	return s.caps, s.record("Capabilities")
}

func (s *fakeStore) List(_ context.Context, query taskstore.ListQuery) ([]taskstore.Task, error) {
	return s.all(), s.record("List", query)
}

func (s *fakeStore) Ready(_ context.Context, query taskstore.ListQuery) ([]taskstore.Task, error) {
	return s.all(), s.record("Ready", query)
}

func (s *fakeStore) Get(_ context.Context, id string) (taskstore.Task, error) {
	if err := s.record("Get", id); err != nil {
		return taskstore.Task{}, err
	}
	return s.lookup(id)
}

func (s *fakeStore) Create(_ context.Context, input taskstore.CreateInput) (taskstore.Task, error) {
	return taskstore.Task{ID: "T-3", Title: input.Title, Status: taskstore.StatusOpen}, s.record("Create", input)
}

func (s *fakeStore) Update(_ context.Context, id string, input taskstore.UpdateInput) (taskstore.Task, error) {
	if err := s.record("Update", id, input); err != nil {
		return taskstore.Task{}, err
	}
	return s.lookup(id)
}

func (s *fakeStore) Claim(_ context.Context, id string) (taskstore.Task, error) {
	if err := s.record("Claim", id); err != nil {
		return taskstore.Task{}, err
	}
	return s.lookup(id)
}

func (s *fakeStore) Release(_ context.Context, id string) error {
	return s.record("Release", id)
}

func (s *fakeStore) Heartbeat(_ context.Context, id string) error {
	return s.record("Heartbeat", id)
}

func (s *fakeStore) Close(_ context.Context, id string, input taskstore.CloseInput) error {
	return s.record("Close", id, input)
}

func (s *fakeStore) AddDependency(_ context.Context, id, dependsOnID string) error {
	return s.record("AddDependency", id, dependsOnID)
}

func (s *fakeStore) RemoveDependency(_ context.Context, id, dependsOnID string) error {
	return s.record("RemoveDependency", id, dependsOnID)
}

func (s *fakeStore) Dependencies(_ context.Context, id string) ([]taskstore.DependencyRef, error) {
	return s.deps, s.record("Dependencies", id)
}

func (s *fakeStore) AddLabel(_ context.Context, id, label string) error {
	return s.record("AddLabel", id, label)
}

func (s *fakeStore) RemoveLabel(_ context.Context, id, label string) error {
	return s.record("RemoveLabel", id, label)
}

func (s *fakeStore) AddComment(_ context.Context, id, body string) error {
	return s.record("AddComment", id, body)
}

func (s *fakeStore) Comments(_ context.Context, id string) ([]taskstore.Comment, error) {
	return s.comments, s.record("Comments", id)
}

func (s *fakeStore) GetMetadata(_ context.Context, id, key string) (string, error) {
	return s.metadata, s.record("GetMetadata", id, key)
}

func (s *fakeStore) SetMetadata(_ context.Context, id, key, value string) error {
	return s.record("SetMetadata", id, key, value)
}

// revisionStore is a fakeStore that also implements taskstore.Revisioner.
type revisionStore struct {
	*fakeStore
}

func (s revisionStore) Revision(context.Context) (string, error) {
	return "rev-7", s.record("Revision")
}

// result is the outcome of one CLI run. opened lists the configs passed to
// open.
type result struct {
	code   int
	stdout string
	stderr string
	opened []taskstore.Config
}

func runCLI(store taskstore.TaskStore, stdin string, args ...string) result {
	var res result
	var stdout, stderr bytes.Buffer
	open := func(cfg taskstore.Config) (taskstore.TaskStore, error) {
		res.opened = append(res.opened, cfg)
		return store, nil
	}
	res.code = run(context.Background(), args, strings.NewReader(stdin), &stdout, &stderr, open)
	res.stdout = stdout.String()
	res.stderr = stderr.String()
	return res
}

func ptr[T any](v T) *T { return &v }

func TestCommandsCallStoreWithParsedInput(t *testing.T) {
	deferUntil := time.Date(2030, 1, 2, 13, 4, 5, 0, time.UTC)
	fullQuery := taskstore.ListQuery{
		Statuses:        []taskstore.Status{taskstore.StatusOpen, taskstore.StatusClosed},
		IDs:             []string{"T-1", "T-2"},
		Labels:          []string{"api", "a,b"},
		Metadata:        map[string]string{"team": "core", "expr": "a=b"},
		IncludeClosed:   true,
		IncludeComments: true,
		Limit:           5,
	}
	queryFlags := []string{"-status", "open", "-status", "closed", "-id", "T-1", "-id", "T-2", "-label", "api", "-label", "a,b", "-meta", "team=core", "-meta", "expr=a=b", "-all", "-comments", "-limit", "5"}

	tests := []struct {
		name  string
		args  []string
		stdin string
		want  call
	}{
		{name: "caps", args: []string{"caps"}, want: call{"Capabilities", nil}},
		{name: "list defaults", args: []string{"list"}, want: call{"List", []any{taskstore.ListQuery{}}}},
		{name: "list filters", args: append([]string{"list"}, queryFlags...), want: call{"List", []any{fullQuery}}},
		{name: "ready filters", args: append([]string{"ready"}, queryFlags...), want: call{"Ready", []any{fullQuery}}},
		{name: "get", args: []string{"get", "T-1"}, want: call{"Get", []any{"T-1"}}},
		{name: "create title only", args: []string{"create", "-title", "New"}, want: call{"Create", []any{taskstore.CreateInput{Title: "New"}}}},
		{
			name: "create all fields",
			args: []string{"create", "-title", "New", "-description", "Body", "-type", "bug", "-priority", "0", "-assignee", "worker-1", "-label", "a", "-label", "b", "-meta", "k=v"},
			want: call{"Create", []any{taskstore.CreateInput{Title: "New", Description: "Body", Type: "bug", Priority: ptr(0), Assignee: "worker-1", Labels: []string{"a", "b"}, Metadata: map[string]string{"k": "v"}}}},
		},
		{name: "update leaves unset fields nil", args: []string{"update", "T-1", "-title", "Renamed"}, want: call{"Update", []any{"T-1", taskstore.UpdateInput{Title: ptr("Renamed")}}}},
		{name: "update keeps explicit zero values", args: []string{"update", "T-1", "-priority", "0", "-assignee", "", "-description="}, want: call{"Update", []any{"T-1", taskstore.UpdateInput{Description: ptr(""), Priority: ptr(0), Assignee: ptr("")}}}},
		{name: "update status and defer", args: []string{"update", "-status", "deferred", "T-1", "-defer-until", "2030-01-02T15:04:05+02:00"}, want: call{"Update", []any{"T-1", taskstore.UpdateInput{Status: ptr(taskstore.StatusDeferred), DeferUntil: &deferUntil}}}},
		{name: "update clear defer", args: []string{"update", "T-1", "-clear-defer"}, want: call{"Update", []any{"T-1", taskstore.UpdateInput{ClearDefer: true}}}},
		{name: "claim", args: []string{"claim", "T-1"}, want: call{"Claim", []any{"T-1"}}},
		{name: "release", args: []string{"release", "T-1"}, want: call{"Release", []any{"T-1"}}},
		{name: "heartbeat", args: []string{"heartbeat", "T-1"}, want: call{"Heartbeat", []any{"T-1"}}},
		{name: "close defaults", args: []string{"close", "T-1"}, want: call{"Close", []any{"T-1", taskstore.CloseInput{}}}},
		{name: "close all flags", args: []string{"close", "T-1", "-reason", "done", "-if-assignee", "worker-1", "-force"}, want: call{"Close", []any{"T-1", taskstore.CloseInput{Reason: "done", IfAssignee: "worker-1", Force: true}}}},
		{name: "comment argument", args: []string{"comment", "T-1", "hello"}, want: call{"AddComment", []any{"T-1", "hello"}}},
		{name: "comment stdin", args: []string{"comment", "T-1", "-"}, stdin: "line one\nline two\n", want: call{"AddComment", []any{"T-1", "line one\nline two"}}},
		{name: "comment after terminator", args: []string{"comment", "T-1", "--", "-not-a-flag"}, want: call{"AddComment", []any{"T-1", "-not-a-flag"}}},
		{name: "comments", args: []string{"comments", "T-1"}, want: call{"Comments", []any{"T-1"}}},
		{name: "label add", args: []string{"label", "add", "T-1", "api"}, want: call{"AddLabel", []any{"T-1", "api"}}},
		{name: "label rm", args: []string{"label", "rm", "T-1", "api"}, want: call{"RemoveLabel", []any{"T-1", "api"}}},
		{name: "dep add", args: []string{"dep", "add", "T-1", "T-2"}, want: call{"AddDependency", []any{"T-1", "T-2"}}},
		{name: "dep rm", args: []string{"dep", "rm", "T-1", "T-2"}, want: call{"RemoveDependency", []any{"T-1", "T-2"}}},
		{name: "dep list", args: []string{"dep", "list", "T-1"}, want: call{"Dependencies", []any{"T-1"}}},
		{name: "meta get", args: []string{"meta", "get", "T-1", "k"}, want: call{"GetMetadata", []any{"T-1", "k"}}},
		{name: "meta set", args: []string{"meta", "set", "T-1", "k", "v"}, want: call{"SetMetadata", []any{"T-1", "k", "v"}}},
		{name: "meta set empty value", args: []string{"meta", "set", "T-1", "k", ""}, want: call{"SetMetadata", []any{"T-1", "k", ""}}},
		{name: "revision", args: []string{"revision"}, want: call{"Revision", nil}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newFakeStore()
			res := runCLI(revisionStore{store}, tt.stdin, tt.args...)
			if res.code != exitOK {
				t.Fatalf("exit code = %d, want 0; stderr: %s", res.code, res.stderr)
			}
			if res.stderr != "" {
				t.Errorf("stderr = %q, want empty", res.stderr)
			}
			if want := []call{tt.want}; !reflect.DeepEqual(store.calls, want) {
				t.Errorf("calls = %#v, want %#v", store.calls, want)
			}
		})
	}
}

func TestGlobalConfig(t *testing.T) {
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "taskstore.yaml")
	yamlBody := `task_store:
  adapter: tk
  path: /srv/repo
  actor: file-actor
  timeout: 45s
  read_only: true
  env_scrub: [BEADS_*]
`
	jsonPath := filepath.Join(dir, "taskstore.json")
	jsonBody := `{"task_store": {"adapter": "bd-dolt", "path": "/srv/other", "actor": "json-actor", "timeout": "10s"}}`
	for path, body := range map[string]string{yamlPath: yamlBody, jsonPath: jsonBody} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	tests := []struct {
		name string
		args []string
		want taskstore.Config
	}{
		{name: "defaults", want: taskstore.Config{}},
		{
			name: "flags only",
			args: []string{"-adapter", "tk", "-path", "/repo", "-actor", "worker-1", "-timeout", "5s", "-read-only"},
			want: taskstore.Config{Adapter: taskstore.AdapterTK, Path: "/repo", Actor: "worker-1", Timeout: 5 * time.Second, ReadOnly: true},
		},
		{
			name: "yaml file",
			args: []string{"-config", yamlPath},
			want: taskstore.Config{Adapter: taskstore.AdapterTK, Path: "/srv/repo", Actor: "file-actor", Timeout: 45 * time.Second, ReadOnly: true, EnvScrub: []string{"BEADS_*"}},
		},
		{
			name: "json file",
			args: []string{"-config", jsonPath},
			want: taskstore.Config{Adapter: taskstore.AdapterBDDolt, Path: "/srv/other", Actor: "json-actor", Timeout: 10 * time.Second},
		},
		{
			name: "flags override file and keep the rest",
			args: []string{"-actor", "cli-actor", "-read-only=false", "-timeout", "5s", "-config", yamlPath},
			want: taskstore.Config{Adapter: taskstore.AdapterTK, Path: "/srv/repo", Actor: "cli-actor", Timeout: 5 * time.Second, EnvScrub: []string{"BEADS_*"}},
		},
		{
			name: "adapter and path override file",
			args: []string{"-config", jsonPath, "-adapter", "br-sqlite", "-path", "/repo"},
			want: taskstore.Config{Adapter: taskstore.AdapterBRSQLite, Path: "/repo", Actor: "json-actor", Timeout: 10 * time.Second},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := runCLI(newFakeStore(), "", append(slices.Clone(tt.args), "caps")...)
			if res.code != exitOK {
				t.Fatalf("exit code = %d, want 0; stderr: %s", res.code, res.stderr)
			}
			if want := []taskstore.Config{taskstore.ResolveConfig(tt.want)}; !reflect.DeepEqual(res.opened, want) {
				t.Errorf("opened = %+v, want %+v", res.opened, want)
			}
		})
	}
}

func TestInvalidConfigFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.yaml")
	res := runCLI(newFakeStore(), "", "-json", "-config", missing, "caps")
	if res.code != exitUsage {
		t.Errorf("exit code = %d, want %d", res.code, exitUsage)
	}
	if got := decodeError(t, res.stderr).Code; got != "invalid_config" {
		t.Errorf("error code = %q, want invalid_config", got)
	}
	if len(res.opened) != 0 {
		t.Errorf("store opened with %+v, want no open", res.opened)
	}
}

func TestOpenError(t *testing.T) {
	open := func(taskstore.Config) (taskstore.TaskStore, error) {
		return nil, fmt.Errorf("%w: unknown adapter", taskstore.ErrInvalidConfig)
	}
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"caps"}, strings.NewReader(""), &stdout, &stderr, open)
	if code != exitUsage {
		t.Errorf("exit code = %d, want %d", code, exitUsage)
	}
	if want := "taskstore: invalid taskstore config: unknown adapter\n"; stderr.String() != want {
		t.Errorf("stderr = %q, want %q", stderr.String(), want)
	}
}

func TestOutput(t *testing.T) {
	const firstJSON = `{"id":"T-1","title":"First task","status":"open","priority":1}`
	const secondJSON = `{"id":"T-2","title":"Second","status":"in_progress","priority":0,"assignee":"worker-1"}`
	const table = "ID   STATUS       PRI  ASSIGNEE  TITLE\n" +
		"T-1  open         1    -         First task\n" +
		"T-2  in_progress  0    worker-1  Second\n"

	tests := []struct {
		name string
		args []string
		want string
	}{
		{"list table", []string{"list"}, table},
		{"ready table", []string{"ready"}, table},
		{"list json", []string{"-json", "list"}, "[" + firstJSON + "," + secondJSON + "]\n"},
		{"json after command", []string{"ready", "-json", "-limit", "1"}, "[" + firstJSON + "," + secondJSON + "]\n"},
		{"get json", []string{"get", "T-1", "-json"}, firstJSON + "\n"},
		{"claim json", []string{"-json", "claim", "T-2"}, secondJSON + "\n"},
		{"claim table", []string{"claim", "T-1"}, "ID   STATUS  PRI  ASSIGNEE  TITLE\nT-1  open    1    -         First task\n"},
		{"close text", []string{"close", "T-1"}, "closed T-1\n"},
		{"close json", []string{"-json", "close", "T-1"}, `{"ok":true,"id":"T-1"}` + "\n"},
		{"comments text", []string{"comments", "T-1"}, "worker-1 2030-01-02T03:04:05Z\nStarted\n\n-\nDone\n"},
		{"comments json", []string{"-json", "comments", "T-1"}, `[{"issue_id":"T-1","author":"worker-1","body":"Started","created_at":"2030-01-02T03:04:05Z"},{"issue_id":"T-1","body":"Done"}]` + "\n"},
		{"deps text", []string{"dep", "list", "T-1"}, "ID   TYPE    TITLE\nT-2  blocks  -\n"},
		{"deps json", []string{"-json", "dep", "list", "T-1"}, `[{"id":"T-2","type":"blocks"}]` + "\n"},
		{"meta text", []string{"meta", "get", "T-1", "k"}, "a<b\n"},
		{"meta json", []string{"-json", "meta", "get", "T-1", "k"}, `{"id":"T-1","key":"k","value":"a<b"}` + "\n"},
		{"revision text", []string{"revision"}, "rev-7\n"},
		{"revision json", []string{"-json", "revision"}, `{"revision":"rev-7"}` + "\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newFakeStore()
			store.metadata = "a<b"
			store.deps = []taskstore.DependencyRef{{ID: "T-2", Type: "blocks"}}
			store.comments = []taskstore.Comment{
				{IssueID: "T-1", Author: "worker-1", Body: "Started", CreatedAt: ptr(time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC))},
				{IssueID: "T-1", Body: "Done"},
			}
			res := runCLI(revisionStore{store}, "", tt.args...)
			if res.code != exitOK {
				t.Fatalf("exit code = %d, want 0; stderr: %s", res.code, res.stderr)
			}
			if res.stdout != tt.want {
				t.Errorf("stdout =\n%s\nwant\n%s", res.stdout, tt.want)
			}
		})
	}
}

func TestCapabilitiesOutput(t *testing.T) {
	store := newFakeStore()
	store.caps = taskstore.Capabilities{AtomicClaim: true, Metadata: true}

	res := runCLI(store, "", "-json", "caps")
	var got taskstore.Capabilities
	if err := json.Unmarshal([]byte(res.stdout), &got); err != nil {
		t.Fatalf("decode %q: %v", res.stdout, err)
	}
	if got != store.caps {
		t.Errorf("caps = %+v, want %+v", got, store.caps)
	}

	res = runCLI(store, "", "caps")
	rows := make(map[string]string)
	for _, line := range strings.Split(strings.TrimSpace(res.stdout), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			t.Fatalf("line %q has %d fields, want 2", line, len(fields))
		}
		rows[fields[0]] = fields[1]
	}
	for name, want := range map[string]string{"atomic_claim": "true", "metadata": "true", "rename_task": "false"} {
		if rows[name] != want {
			t.Errorf("caps row %s = %q, want %q", name, rows[name], want)
		}
	}
}

func TestGetDetailOutput(t *testing.T) {
	store := newFakeStore()
	store.tasks["T-9"] = taskstore.Task{
		ID:          "T-9",
		Title:       "Tabs\tand\nlines",
		Description: "Red \x1b[31mtext\nsecond line",
		Status:      taskstore.StatusBlocked,
		Priority:    2,
		Labels:      []string{"api", "db"},
		BlockedBy:   []taskstore.DependencyRef{{ID: "T-1"}, {ID: "T-2"}},
		Metadata:    map[string]string{"b": "2", "a": "1"},
	}
	res := runCLI(store, "", "get", "T-9")
	want := "ID:          T-9\n" +
		"Title:       Tabs and lines\n" +
		"Status:      blocked\n" +
		"Priority:    2\n" +
		"Labels:      api, db\n" +
		"Blocked by:  T-1, T-2\n" +
		"Metadata:    a=1\n" +
		"Metadata:    b=2\n" +
		"\nDescription:\nRed [31mtext\nsecond line\n"
	if res.stdout != want {
		t.Errorf("stdout =\n%s\nwant\n%s", res.stdout, want)
	}
}

func TestEmptyResultsEncodeAsArrays(t *testing.T) {
	for _, args := range [][]string{{"list"}, {"ready"}, {"comments", "T-1"}, {"dep", "list", "T-1"}} {
		store := newFakeStore()
		store.tasks = nil
		res := runCLI(store, "", append([]string{"-json"}, args...)...)
		if res.code != exitOK || res.stdout != "[]\n" {
			t.Errorf("%v: code %d stdout %q, want 0 and []", args, res.code, res.stdout)
		}
	}
}

func decodeError(t *testing.T, stderr string) errorDetail {
	t.Helper()
	var body struct {
		Error errorDetail `json:"error"`
	}
	if err := json.Unmarshal([]byte(stderr), &body); err != nil {
		t.Fatalf("decode stderr %q: %v", stderr, err)
	}
	return body.Error
}

func TestErrorsMapToExitCodes(t *testing.T) {
	wrap := func(err error) error { return fmt.Errorf("%w: detail", err) }
	tests := []struct {
		name string
		err  error
		exit int
		want errorDetail
	}{
		{"not found", wrap(taskstore.ErrNotFound), 3, errorDetail{Code: "not_found"}},
		{"lost race", wrap(taskstore.ErrLostRace), 4, errorDetail{Code: "lost_race"}},
		{"lost race owner", wrap(&taskstore.LostRaceError{ID: "T-1", Owner: "worker-2"}), 4, errorDetail{Code: "lost_race", Owner: "worker-2"}},
		{"not owner", wrap(taskstore.ErrNotOwner), 5, errorDetail{Code: "not_owner"}},
		{"unsupported", wrap(taskstore.ErrUnsupported), 6, errorDetail{Code: "unsupported"}},
		{"read only", wrap(taskstore.ErrReadOnly), 7, errorDetail{Code: "read_only"}},
		{"frozen", wrap(taskstore.ErrFrozen), 8, errorDetail{Code: "frozen"}},
		{"output limit", wrap(taskstore.ErrOutputLimit), 9, errorDetail{Code: "output_limit"}},
		{"invalid config", wrap(taskstore.ErrInvalidConfig), 2, errorDetail{Code: "invalid_config"}},
		{"adapter error", &taskstore.AdapterError{Category: "br_cli", Cause: errors.New("exit status 1")}, 1, errorDetail{Code: "adapter_error", Category: "br_cli"}},
		{"adapter error wrapping a sentinel", &taskstore.AdapterError{Category: "br_cli", Cause: taskstore.ErrOutputLimit}, 9, errorDetail{Code: "output_limit", Category: "br_cli"}},
		{"other", errors.New("boom"), 1, errorDetail{Code: "error"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newFakeStore()
			store.errs["Claim"] = tt.err

			res := runCLI(store, "", "-json", "claim", "T-1")
			if res.code != tt.exit {
				t.Errorf("json exit code = %d, want %d", res.code, tt.exit)
			}
			if res.stdout != "" {
				t.Errorf("json stdout = %q, want empty", res.stdout)
			}
			want := tt.want
			want.Message = tt.err.Error()
			if got := decodeError(t, res.stderr); got != want {
				t.Errorf("json error = %+v, want %+v", got, want)
			}

			res = runCLI(store, "", "claim", "T-1")
			if res.code != tt.exit {
				t.Errorf("text exit code = %d, want %d", res.code, tt.exit)
			}
			if want := "taskstore: " + tt.err.Error() + "\n"; res.stderr != want {
				t.Errorf("text stderr = %q, want %q", res.stderr, want)
			}
		})
	}
}

func TestEveryCommandReportsStoreErrors(t *testing.T) {
	tests := []struct {
		method string
		args   []string
	}{
		{"Capabilities", []string{"caps"}},
		{"List", []string{"list"}},
		{"Ready", []string{"ready"}},
		{"Get", []string{"get", "T-1"}},
		{"Create", []string{"create", "-title", "New"}},
		{"Update", []string{"update", "T-1", "-title", "New"}},
		{"Claim", []string{"claim", "T-1"}},
		{"Release", []string{"release", "T-1"}},
		{"Heartbeat", []string{"heartbeat", "T-1"}},
		{"Close", []string{"close", "T-1"}},
		{"AddComment", []string{"comment", "T-1", "hello"}},
		{"Comments", []string{"comments", "T-1"}},
		{"AddLabel", []string{"label", "add", "T-1", "api"}},
		{"RemoveLabel", []string{"label", "rm", "T-1", "api"}},
		{"AddDependency", []string{"dep", "add", "T-1", "T-2"}},
		{"RemoveDependency", []string{"dep", "rm", "T-1", "T-2"}},
		{"Dependencies", []string{"dep", "list", "T-1"}},
		{"GetMetadata", []string{"meta", "get", "T-1", "k"}},
		{"SetMetadata", []string{"meta", "set", "T-1", "k", "v"}},
		{"Revision", []string{"revision"}},
	}
	for _, tt := range tests {
		t.Run(tt.method, func(t *testing.T) {
			store := newFakeStore()
			store.errs[tt.method] = taskstore.ErrFrozen
			res := runCLI(revisionStore{store}, "", tt.args...)
			if res.code != exitFrozen {
				t.Errorf("exit code = %d, want %d", res.code, exitFrozen)
			}
			if res.stdout != "" {
				t.Errorf("stdout = %q, want empty", res.stdout)
			}
		})
	}
}

func TestUsageErrors(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"no command", nil, "missing command"},
		{"unknown command", []string{"sync"}, `unknown command "sync"`},
		{"unknown global flag", []string{"-bogus", "list"}, "-bogus"},
		{"unknown command flag", []string{"list", "-bogus"}, "-bogus"},
		{"blank config", []string{"-config", "", "caps"}, "-config must not be blank"},
		{"blank adapter", []string{"-adapter", " ", "caps"}, "-adapter must not be blank"},
		{"zero timeout", []string{"-timeout", "0s", "caps"}, "-timeout must be positive"},
		{"missing id", []string{"get"}, "missing <id>"},
		{"blank id", []string{"close", ""}, "<id> must not be blank"},
		{"extra argument", []string{"claim", "T-1", "T-2"}, `unexpected argument "T-2"`},
		{"argument to list", []string{"list", "T-1"}, `unexpected argument "T-1"`},
		{"negative limit", []string{"list", "-limit", "-1"}, "-limit must not be negative"},
		{"blank label filter", []string{"list", "-label", ""}, "must not be blank"},
		{"bad metadata filter", []string{"list", "-meta", "novalue"}, "want key=value"},
		{"create without title", []string{"create"}, "-title is required"},
		{"update without fields", []string{"update", "T-1"}, "nothing to update"},
		{"bad defer time", []string{"update", "T-1", "-defer-until", "tomorrow"}, "RFC 3339"},
		{"conflicting defer flags", []string{"update", "T-1", "-clear-defer", "-defer-until", "2030-01-02T03:04:05Z"}, "cannot be combined"},
		{"blank close guard", []string{"close", "T-1", "-if-assignee", ""}, "-if-assignee must not be blank"},
		{"missing comment body", []string{"comment", "T-1"}, "missing <body>"},
		{"missing label action", []string{"label"}, "label: missing add|rm"},
		{"unknown dep action", []string{"dep", "drop", "T-1"}, `dep: unknown action "drop", want add|rm|list`},
		{"missing dep", []string{"dep", "add", "T-1"}, "missing <dep>"},
		{"missing meta value", []string{"meta", "set", "T-1", "k"}, "missing <value>"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newFakeStore()
			res := runCLI(store, "", tt.args...)
			if res.code != exitUsage {
				t.Errorf("exit code = %d, want %d", res.code, exitUsage)
			}
			if !strings.Contains(res.stderr, tt.want) {
				t.Errorf("stderr = %q, want it to contain %q", res.stderr, tt.want)
			}
			if res.stdout != "" {
				t.Errorf("stdout = %q, want empty", res.stdout)
			}
			if len(res.opened) != 0 || len(store.calls) != 0 {
				t.Errorf("store was used: opened %d, calls %+v", len(res.opened), store.calls)
			}

			res = runCLI(store, "", append([]string{"-json"}, tt.args...)...)
			if got := decodeError(t, res.stderr).Code; got != "usage" {
				t.Errorf("json error code = %q, want usage", got)
			}
		})
	}
}

func TestBlankStdinCommentIsRejected(t *testing.T) {
	store := newFakeStore()
	res := runCLI(store, "\n", "comment", "T-1", "-")
	if res.code != exitUsage {
		t.Errorf("exit code = %d, want %d", res.code, exitUsage)
	}
	if len(store.calls) != 0 {
		t.Errorf("calls = %+v, want none", store.calls)
	}
}

func TestCanceledContextStopsStdinRead(t *testing.T) {
	stdin, writer := io.Pipe()
	defer writer.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	store := newFakeStore()
	open := func(taskstore.Config) (taskstore.TaskStore, error) { return store, nil }
	var stdout, stderr bytes.Buffer
	if code := run(ctx, []string{"comment", "T-1", "-"}, stdin, &stdout, &stderr, open); code != exitError {
		t.Errorf("exit code = %d, want %d", code, exitError)
	}
	if len(store.calls) != 0 {
		t.Errorf("calls = %+v, want none", store.calls)
	}
}

func TestRevisionUnsupported(t *testing.T) {
	res := runCLI(newFakeStore(), "", "-json", "revision")
	if res.code != exitUnsupported {
		t.Errorf("exit code = %d, want %d", res.code, exitUnsupported)
	}
	if got := decodeError(t, res.stderr).Code; got != "unsupported" {
		t.Errorf("error code = %q, want unsupported", got)
	}
}

func TestHelp(t *testing.T) {
	for _, args := range [][]string{{"help"}, {"-h"}} {
		res := runCLI(newFakeStore(), "", args...)
		if res.code != exitOK || res.stderr != "" {
			t.Errorf("%v: code %d stderr %q, want 0 and empty", args, res.code, res.stderr)
		}
		for _, cmd := range commands {
			if !strings.Contains(res.stdout, "\n  "+cmd.name+" ") {
				t.Errorf("%v: help does not list %q", args, cmd.name)
			}
		}
	}
	for _, cmd := range commands {
		for _, args := range [][]string{{"help", cmd.name}, {cmd.name, "-h"}} {
			res := runCLI(newFakeStore(), "", args...)
			if res.code != exitOK || len(res.opened) != 0 {
				t.Errorf("%v: code %d opened %d, want 0 and 0", args, res.code, len(res.opened))
			}
			if !strings.Contains(res.stdout, cmd.synopsis) {
				t.Errorf("%v: stdout %q lacks synopsis %q", args, res.stdout, cmd.synopsis)
			}
		}
	}
}
