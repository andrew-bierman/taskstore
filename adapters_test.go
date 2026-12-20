package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func runFakeCLI(mode string, args []string) int {
	logPath := os.Getenv("TASKSTORE_FAKE_CLI_LOG")
	if logPath != "" {
		f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		line, _ := json.Marshal(args)
		_, _ = f.Write(append(line, '\n'))
		_ = f.Close()
	}

	if len(args) == 0 {
		return 1
	}

	switch mode {
	case "br", "bd":
		switch args[0] {
		case "--version":
			fmt.Fprintln(os.Stdout, mode+" 1.0.0")
			return 0
		case "show":
			id := "t-1"
			if len(args) > 1 {
				id = args[1]
			}
			fmt.Fprintf(os.Stdout, `{"id":%q,"title":"Sample","status":"open"}`+"\n", id)
			return 0
		case "list":
			if slices.Contains(args, "--all") {
				fmt.Fprintln(os.Stdout, `[{"id":"t-open","title":"Open","status":"open"},{"id":"t-closed","title":"Closed","status":"closed"}]`)
			} else {
				fmt.Fprintln(os.Stdout, `[{"id":"t-open","title":"Open","status":"open"}]`)
			}
			return 0
		case "update":
			id := "t-1"
			if len(args) > 1 {
				id = args[1]
			}
			title := "Sample"
			for i := 2; i < len(args)-1; i++ {
				if args[i] == "--title" {
					title = args[i+1]
				}
			}
			fmt.Fprintf(os.Stdout, `{"id":%q,"title":%q,"status":"open"}`+"\n", id, title)
			return 0
		case "dep", "comments":
			// Simulate CLI returning empty/whitespace stdout for empty collections.
			fmt.Fprint(os.Stdout, "   \n")
			return 0
		default:
			fmt.Fprintln(os.Stdout, `[]`)
			return 0
		}

	case "tk":
		switch args[0] {
		case "help":
			fmt.Fprintln(os.Stdout, "tk help")
			return 0
		case "ready":
			fmt.Fprintln(os.Stdout, "tk-open [open] Open ticket")
			return 0
		case "blocked":
			return 0
		case "closed":
			fmt.Fprintln(os.Stdout, "tk-closed [closed] Closed ticket")
			return 0
		case "add-note":
			fmt.Fprintln(os.Stderr, "disk full writing note")
			return 1
		case "show":
			id := ""
			if len(args) > 1 {
				id = args[1]
			}
			status := "open"
			if id == "tk-closed" {
				status = "closed"
			}
			fmt.Fprintf(os.Stdout, "---\nid: %s\nstatus: %s\npriority: 2\n---\n# Ticket %s\n", id, status, id)
			return 0
		default:
			return 0
		}
	}

	return 1
}

func readFakeCLILog(t *testing.T, logPath string) [][]string {
	t.Helper()
	data, err := os.ReadFile(logPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("read fake CLI log: %v", err)
	}
	var calls [][]string
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var argv []string
		if err := json.Unmarshal([]byte(line), &argv); err != nil {
			t.Fatalf("decode fake CLI log line %q: %v", line, err)
		}
		calls = append(calls, argv)
	}
	return calls
}

func TestParseSingleOrSliceIssuesNullAndFormats(t *testing.T) {
	for _, input := range []string{"", "   \n\t ", "null", "  null\n"} {
		tasks, err := parseSingleOrSliceIssues([]byte(input))
		if err != nil {
			t.Fatalf("input %q: unexpected error %v", input, err)
		}
		if tasks != nil {
			t.Fatalf("input %q: expected nil tasks, got %+v", input, tasks)
		}
	}

	sliceTasks, err := parseSingleOrSliceIssues([]byte(`[{"id":"a-1","title":"One","status":"open"}]`))
	if err != nil || len(sliceTasks) != 1 || sliceTasks[0].ID != "a-1" {
		t.Fatalf("slice parse: %+v, %v", sliceTasks, err)
	}

	envTasks, err := parseSingleOrSliceIssues([]byte(`{"issues":[{"id":"a-2","title":"Two","status":"closed"}]}`))
	if err != nil || len(envTasks) != 1 || envTasks[0].ID != "a-2" {
		t.Fatalf("envelope parse: %+v, %v", envTasks, err)
	}

	singleTasks, err := parseSingleOrSliceIssues([]byte(`{"id":"a-3","title":"Three","status":"open"}`))
	if err != nil || len(singleTasks) != 1 || singleTasks[0].ID != "a-3" {
		t.Fatalf("single parse: %+v, %v", singleTasks, err)
	}
}

func TestFilterTasksIncludesClosedWhenRequestedInStatuses(t *testing.T) {
	all := []Task{
		{ID: "1", Status: StatusOpen},
		{ID: "2", Status: StatusClosed},
	}

	defaultRes := filterTasks(all, ListQuery{})
	if len(defaultRes) != 1 || defaultRes[0].ID != "1" {
		t.Fatalf("default filter: got %+v", defaultRes)
	}

	explicitClosed := filterTasks(all, ListQuery{Statuses: []Status{StatusClosed}})
	if len(explicitClosed) != 1 || explicitClosed[0].ID != "2" {
		t.Fatalf("Statuses=[StatusClosed] filter: got %+v", explicitClosed)
	}

	includeClosed := filterTasks(all, ListQuery{IncludeClosed: true})
	if len(includeClosed) != 2 {
		t.Fatalf("IncludeClosed filter: got %+v", includeClosed)
	}
}

func TestMapBRErrorNarrowing(t *testing.T) {
	base := errors.New("exit status 1")

	if err := mapBRError("issue not found", base); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	if err := mapBRError("issue already claimed by worker-b", base); !errors.Is(err, ErrLostRace) {
		t.Fatalf("expected ErrLostRace, got %v", err)
	}
	if err := mapBRError("not owner of issue", base); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("expected ErrNotOwner for 'not owner', got %v", err)
	}
	if err := mapBRError("cannot close issue: assignee mismatch", base); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("expected ErrNotOwner for 'cannot close' + 'assignee', got %v", err)
	}

	// Generic error mentioning "assignee" must NOT map to ErrNotOwner.
	err := mapBRError("invalid assignee flag syntax", base)
	if errors.Is(err, ErrNotOwner) {
		t.Fatalf("unexpected ErrNotOwner for generic assignee error: %v", err)
	}
	var aerr *AdapterError
	if !errors.As(err, &aerr) || aerr.Category != "br_cli" {
		t.Fatalf("expected br_cli AdapterError, got %v", err)
	}
}

func TestParseTKShowCRLF(t *testing.T) {
	raw := "---\r\nid: tk-42\r\nstatus: open\r\npriority: 1\r\ntags:\r\n  - backend\r\ndeps:\r\n  - tk-1\r\n---\r\n# CRLF Title\r\n\r\nLine one.\r\nLine two.\r\n\r\n## Notes\r\n\r\nFirst note.\r\n\r\nSecond note.\r\n"
	task, comments, err := parseTKShow(raw)
	if err != nil {
		t.Fatalf("parseTKShow CRLF: %v", err)
	}
	if task.ID != "tk-42" || task.Title != "CRLF Title" || task.Status != StatusOpen {
		t.Fatalf("unexpected task: %+v", task)
	}
	if task.Description != "Line one.\nLine two." {
		t.Fatalf("unexpected description: %q", task.Description)
	}
	if len(task.BlockedBy) != 1 || task.BlockedBy[0].ID != "tk-1" {
		t.Fatalf("unexpected deps: %+v", task.BlockedBy)
	}
	if len(comments) != 2 || comments[0].Body != "First note." || comments[1].Body != "Second note." {
		t.Fatalf("unexpected comments: %+v", comments)
	}
}

func TestBRSQLiteEdgeCases(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "br.log")
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	t.Setenv("TASKSTORE_FAKE_CLI_MODE", "br")
	t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

	store, err := NewBRSQLite(Config{
		Adapter: AdapterBRSQLite,
		Path:    t.TempDir(),
		Binary:  os.Args[0],
		Actor:   "worker-a",
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewBRSQLite: %v", err)
	}
	ctx := context.Background()

	caps, err := store.Capabilities(ctx)
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	wantCaps := Capabilities{
		RenameTask:    true,
		AtomicClaim:   true,
		MutableLabels: true,
		Dependencies:  true,
		ListComments:  true,
	}
	if caps != wantCaps {
		t.Fatalf("Capabilities = %+v, want %+v", caps, wantCaps)
	}

	if _, err := store.Create(ctx, CreateInput{Title: "With meta", Metadata: map[string]string{"k": "v"}}); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported for Create with Metadata, got %v", err)
	}

	got, err := store.Update(ctx, "t-1", UpdateInput{})
	if err != nil || got.ID != "t-1" {
		t.Fatalf("no-op Update = %+v, %v", got, err)
	}

	closedTasks, err := store.List(ctx, ListQuery{Statuses: []Status{StatusClosed}})
	if err != nil || len(closedTasks) != 1 || closedTasks[0].ID != "t-closed" {
		t.Fatalf("List(StatusClosed) = %+v, %v", closedTasks, err)
	}

	calls := readFakeCLILog(t, logPath)
	for _, argv := range calls {
		if len(argv) > 0 && argv[0] == "update" {
			t.Fatalf("no-op Update unexpectedly invoked br update: %v", argv)
		}
		if len(argv) > 0 && argv[0] == "create" {
			t.Fatalf("Create with Metadata unexpectedly invoked br create: %v", argv)
		}
	}

	newTitle := "Updated title"
	updated, err := store.Update(ctx, "t-1", UpdateInput{Title: &newTitle, ClearDefer: true})
	if err != nil || updated.Title != newTitle {
		t.Fatalf("populated Update = %+v, %v", updated, err)
	}
	calls = readFakeCLILog(t, logPath)
	var sawUpdate bool
	for _, argv := range calls {
		if len(argv) > 0 && argv[0] == "update" {
			sawUpdate = true
			if !slices.Contains(argv, "--title") || !slices.Contains(argv, newTitle) || !slices.Contains(argv, "--defer") {
				t.Fatalf("unexpected br update args: %v", argv)
			}
		}
	}
	if !sawUpdate {
		t.Fatalf("expected populated Update to invoke br update, calls=%v", calls)
	}

	deps, err := store.Dependencies(ctx, "t-1")
	if err != nil || deps != nil {
		t.Fatalf("empty br Dependencies = %+v, %v", deps, err)
	}
	comments, err := store.Comments(ctx, "t-1")
	if err != nil || comments != nil {
		t.Fatalf("empty br Comments = %+v, %v", comments, err)
	}
}

func TestBDDoltEdgeCases(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "bd.log")
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	t.Setenv("TASKSTORE_FAKE_CLI_MODE", "bd")
	t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

	store, err := NewBDDolt(Config{
		Adapter: AdapterBDDolt,
		Path:    t.TempDir(),
		Binary:  os.Args[0],
		Actor:   "worker-bd",
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewBDDolt: %v", err)
	}
	ctx := context.Background()

	caps, err := store.Capabilities(ctx)
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	wantCaps := Capabilities{
		RenameTask:     true,
		AtomicClaim:    true,
		CrossHostClaim: true,
		Metadata:       true,
		MutableLabels:  true,
		Dependencies:   true,
		ListComments:   true,
	}
	if caps != wantCaps {
		t.Fatalf("Capabilities = %+v, want %+v", caps, wantCaps)
	}

	for _, badKey := range []string{"", "   ", "bad=key", "="} {
		if err := store.SetMetadata(ctx, "t-1", badKey, "val"); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("SetMetadata(%q): expected ErrInvalidConfig, got %v", badKey, err)
		}
	}

	got, err := store.Update(ctx, "t-1", UpdateInput{})
	if err != nil || got.ID != "t-1" {
		t.Fatalf("no-op Update = %+v, %v", got, err)
	}

	closedTasks, err := store.List(ctx, ListQuery{Statuses: []Status{StatusClosed}})
	if err != nil || len(closedTasks) != 1 || closedTasks[0].ID != "t-closed" {
		t.Fatalf("List(StatusClosed) = %+v, %v", closedTasks, err)
	}

	calls := readFakeCLILog(t, logPath)
	for _, argv := range calls {
		if len(argv) > 0 && argv[0] == "update" {
			t.Fatalf("unexpected bd update call: %v", argv)
		}
	}

	newTitle := "Updated dolt title"
	updated, err := store.Update(ctx, "t-1", UpdateInput{Title: &newTitle, ClearDefer: true})
	if err != nil || updated.Title != newTitle {
		t.Fatalf("populated Update = %+v, %v", updated, err)
	}
	calls = readFakeCLILog(t, logPath)
	var sawUpdate bool
	for _, argv := range calls {
		if len(argv) > 0 && argv[0] == "update" {
			sawUpdate = true
			if !slices.Contains(argv, "--title") || !slices.Contains(argv, newTitle) || !slices.Contains(argv, "--defer") {
				t.Fatalf("unexpected bd update args: %v", argv)
			}
		}
	}
	if !sawUpdate {
		t.Fatalf("expected populated Update to invoke bd update, calls=%v", calls)
	}

	deps, err := store.Dependencies(ctx, "t-1")
	if err != nil || deps != nil {
		t.Fatalf("empty bd Dependencies = %+v, %v", deps, err)
	}
	comments, err := store.Comments(ctx, "t-1")
	if err != nil || comments != nil {
		t.Fatalf("empty bd Comments = %+v, %v", comments, err)
	}
}

func TestTKEdgeCases(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "tk.log")
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	t.Setenv("TASKSTORE_FAKE_CLI_MODE", "tk")
	t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

	store, err := NewTK(Config{
		Adapter: AdapterTK,
		Path:    t.TempDir(),
		Binary:  os.Args[0],
		Actor:   "worker-tk",
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewTK: %v", err)
	}
	ctx := context.Background()

	caps, err := store.Capabilities(ctx)
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	wantCaps := Capabilities{
		Dependencies: true,
		ListComments: true,
	}
	if caps != wantCaps {
		t.Fatalf("Capabilities = %+v, want %+v", caps, wantCaps)
	}

	if _, err := store.Create(ctx, CreateInput{Title: "With meta", Metadata: map[string]string{"k": "v"}}); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported for TK Create with Metadata, got %v", err)
	}

	closedTasks, err := store.List(ctx, ListQuery{Statuses: []Status{StatusClosed}})
	if err != nil || len(closedTasks) != 1 || closedTasks[0].ID != "tk-closed" {
		t.Fatalf("List(StatusClosed) = %+v, %v", closedTasks, err)
	}

	calls := readFakeCLILog(t, logPath)
	sawClosed := false
	for _, argv := range calls {
		if len(argv) > 0 && argv[0] == "create" {
			t.Fatalf("Create with Metadata unexpectedly invoked tk create: %v", argv)
		}
		if len(argv) > 0 && argv[0] == "closed" {
			sawClosed = true
		}
	}
	if !sawClosed {
		t.Fatalf("expected tk closed subcommand to be invoked, calls=%v", calls)
	}

	// TK.Close must propagate add-note failure and not invoke tk close.
	if err := store.Close(ctx, "tk-open", CloseInput{Reason: "done"}); err == nil {
		t.Fatal("expected TK.Close to propagate add-note error")
	}
	for _, argv := range readFakeCLILog(t, logPath) {
		if len(argv) > 0 && argv[0] == "close" {
			t.Fatalf("TK.Close invoked close after add-note failed: %v", argv)
		}
	}
}
