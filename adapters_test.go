package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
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

	if os.Getenv("TASKSTORE_FAKE_CLI_SLEEP") == "1" {
		if ready := os.Getenv("TASKSTORE_FAKE_CLI_READY_FILE"); ready != "" {
			_ = os.WriteFile(ready, []byte("ready"), 0o600)
		}
		time.Sleep(30 * time.Second)
		return 0
	}

	if countFile := os.Getenv("TASKSTORE_FAKE_CLI_COUNT_FILE"); countFile != "" {
		count := 0
		if raw, err := os.ReadFile(countFile); err == nil {
			count, _ = strconv.Atoi(strings.TrimSpace(string(raw)))
		}
		count++
		_ = os.WriteFile(countFile, []byte(strconv.Itoa(count)), 0o600)
		if failCountStr := os.Getenv("TASKSTORE_FAKE_CLI_FAIL_COUNT"); failCountStr != "" {
			failCount, _ := strconv.Atoi(failCountStr)
			if count <= failCount {
				if ready := os.Getenv("TASKSTORE_FAKE_CLI_READY_FILE"); ready != "" {
					tmp := ready + ".tmp"
					if os.WriteFile(tmp, []byte(strconv.Itoa(count)), 0o600) == nil {
						_ = os.Rename(tmp, ready)
					}
				}
				if msg := os.Getenv("TASKSTORE_FAKE_CLI_ERR_MSG"); msg != "" {
					fmt.Fprintln(os.Stderr, msg)
				}
				code := 1
				if codeStr := os.Getenv("TASKSTORE_FAKE_CLI_EXIT_CODE"); codeStr != "" {
					if parsed, err := strconv.Atoi(codeStr); err == nil {
						code = parsed
					}
				}
				return code
			}
		}
	} else if codeStr := os.Getenv("TASKSTORE_FAKE_CLI_EXIT_CODE"); codeStr != "" {
		if msg := os.Getenv("TASKSTORE_FAKE_CLI_ERR_MSG"); msg != "" {
			fmt.Fprintln(os.Stderr, msg)
		}
		if code, err := strconv.Atoi(codeStr); err == nil {
			return code
		}
		return 1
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
		case "--readonly":
			if len(args) > 1 {
				switch args[1] {
				case "export":
					fmt.Fprintln(os.Stdout, `{"_type":"issue","id":"t-open","title":"Open","description":"desc","design":"des","notes":"note","acceptance_criteria":"ac","status":"open","comments":[{"id":"c-1","issue_id":"t-open","author":"alice","text":"exported comment"}]}`)
					fmt.Fprintln(os.Stdout, `{"_type":"issue","id":"t-closed","title":"Closed","status":"closed"}`)
					return 0
				case "list":
					fmt.Fprintln(os.Stdout, `[{"id":"t-open","title":"Open","status":"open"}]`)
					return 0
				case "show":
					id := "t-1"
					if len(args) > 2 {
						id = args[2]
					}
					fmt.Fprintf(os.Stdout, `{"id":%q,"title":"Sample","status":"open"}`+"\n", id)
					return 0
				case "dep", "comments":
					fmt.Fprint(os.Stdout, "   \n")
					return 0
				}
			}
			fmt.Fprintln(os.Stdout, `[]`)
			return 0
		default:
			fmt.Fprintln(os.Stdout, `[]`)
			return 0
		}

	case "big-stdout":
		// Emit >2 KiB containing "not found" to verify MaxOutputBytes fails with
		// ErrOutputLimit and is never misclassified as ErrNotFound.
		payload := strings.Repeat("issue not found padding ", 128)
		fmt.Fprintf(os.Stdout, `[{"id":"t-big","title":%q,"status":"open"}]`+"\n", payload)
		return 0

	case "br-show-notfound":
		switch args[0] {
		case "list":
			fmt.Fprintln(os.Stdout, `{"issues":[{"id":"t-alive","title":"Alive","status":"open","dependency_count":1},{"id":"t-gone","title":"Gone","status":"open","dependency_count":1}]}`)
			return 0
		case "show":
			// Simulate t-gone deleted between br list and batched br show.
			fmt.Fprintln(os.Stderr, `{"error":{"code":"ISSUE_NOT_FOUND","message":"issue t-gone not found"}}`)
			return 3
		case "dep":
			if len(args) >= 3 && args[1] == "list" {
				if args[2] == "t-alive" {
					fmt.Fprintln(os.Stdout, `[{"issue_id":"t-alive","depends_on_id":"t-blocker","title":"Blocker","type":"blocks"}]`)
					return 0
				}
				fmt.Fprintln(os.Stderr, `{"error":{"code":"ISSUE_NOT_FOUND","message":"issue t-gone not found"}}`)
				return 3
			}
			return 1
		case "comments":
			if len(args) >= 3 && args[1] == "list" {
				if args[2] == "t-alive" {
					fmt.Fprintln(os.Stdout, `[{"id":7,"issue_id":"t-alive","author":"alice","text":"surviving comment"}]`)
					return 0
				}
				fmt.Fprintln(os.Stderr, `{"error":{"code":"ISSUE_NOT_FOUND","message":"issue t-gone not found"}}`)
				return 3
			}
			return 1
		default:
			fmt.Fprintln(os.Stderr, "unsupported subcommand")
			return 1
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
	clearTrackerEnv(t)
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
		BulkComments:  true,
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
	clearTrackerEnv(t)
	logPath := filepath.Join(t.TempDir(), "bd.log")
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	t.Setenv("TASKSTORE_FAKE_CLI_MODE", "bd")
	t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

	store, err := NewBDDolt(Config{
		Adapter: AdapterBDDolt,
		Path:    anchoredTempDir(t),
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
		BulkComments:   true,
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
	clearTrackerEnv(t)
	isolateFakeTK(t)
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
		BulkComments: true,
		Revision:     true,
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
	err = store.Close(ctx, "tk-open", CloseInput{Reason: "done"})
	if err == nil {
		t.Fatal("expected TK.Close to propagate add-note error")
	}
	var aerr *AdapterError
	if !errors.As(err, &aerr) || aerr.Category != "tk_cli" || !strings.Contains(err.Error(), "disk full writing note") {
		t.Fatalf("expected tk_cli AdapterError with note failure, got %v", err)
	}
	for _, argv := range readFakeCLILog(t, logPath) {
		if len(argv) > 0 && argv[0] == "close" {
			t.Fatalf("TK.Close invoked close after add-note failed: %v", argv)
		}
	}

	// TK.Close with mismatched IfAssignee must fail with ErrLostRace before add-note or close.
	callsBefore := len(readFakeCLILog(t, logPath))
	if err := store.Close(ctx, "tk-open", CloseInput{IfAssignee: "other-actor", Reason: "done"}); !errors.Is(err, ErrLostRace) {
		t.Fatalf("expected ErrLostRace for TK.Close IfAssignee mismatch, got %v", err)
	}
	for _, argv := range readFakeCLILog(t, logPath)[callsBefore:] {
		if len(argv) > 0 && (argv[0] == "add-note" || argv[0] == "close") {
			t.Fatalf("TK.Close unexpectedly invoked %q after IfAssignee mismatch: %v", argv[0], argv)
		}
	}
}

func TestIsTransientBRLock(t *testing.T) {
	for _, msg := range []string{
		"error: database is locked",
		"sqlite_busy while acquiring lock",
		"failed to acquire .write.lock",
		"resource temporarily unavailable",
	} {
		if !isTransientBRLock(msg) {
			t.Errorf("isTransientBRLock(%q) = false, want true", msg)
		}
	}
	for _, msg := range []string{
		"issue not found",
		"already claimed by worker-b",
		"context deadline exceeded",
		"permission denied",
	} {
		if isTransientBRLock(msg) {
			t.Errorf("isTransientBRLock(%q) = true, want false", msg)
		}
	}
}

func TestBRSQLiteTransientLockRetry(t *testing.T) {
	t.Run("succeeds_on_second_attempt", func(t *testing.T) {
		dir := t.TempDir()
		countFile := filepath.Join(dir, "count")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_MODE", "br")
		t.Setenv("TASKSTORE_FAKE_CLI_COUNT_FILE", countFile)
		t.Setenv("TASKSTORE_FAKE_CLI_FAIL_COUNT", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_ERR_MSG", "SQLITE_BUSY: database is locked")

		store, err := NewBRSQLite(Config{
			Adapter: AdapterBRSQLite,
			Path:    dir,
			Binary:  os.Args[0],
			Actor:   "worker-a",
			Timeout: 10 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewBRSQLite: %v", err)
		}

		got, err := store.Get(context.Background(), "t-retry")
		if err != nil {
			t.Fatalf("Get failed after transient lock: %v", err)
		}
		if got.ID != "t-retry" {
			t.Fatalf("got ID %q, want %q", got.ID, "t-retry")
		}
		rawCount, err := os.ReadFile(countFile)
		if err != nil {
			t.Fatalf("read count file: %v", err)
		}
		if strings.TrimSpace(string(rawCount)) != "2" {
			t.Fatalf("attempts = %q, want 2", strings.TrimSpace(string(rawCount)))
		}
	})

	t.Run("exhausts_max_attempts_on_persistent_lock", func(t *testing.T) {
		dir := t.TempDir()
		countFile := filepath.Join(dir, "count")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_MODE", "br")
		t.Setenv("TASKSTORE_FAKE_CLI_COUNT_FILE", countFile)
		t.Setenv("TASKSTORE_FAKE_CLI_FAIL_COUNT", "99")
		t.Setenv("TASKSTORE_FAKE_CLI_ERR_MSG", "database is locked")

		store, err := NewBRSQLite(Config{
			Adapter: AdapterBRSQLite,
			Path:    dir,
			Binary:  os.Args[0],
			Actor:   "worker-a",
			Timeout: 10 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewBRSQLite: %v", err)
		}

		_, err = store.Get(context.Background(), "t-locked")
		var aerr *AdapterError
		if !errors.As(err, &aerr) || aerr.Category != "br_cli" {
			t.Fatalf("expected br_cli AdapterError after max retries, got %v", err)
		}
		rawCount, readErr := os.ReadFile(countFile)
		if readErr != nil {
			t.Fatalf("read count file: %v", readErr)
		}
		if strings.TrimSpace(string(rawCount)) != "6" {
			t.Fatalf("attempts = %q, want 6", strings.TrimSpace(string(rawCount)))
		}
	})

	t.Run("aborts_promptly_when_context_canceled_during_backoff", func(t *testing.T) {
		dir := t.TempDir()
		countFile := filepath.Join(dir, "count")
		readyFile := filepath.Join(dir, "ready")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_MODE", "br")
		t.Setenv("TASKSTORE_FAKE_CLI_COUNT_FILE", countFile)
		t.Setenv("TASKSTORE_FAKE_CLI_FAIL_COUNT", "99")
		t.Setenv("TASKSTORE_FAKE_CLI_READY_FILE", readyFile)
		t.Setenv("TASKSTORE_FAKE_CLI_ERR_MSG", "failed to acquire write.lock: temporarily unavailable")

		store, err := NewBRSQLite(Config{
			Adapter: AdapterBRSQLite,
			Path:    dir,
			Binary:  os.Args[0],
			Actor:   "worker-a",
			Timeout: 10 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewBRSQLite: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		done := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		defer func() {
			close(done)
			wg.Wait()
		}()

		go func() {
			defer wg.Done()
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				if raw, err := os.ReadFile(readyFile); err == nil && strings.TrimSpace(string(raw)) == "2" {
					// Wait briefly after attempt 2 fails so br.run enters the 60-100ms backoff select.
					select {
					case <-done:
						return
					case <-time.After(15 * time.Millisecond):
					}
					cancel()
					return
				}
				select {
				case <-done:
					return
				case <-time.After(5 * time.Millisecond):
				}
			}
			cancel()
		}()

		start := time.Now()
		_, err = store.Get(ctx, "t-cancel-backoff")
		elapsed := time.Since(start)

		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled during backoff, got %v", err)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("retry loop did not abort promptly on cancel: elapsed=%v", elapsed)
		}
		rawCount, readErr := os.ReadFile(countFile)
		if readErr != nil {
			t.Fatalf("read count file: %v", readErr)
		}
		attempts, _ := strconv.Atoi(strings.TrimSpace(string(rawCount)))
		if attempts < 1 || attempts >= 6 {
			t.Fatalf("expected fewer than 6 attempts before cancel, got %d", attempts)
		}
	})
}

func TestBDDoltSetMetadataAndErrorMapping(t *testing.T) {
	t.Run("set_metadata_valid_key_with_equals_in_value", func(t *testing.T) {
		dir := t.TempDir()
		logPath := filepath.Join(dir, "bd.log")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_MODE", "bd")
		t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

		store, err := NewBDDolt(Config{
			Adapter: AdapterBDDolt,
			Path:    dir,
			Binary:  os.Args[0],
			Actor:   "worker-bd",
			Timeout: 10 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewBDDolt: %v", err)
		}

		if err := store.SetMetadata(context.Background(), "bd-42", "k", "a=b=c"); err != nil {
			t.Fatalf("SetMetadata: %v", err)
		}
		calls := readFakeCLILog(t, logPath)
		if len(calls) != 1 {
			t.Fatalf("expected 1 bd invocation, got %v", calls)
		}
		argv := calls[0]
		if len(argv) < 4 || argv[0] != "update" || argv[1] != "bd-42" {
			t.Fatalf("unexpected bd update argv: %v", argv)
		}
		idx := slices.Index(argv, "--set-metadata")
		if idx == -1 || idx+1 >= len(argv) || argv[idx+1] != "k=a=b=c" {
			t.Fatalf("expected --set-metadata k=a=b=c in %v", argv)
		}
	})

	errCases := []struct {
		name     string
		exitCode string
		errMsg   string
		wantIs   error
		wantCat  string
	}{
		{
			name:     "exit_code_13_maps_to_lost_race",
			exitCode: "13",
			errMsg:   "cas conflict",
			wantIs:   ErrLostRace,
		},
		{
			name:     "not_found_maps_to_err_not_found",
			exitCode: "1",
			errMsg:   "Error: issue bd-999 not found",
			wantIs:   ErrNotFound,
		},
		{
			name:     "cannot_close_assignee_maps_to_err_not_owner",
			exitCode: "1",
			errMsg:   "cannot close issue: assignee belongs to worker-other",
			wantIs:   ErrNotOwner,
		},
		{
			name:     "generic_assignee_error_is_adapter_error",
			exitCode: "1",
			errMsg:   "invalid assignee syntax",
			wantCat:  "bd_cli",
		},
		{
			name:     "other_cli_error_is_adapter_error",
			exitCode: "2",
			errMsg:   "dolt remote unreachable",
			wantCat:  "bd_cli",
		},
	}

	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
			t.Setenv("TASKSTORE_FAKE_CLI_MODE", "bd")
			t.Setenv("TASKSTORE_FAKE_CLI_EXIT_CODE", tc.exitCode)
			t.Setenv("TASKSTORE_FAKE_CLI_ERR_MSG", tc.errMsg)

			store, err := NewBDDolt(Config{
				Adapter: AdapterBDDolt,
				Path:    dir,
				Binary:  os.Args[0],
				Actor:   "worker-bd",
				Timeout: 10 * time.Second,
			})
			if err != nil {
				t.Fatalf("NewBDDolt: %v", err)
			}

			_, err = store.Get(context.Background(), "bd-1")
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if tc.wantIs != nil {
				if !errors.Is(err, tc.wantIs) {
					t.Fatalf("expected errors.Is(err, %v), got %v", tc.wantIs, err)
				}
				return
			}
			if errors.Is(err, ErrNotFound) || errors.Is(err, ErrLostRace) || errors.Is(err, ErrNotOwner) {
				t.Fatalf("unexpected sentinel match for %q: %v", tc.errMsg, err)
			}
			var aerr *AdapterError
			if !errors.As(err, &aerr) || aerr.Category != tc.wantCat {
				t.Fatalf("expected AdapterError(%q), got %v", tc.wantCat, err)
			}
		})
	}
}

func TestDefaultListExcludesClosedAcrossAdapters(t *testing.T) {
	ctx := context.Background()

	t.Run("br_sqlite_omits_all_flag", func(t *testing.T) {
		dir := t.TempDir()
		logPath := filepath.Join(dir, "br.log")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_MODE", "br")
		t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

		store, err := NewBRSQLite(Config{Path: dir, Binary: os.Args[0], Timeout: 10 * time.Second})
		if err != nil {
			t.Fatalf("NewBRSQLite: %v", err)
		}
		tasks, err := store.List(ctx, ListQuery{})
		if err != nil || len(tasks) != 1 || tasks[0].ID != "t-open" {
			t.Fatalf("List({}) = %+v, %v", tasks, err)
		}
		calls := readFakeCLILog(t, logPath)
		if len(calls) != 1 || calls[0][0] != "list" {
			t.Fatalf("unexpected br calls: %v", calls)
		}
		if slices.Contains(calls[0], "--all") {
			t.Fatalf("default BRSQLite.List unexpectedly passed --all: %v", calls[0])
		}
	})

	t.Run("bd_dolt_omits_all_flag", func(t *testing.T) {
		dir := t.TempDir()
		logPath := filepath.Join(dir, "bd.log")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_MODE", "bd")
		t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

		store, err := NewBDDolt(Config{Adapter: AdapterBDDolt, Path: dir, Binary: os.Args[0], Timeout: 10 * time.Second})
		if err != nil {
			t.Fatalf("NewBDDolt: %v", err)
		}
		tasks, err := store.List(ctx, ListQuery{})
		if err != nil || len(tasks) != 1 || tasks[0].ID != "t-open" {
			t.Fatalf("List({}) = %+v, %v", tasks, err)
		}
		calls := readFakeCLILog(t, logPath)
		if len(calls) != 1 || calls[0][0] != "list" {
			t.Fatalf("unexpected bd calls: %v", calls)
		}
		if slices.Contains(calls[0], "--all") {
			t.Fatalf("default BDDolt.List unexpectedly passed --all: %v", calls[0])
		}
	})

	t.Run("tk_skips_closed_subcommand", func(t *testing.T) {
		isolateFakeTK(t)
		dir := t.TempDir()
		logPath := filepath.Join(dir, "tk.log")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_MODE", "tk")
		t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

		store, err := NewTK(Config{Adapter: AdapterTK, Path: dir, Binary: os.Args[0], Timeout: 10 * time.Second})
		if err != nil {
			t.Fatalf("NewTK: %v", err)
		}
		tasks, err := store.List(ctx, ListQuery{})
		if err != nil || len(tasks) != 1 || tasks[0].ID != "tk-open" {
			t.Fatalf("List({}) = %+v, %v", tasks, err)
		}
		for _, argv := range readFakeCLILog(t, logPath) {
			if len(argv) > 0 && argv[0] == "closed" {
				t.Fatalf("default TK.List unexpectedly invoked tk closed: %v", argv)
			}
		}
	})

	t.Run("command_sends_include_closed_false", func(t *testing.T) {
		capturePath := filepath.Join(t.TempDir(), "req.json")
		store := newTestCommandStore(t, "worker-cmd", "capture-dispatchable", capturePath)

		if _, err := store.List(ctx, ListQuery{}); err != nil {
			t.Fatalf("Command.List({}): %v", err)
		}
		raw, err := os.ReadFile(capturePath)
		if err != nil {
			t.Fatalf("read captured request: %v", err)
		}
		var req struct {
			Method string `json:"method"`
			Params struct {
				Query rpcQuery `json:"query"`
			} `json:"params"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			t.Fatalf("decode captured request %q: %v", string(raw), err)
		}
		if req.Method != "dispatchable" {
			t.Fatalf("method = %q, want dispatchable", req.Method)
		}
		if req.Params.Query.IncludeClosed {
			t.Fatalf("expected IncludeClosed=false for default ListQuery{}, got %+v", req.Params.Query)
		}
		if !req.Params.Query.Unlimited {
			t.Fatalf("expected Unlimited=true for Limit=0, got %+v", req.Params.Query)
		}
	})
}

func TestAdaptersTimeoutAndCancelWrapAdapterError(t *testing.T) {
	adapters := []struct {
		name         string
		wantCategory string
		open         func(t *testing.T, readyFile string, timeout time.Duration) TaskStore
	}{
		{
			name:         "br-sqlite",
			wantCategory: "br_cli",
			open: func(t *testing.T, readyFile string, timeout time.Duration) TaskStore {
				t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
				t.Setenv("TASKSTORE_FAKE_CLI_MODE", "br")
				t.Setenv("TASKSTORE_FAKE_CLI_SLEEP", "1")
				t.Setenv("TASKSTORE_FAKE_CLI_READY_FILE", readyFile)
				s, err := NewBRSQLite(Config{Path: t.TempDir(), Binary: os.Args[0], Timeout: timeout})
				if err != nil {
					t.Fatalf("NewBRSQLite: %v", err)
				}
				return s
			},
		},
		{
			name:         "bd-dolt",
			wantCategory: "bd_cli",
			open: func(t *testing.T, readyFile string, timeout time.Duration) TaskStore {
				t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
				t.Setenv("TASKSTORE_FAKE_CLI_MODE", "bd")
				t.Setenv("TASKSTORE_FAKE_CLI_SLEEP", "1")
				t.Setenv("TASKSTORE_FAKE_CLI_READY_FILE", readyFile)
				s, err := NewBDDolt(Config{Adapter: AdapterBDDolt, Path: t.TempDir(), Binary: os.Args[0], Timeout: timeout})
				if err != nil {
					t.Fatalf("NewBDDolt: %v", err)
				}
				return s
			},
		},
		{
			name:         "tk",
			wantCategory: "tk_cli",
			open: func(t *testing.T, readyFile string, timeout time.Duration) TaskStore {
				t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
				t.Setenv("TASKSTORE_FAKE_CLI_MODE", "tk")
				t.Setenv("TASKSTORE_FAKE_CLI_SLEEP", "1")
				t.Setenv("TASKSTORE_FAKE_CLI_READY_FILE", readyFile)
				s, err := NewTK(Config{Adapter: AdapterTK, Path: t.TempDir(), Binary: os.Args[0], Timeout: timeout})
				if err != nil {
					t.Fatalf("NewTK: %v", err)
				}
				return s
			},
		},
		{
			name:         "command",
			wantCategory: "tracker_request",
			open: func(t *testing.T, readyFile string, timeout time.Duration) TaskStore {
				t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
				s, err := NewCommand(Config{
					Adapter: AdapterCommand,
					Path:    t.TempDir(),
					Command: []string{os.Args[0], commandHelperFlag, "sleep", readyFile},
					Timeout: timeout,
				})
				if err != nil {
					t.Fatalf("NewCommand: %v", err)
				}
				return s
			},
		},
	}

	assertWrappedCtxErr := func(t *testing.T, err error, wantCategory string, wantCtxErr error) {
		t.Helper()
		if err == nil {
			t.Fatalf("expected error wrapping %v, got nil", wantCtxErr)
		}
		var aerr *AdapterError
		if !errors.As(err, &aerr) {
			t.Fatalf("expected *AdapterError, got %T (%v)", err, err)
		}
		if aerr.Category != wantCategory {
			t.Fatalf("AdapterError.Category = %q, want %q", aerr.Category, wantCategory)
		}
		if !errors.Is(aerr.Unwrap(), wantCtxErr) || !errors.Is(err, wantCtxErr) {
			t.Fatalf("expected AdapterError.Unwrap() to match %v, got %v", wantCtxErr, err)
		}
		for _, sentinel := range []error{ErrNotFound, ErrLostRace, ErrNotOwner} {
			if errors.Is(err, sentinel) {
				t.Fatalf("timeout/cancel error misclassified as %v: %v", sentinel, err)
			}
		}
	}

	for _, ad := range adapters {
		t.Run(ad.name+"/timeout", func(t *testing.T) {
			readyFile := filepath.Join(t.TempDir(), "ready")
			store := ad.open(t, readyFile, 150*time.Millisecond)
			_, err := store.Get(context.Background(), "t-1")
			assertWrappedCtxErr(t, err, ad.wantCategory, context.DeadlineExceeded)
		})

		t.Run(ad.name+"/cancel", func(t *testing.T) {
			readyFile := filepath.Join(t.TempDir(), "ready")
			store := ad.open(t, readyFile, 10*time.Second)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			done := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(1)
			defer func() {
				close(done)
				wg.Wait()
			}()

			go func() {
				defer wg.Done()
				deadline := time.Now().Add(3 * time.Second)
				for time.Now().Before(deadline) {
					if _, err := os.Stat(readyFile); err == nil {
						cancel()
						return
					}
					select {
					case <-done:
						return
					case <-time.After(5 * time.Millisecond):
					}
				}
				cancel()
			}()

			_, err := store.Get(ctx, "t-1")
			assertWrappedCtxErr(t, err, ad.wantCategory, context.Canceled)
		})
	}
}

func TestBRSQLiteListShowNotFoundFallback(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "br.log")
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	t.Setenv("TASKSTORE_FAKE_CLI_MODE", "br-show-notfound")
	t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

	store, err := NewBRSQLite(Config{Path: dir, Binary: os.Args[0], Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("NewBRSQLite: %v", err)
	}

	tasks, err := store.List(context.Background(), ListQuery{})
	if err != nil {
		t.Fatalf("List with concurrent delete: %v", err)
	}
	if len(tasks) != 2 {
		t.Fatalf("got %d tasks, want 2: %+v", len(tasks), tasks)
	}
	byID := make(map[string]Task, len(tasks))
	for _, task := range tasks {
		byID[task.ID] = task
	}
	want := []DependencyRef{{ID: "t-blocker", Title: "Blocker", Type: "blocks"}}
	if !slices.Equal(byID["t-alive"].BlockedBy, want) {
		t.Fatalf("t-alive.BlockedBy = %+v, want %+v", byID["t-alive"].BlockedBy, want)
	}
	if len(byID["t-gone"].BlockedBy) != 0 {
		t.Fatalf("t-gone.BlockedBy = %+v, want empty", byID["t-gone"].BlockedBy)
	}

	calls := readFakeCLILog(t, logPath)
	if len(calls) != 4 {
		t.Fatalf("expected 4 br calls (list, batched show, 2x dep list), got %d: %v", len(calls), calls)
	}
	if calls[0][0] != "list" {
		t.Fatalf("call 0 = %v, want list", calls[0])
	}
	if len(calls[1]) < 3 || calls[1][0] != "show" || calls[1][1] != "t-alive" || calls[1][2] != "t-gone" {
		t.Fatalf("call 1 = %v, want batched show t-alive t-gone", calls[1])
	}
	if len(calls[2]) < 3 || calls[2][0] != "dep" || calls[2][1] != "list" || calls[2][2] != "t-alive" {
		t.Fatalf("call 2 = %v, want dep list t-alive", calls[2])
	}
	if len(calls[3]) < 3 || calls[3][0] != "dep" || calls[3][1] != "list" || calls[3][2] != "t-gone" {
		t.Fatalf("call 3 = %v, want dep list t-gone", calls[3])
	}
}

func TestReadBRJSONLDependenciesLargeLineAndCountMismatch(t *testing.T) {
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "issues.jsonl")

	// Include a >128 KiB description to prove parsing is not limited by bufio.Scanner's 64 KiB token limit.
	hugeDesc := strings.Repeat("x", 130*1024)
	lines := []string{
		`{"id":"b-closed","title":"Closed Blocker","status":"closed"}`,
		fmt.Sprintf(`{"id":"t-big","title":"Big Task","description":%q,"dependencies":[{"issue_id":"t-big","depends_on_id":"b-closed","type":"blocks"}]}`, hugeDesc),
		`{"id":"t-stale","title":"Stale Count","dependencies":[{"issue_id":"t-stale","depends_on_id":"b-closed","type":"blocks"}]}`,
	}
	// Omit trailing newline to also verify io.EOF handling on the final line.
	if err := os.WriteFile(jsonlPath, []byte(strings.Join(lines, "\n")), 0o600); err != nil {
		t.Fatalf("write jsonl: %v", err)
	}

	got, err := readBRJSONLDependencies(jsonlPath, map[string]int{
		"t-big":     1,
		"t-stale":   2, // mismatched count must be left unresolved for br show fallback
		"t-missing": 1,
	})
	if err != nil {
		t.Fatalf("readBRJSONLDependencies: %v", err)
	}

	wantBig := []DependencyRef{{ID: "b-closed", Title: "Closed Blocker", Type: "blocks"}}
	if !slices.Equal(got["t-big"], wantBig) {
		t.Fatalf("got[t-big] = %+v, want %+v", got["t-big"], wantBig)
	}
	if _, ok := got["t-stale"]; ok {
		t.Fatalf("count-mismatched t-stale should be omitted for fallback, got %+v", got["t-stale"])
	}
	if _, ok := got["t-missing"]; ok {
		t.Fatalf("missing t-missing should be omitted for fallback, got %+v", got["t-missing"])
	}
}

func TestBRSQLiteListIncludeCommentsShowNotFoundFallback(t *testing.T) {
	clearTrackerEnv(t)
	dir := t.TempDir()
	logPath := filepath.Join(dir, "br.log")
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	t.Setenv("TASKSTORE_FAKE_CLI_MODE", "br-show-notfound")
	t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

	store, err := NewBRSQLite(Config{Path: dir, Binary: os.Args[0], Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("NewBRSQLite: %v", err)
	}

	tasks, err := store.List(context.Background(), ListQuery{IncludeComments: true})
	if err != nil {
		t.Fatalf("List(IncludeComments) with concurrent delete: %v", err)
	}
	byID := make(map[string]Task, len(tasks))
	for _, task := range tasks {
		byID[task.ID] = task
	}
	wantDeps := []DependencyRef{{ID: "t-blocker", Title: "Blocker", Type: "blocks"}}
	if !slices.Equal(byID["t-alive"].BlockedBy, wantDeps) {
		t.Fatalf("t-alive.BlockedBy = %+v, want %+v", byID["t-alive"].BlockedBy, wantDeps)
	}
	if len(byID["t-alive"].Comments) != 1 || byID["t-alive"].Comments[0].Body != "surviving comment" {
		t.Fatalf("t-alive.Comments = %+v, want surviving comment", byID["t-alive"].Comments)
	}
	if len(byID["t-gone"].Comments) != 0 {
		t.Fatalf("t-gone.Comments = %+v, want empty", byID["t-gone"].Comments)
	}

	calls := readFakeCLILog(t, logPath)
	if len(calls) != 5 {
		t.Fatalf("expected 5 br calls (list, batched show, dep list t-alive, comments list t-alive, dep list t-gone), got %d: %v", len(calls), calls)
	}
	if calls[0][0] != "list" {
		t.Fatalf("call 0 = %v, want list", calls[0])
	}
	if len(calls[1]) < 3 || calls[1][0] != "show" || calls[1][1] != "t-alive" || calls[1][2] != "t-gone" {
		t.Fatalf("call 1 = %v, want batched show t-alive t-gone", calls[1])
	}
	if len(calls[2]) < 3 || calls[2][0] != "dep" || calls[2][1] != "list" || calls[2][2] != "t-alive" {
		t.Fatalf("call 2 = %v, want dep list t-alive", calls[2])
	}
	if len(calls[3]) < 3 || calls[3][0] != "comments" || calls[3][1] != "list" || calls[3][2] != "t-alive" {
		t.Fatalf("call 3 = %v, want comments list t-alive", calls[3])
	}
	if len(calls[4]) < 3 || calls[4][0] != "dep" || calls[4][1] != "list" || calls[4][2] != "t-gone" {
		t.Fatalf("call 4 = %v, want dep list t-gone", calls[4])
	}
}

type countingBoardBackend struct {
	BoardBackend
	threadCalls []string
}

func (c *countingBoardBackend) GetThread(ctx context.Context, id string, query BoardThreadQuery) (BoardThread, error) {
	c.threadCalls = append(c.threadCalls, id)
	return c.BoardBackend.GetThread(ctx, id, query)
}

func TestBoardListIncludeCommentsSkipsZeroReplyTasks(t *testing.T) {
	mem := newMemBoardBackend()
	counted := &countingBoardBackend{BoardBackend: mem.forActor("worker-a")}
	store, err := NewBoardWithBackend(counted, Config{
		Actor: "worker-a",
		Board: &BoardConfig{Channel: "tasks"},
	})
	if err != nil {
		t.Fatalf("NewBoardWithBackend: %v", err)
	}
	ctx := context.Background()

	caps, err := store.Capabilities(ctx)
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	if caps.BulkComments {
		t.Fatalf("expected Board Capabilities.BulkComments=false, got %+v", caps)
	}

	quietTask, err := store.Create(ctx, CreateInput{Title: "No comments"})
	if err != nil {
		t.Fatalf("Create quiet: %v", err)
	}
	chattyTask, err := store.Create(ctx, CreateInput{Title: "Has comment"})
	if err != nil {
		t.Fatalf("Create chatty: %v", err)
	}
	if err := store.AddComment(ctx, chattyTask.ID, "board reply"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}

	counted.threadCalls = nil
	listed, err := store.List(ctx, ListQuery{IncludeComments: true})
	if err != nil {
		t.Fatalf("List(IncludeComments): %v", err)
	}
	if len(counted.threadCalls) == 0 || slices.Contains(counted.threadCalls, quietTask.ID) {
		t.Fatalf("expected GetThread only for chatty task %s, got calls=%v", chattyTask.ID, counted.threadCalls)
	}
	for _, id := range counted.threadCalls {
		if id != chattyTask.ID {
			t.Fatalf("unexpected GetThread call for %s, want only %s", id, chattyTask.ID)
		}
	}
	byID := make(map[string]Task, len(listed))
	for _, task := range listed {
		byID[task.ID] = task
	}
	if len(byID[quietTask.ID].Comments) != 0 {
		t.Fatalf("quiet task unexpected comments: %+v", byID[quietTask.ID].Comments)
	}
	if len(byID[chattyTask.ID].Comments) != 1 || byID[chattyTask.ID].Comments[0].Body != "board reply" {
		t.Fatalf("chatty task comments = %+v, want board reply", byID[chattyTask.ID].Comments)
	}

	counted.threadCalls = nil
	ready, err := store.Ready(ctx, ListQuery{IncludeComments: true})
	if err != nil {
		t.Fatalf("Ready(IncludeComments): %v", err)
	}
	if len(counted.threadCalls) == 0 || slices.Contains(counted.threadCalls, quietTask.ID) {
		t.Fatalf("Ready(IncludeComments) GetThread calls = %v, want only %s", counted.threadCalls, chattyTask.ID)
	}
	rIdx := slices.IndexFunc(ready, func(it Task) bool { return it.ID == chattyTask.ID })
	if rIdx == -1 || len(ready[rIdx].Comments) != 1 || ready[rIdx].Comments[0].Body != "board reply" {
		t.Fatalf("Ready(IncludeComments) comments = %+v", ready)
	}
}

func TestBDDoltListIncludeCommentsUsesReadonlyExport(t *testing.T) {
	clearTrackerEnv(t)
	dir := t.TempDir()
	logPath := filepath.Join(dir, "bd.log")
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	t.Setenv("TASKSTORE_FAKE_CLI_MODE", "bd")
	t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

	store, err := NewBDDolt(Config{Adapter: AdapterBDDolt, Path: dir, Binary: os.Args[0], Actor: "worker-bd", Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("NewBDDolt: %v", err)
	}

	tasks, err := store.List(context.Background(), ListQuery{IncludeComments: true})
	if err != nil {
		t.Fatalf("List(IncludeComments): %v", err)
	}
	if len(tasks) != 1 || tasks[0].ID != "t-open" {
		t.Fatalf("List(IncludeComments) default excludes closed: got %+v", tasks)
	}
	if tasks[0].Design != "des" || tasks[0].Notes != "note" || tasks[0].AcceptanceCriteria != "ac" {
		t.Fatalf("unexpected text fields: %+v", tasks[0])
	}
	if len(tasks[0].Comments) != 1 || tasks[0].Comments[0].Body != "exported comment" {
		t.Fatalf("unexpected comments: %+v", tasks[0].Comments)
	}

	calls := readFakeCLILog(t, logPath)
	if len(calls) != 1 {
		t.Fatalf("expected 1 bd invocation, got %v", calls)
	}
	if len(calls[0]) < 2 || calls[0][0] != "--readonly" || calls[0][1] != "export" {
		t.Fatalf("expected bd --readonly export, got %v", calls[0])
	}
	if slices.Contains(calls[0], "--json") {
		t.Fatalf("bd --readonly export should not pass --json: %v", calls[0])
	}
}

func TestUpdateRejectsInvalidStatusBeforeSpawningCLI(t *testing.T) {
	ctx := context.Background()
	invalid := []Status{
		"",
		"   ",
		"in progress",
		"open\n",
		"-s",
		Status(strings.Repeat("x", maxStatusInputLen+1)),
	}

	adapters := []struct {
		name string
		mode string
		open func(t *testing.T, dir string) (TaskStore, error)
	}{
		{
			name: "br-sqlite",
			mode: "br",
			open: func(t *testing.T, dir string) (TaskStore, error) {
				return NewBRSQLite(Config{Adapter: AdapterBRSQLite, Path: dir, Binary: os.Args[0], Actor: "worker-a", Timeout: 10 * time.Second})
			},
		},
		{
			name: "bd-dolt",
			mode: "bd",
			open: func(t *testing.T, dir string) (TaskStore, error) {
				return NewBDDolt(Config{Adapter: AdapterBDDolt, Path: dir, Binary: os.Args[0], Actor: "worker-bd", Timeout: 10 * time.Second})
			},
		},
		{
			name: "tk",
			mode: "tk",
			open: func(t *testing.T, dir string) (TaskStore, error) {
				return NewTK(Config{Adapter: AdapterTK, Path: dir, Binary: os.Args[0], Actor: "worker-tk", Timeout: 10 * time.Second})
			},
		},
	}

	for _, adapter := range adapters {
		t.Run(adapter.name, func(t *testing.T) {
			clearTrackerEnv(t)
			dir := t.TempDir()
			logPath := filepath.Join(dir, adapter.mode+".log")
			t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
			t.Setenv("TASKSTORE_FAKE_CLI_MODE", adapter.mode)
			t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

			store, err := adapter.open(t, dir)
			if err != nil {
				t.Fatalf("open store: %v", err)
			}

			for _, status := range invalid {
				bad := status
				title := "Should not persist"
				if _, err := store.Update(ctx, "t-1", UpdateInput{Title: &title, Status: &bad}); !errors.Is(err, ErrInvalidConfig) {
					t.Fatalf("Update(Status=%q) = %v, want ErrInvalidConfig", bad, err)
				}
			}

			if calls := readFakeCLILog(t, logPath); len(calls) != 0 {
				t.Fatalf("invalid status spawned %s subprocesses: %v", adapter.mode, calls)
			}
		})
	}
}

func TestUpdateInvalidStatusDoesNotPartiallyApply(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name    string
		adapter AdapterKind
		mode    string
	}{
		{"br-sqlite", AdapterBRSQLite, "br"},
		{"bd-dolt", AdapterBDDolt, "bd"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearTrackerEnv(t)
			dir := t.TempDir()
			t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
			t.Setenv("TASKSTORE_CONTRACT_CLI_MODE", tc.mode)
			t.Setenv("TASKSTORE_CONTRACT_STATE", filepath.Join(dir, tc.mode+"-state.json"))

			store, err := Open(Config{
				Adapter: tc.adapter,
				Path:    dir,
				Binary:  os.Args[0],
				Actor:   "actor-a",
				Timeout: 10 * time.Second,
			})
			if err != nil {
				t.Fatalf("Open %s: %v", tc.name, err)
			}

			created, err := store.Create(ctx, CreateInput{Title: "Initial title"})
			if err != nil {
				t.Fatalf("Create: %v", err)
			}

			newTitle := "Should not persist"
			badStatus := Status("in progress")
			if _, err := store.Update(ctx, created.ID, UpdateInput{Title: &newTitle, Status: &badStatus}); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Update with invalid status = %v, want ErrInvalidConfig", err)
			}

			unchanged, err := store.Get(ctx, created.ID)
			if err != nil {
				t.Fatalf("Get after rejected Update: %v", err)
			}
			if unchanged.Title != "Initial title" {
				t.Fatalf("title mutated despite upfront invalid status: %+v", unchanged)
			}
			if unchanged.Status != StatusOpen {
				t.Fatalf("status mutated despite upfront invalid status: %+v", unchanged)
			}
		})
	}
}

func TestMapBDErrorStatusRejection(t *testing.T) {
	base := errors.New("exit status 1")
	bdMsg := `error: invalid status "needs-human" (built-in: open, in_progress, blocked, deferred, closed, pinned, hooked; or configure custom statuses via 'bd config set status.custom')`

	err := mapBDError(strings.ToLower(bdMsg), base, 1)
	if !errors.Is(err, ErrUnsupported) {
		t.Fatalf("mapBDError(invalid status) = %v, want ErrUnsupported", err)
	}
	if !strings.Contains(err.Error(), "built-in: open, in_progress, blocked, deferred, closed, pinned, hooked") {
		t.Fatalf("ErrUnsupported dropped the bd built-in status list: %v", err)
	}

	// Existing classifications must still win over the status branch.
	precedence := []struct {
		name     string
		msg      string
		exitCode int
		wantIs   error
	}{
		{"lost_race_by_exit_code", bdMsg, 13, ErrLostRace},
		{"lost_race_by_already_claimed", "invalid status: issue already claimed by worker-b", 1, ErrLostRace},
		{"lost_race_by_precondition", "invalid status: claim precondition failed", 1, ErrLostRace},
		{"not_found", "invalid status: issue bd-999 not found", 1, ErrNotFound},
		{"no_issue", "invalid status: no issue with that id", 1, ErrNotFound},
		{"not_owner", "cannot close issue: invalid status for assignee worker-other", 1, ErrNotOwner},
	}
	for _, tc := range precedence {
		t.Run(tc.name, func(t *testing.T) {
			got := mapBDError(strings.ToLower(tc.msg), base, tc.exitCode)
			if !errors.Is(got, tc.wantIs) {
				t.Fatalf("mapBDError(%q, exit %d) = %v, want %v", tc.msg, tc.exitCode, got, tc.wantIs)
			}
			if errors.Is(got, ErrUnsupported) {
				t.Fatalf("mapBDError(%q, exit %d) shadowed %v with ErrUnsupported: %v", tc.msg, tc.exitCode, tc.wantIs, got)
			}
		})
	}

	// Unrelated failures stay generic bd_cli adapter errors.
	other := mapBDError("dolt remote unreachable", base, 2)
	var aerr *AdapterError
	if !errors.As(other, &aerr) || aerr.Category != "bd_cli" {
		t.Fatalf("mapBDError(unrelated) = %v, want bd_cli AdapterError", other)
	}
	if errors.Is(other, ErrUnsupported) {
		t.Fatalf("unrelated failure unexpectedly matched ErrUnsupported: %v", other)
	}
}

func TestBDDoltRejectedStatusMapsToErrUnsupported(t *testing.T) {
	clearTrackerEnv(t)
	bdMsg := `Error: invalid status "needs-human" (built-in: open, in_progress, blocked, deferred, closed, pinned, hooked; or configure custom statuses via 'bd config set status.custom')`

	newStore := func(t *testing.T, dir string) *BDDolt {
		t.Helper()
		store, err := NewBDDolt(Config{Adapter: AdapterBDDolt, Path: dir, Binary: os.Args[0], Actor: "worker-bd", Timeout: 10 * time.Second})
		if err != nil {
			t.Fatalf("NewBDDolt: %v", err)
		}
		return store
	}

	t.Run("update_preserves_cli_message", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_MODE", "bd")
		t.Setenv("TASKSTORE_FAKE_CLI_EXIT_CODE", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_ERR_MSG", bdMsg)

		store := newStore(t, dir)
		needsHuman := StatusNeedsHuman
		_, err := store.Update(context.Background(), "bd-1", UpdateInput{Status: &needsHuman})
		if !errors.Is(err, ErrUnsupported) {
			t.Fatalf("Update(Status=needs-human) = %v, want ErrUnsupported", err)
		}
		if !strings.Contains(strings.ToLower(err.Error()), "built-in: open, in_progress") {
			t.Fatalf("error dropped the bd built-in status list: %v", err)
		}
	})

	t.Run("context_cancellation_wins", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_MODE", "bd")
		t.Setenv("TASKSTORE_FAKE_CLI_EXIT_CODE", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_ERR_MSG", bdMsg)

		store := newStore(t, dir)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		needsHuman := StatusNeedsHuman
		_, err := store.Update(ctx, "bd-1", UpdateInput{Status: &needsHuman})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled Update = %v, want context.Canceled", err)
		}
		if errors.Is(err, ErrUnsupported) {
			t.Fatalf("cancellation was misclassified as ErrUnsupported: %v", err)
		}
	})
}
