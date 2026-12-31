package taskstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const filesHelperFlag = "--taskstore-files-helper"

// runFilesHelper: --taskstore-files-helper <actor> <id> claims id in
// TASKSTORE_FILES_DIR and prints "ok" or the error kind.
func runFilesHelper(args []string) int {
	if len(args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: files-helper <actor> <id>")
		return 2
	}
	dir := os.Getenv("TASKSTORE_FILES_DIR")
	if dir == "" {
		fmt.Fprintln(os.Stderr, "TASKSTORE_FILES_DIR not set")
		return 2
	}
	s, err := NewFiles(Config{Path: dir, Actor: args[0], Files: &FilesConfig{Dir: dir}})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	_, err = s.Claim(context.Background(), args[1])
	switch {
	case err == nil:
		fmt.Println("ok")
		return 0
	case errors.Is(err, ErrLostRace):
		fmt.Println("lost_race")
		return 0
	default:
		fmt.Println("error:", err)
		return 1
	}
}

func TestFilesContract(t *testing.T) {
	// Covered via TestContractAdapters/files; this guards the default dir.
	dir := t.TempDir()
	s, err := Open(Config{Adapter: AdapterFiles, Path: dir, Actor: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, ".tasks")); err != nil {
		t.Fatalf("default .tasks dir not created: %v", err)
	}
	_ = s
}

func TestFilesOneJSONPerTask(t *testing.T) {
	dir := t.TempDir()
	s, err := NewFiles(Config{Path: dir, Actor: "a", Files: &FilesConfig{Dir: filepath.Join(dir, "tasks")}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	a, err := s.Create(ctx, CreateInput{Title: "A", Labels: []string{"x"}})
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.Create(ctx, CreateInput{Title: "B"})
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "tasks"))
	if err != nil {
		t.Fatal(err)
	}
	var jsonFiles []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".json") {
			jsonFiles = append(jsonFiles, e.Name())
		}
	}
	if len(jsonFiles) != 2 {
		t.Fatalf("json files = %v, want 2 (one per task)", jsonFiles)
	}
	if _, err := os.Stat(filepath.Join(dir, "tasks", a.ID+".json")); err != nil {
		t.Fatalf("missing %s.json: %v", a.ID, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "tasks", b.ID+".json")); err != nil {
		t.Fatalf("missing %s.json: %v", b.ID, err)
	}
	// No temp files left behind.
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".tmp-") {
			t.Fatalf("leftover temp file %s", e.Name())
		}
	}
}

func TestFilesConcurrentClaimExactlyOneWinner(t *testing.T) {
	dir := t.TempDir()
	tasksDir := filepath.Join(dir, "tasks")
	s, err := NewFiles(Config{Path: dir, Actor: "creator", Files: &FilesConfig{Dir: tasksDir}})
	if err != nil {
		t.Fatal(err)
	}
	task, err := s.Create(context.Background(), CreateInput{Title: "Contested"})
	if err != nil {
		t.Fatal(err)
	}
	const claimers = 8
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make(chan error, claimers)
	for i := range claimers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			other, err := NewFiles(Config{Path: dir, Actor: fmt.Sprintf("racer-%d", i), Files: &FilesConfig{Dir: tasksDir}})
			if err != nil {
				results <- err
				return
			}
			_, err = other.Claim(context.Background(), task.ID)
			results <- err
		}(i)
	}
	close(start)
	wg.Wait()
	close(results)
	wins := 0
	for err := range results {
		if err == nil {
			wins++
		} else if !errors.Is(err, ErrLostRace) {
			t.Fatalf("unexpected claim error: %v", err)
		}
	}
	if wins != 1 {
		t.Fatalf("winners = %d, want exactly 1", wins)
	}
}

func TestFilesConcurrentClaimAcrossProcesses(t *testing.T) {
	dir := t.TempDir()
	tasksDir := filepath.Join(dir, "tasks")
	s, err := NewFiles(Config{Path: dir, Actor: "creator", Files: &FilesConfig{Dir: tasksDir}})
	if err != nil {
		t.Fatal(err)
	}
	task, err := s.Create(context.Background(), CreateInput{Title: "Process contested"})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	t.Setenv("TASKSTORE_FILES_DIR", tasksDir)

	const claimers = 8
	var wg sync.WaitGroup
	start := make(chan struct{})
	outcomes := make(chan string, claimers)
	for i := range claimers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			cmd := exec.Command(os.Args[0], filesHelperFlag, fmt.Sprintf("proc-%d", i), task.ID)
			cmd.Env = append(os.Environ(), "GO_WANT_TASKSTORE_HELPER=1", "TASKSTORE_FILES_DIR="+tasksDir)
			out, err := cmd.Output()
			if err != nil {
				outcomes <- "error: " + err.Error()
				return
			}
			outcomes <- strings.TrimSpace(string(out))
		}(i)
	}
	close(start)
	wg.Wait()
	close(outcomes)
	wins := 0
	for o := range outcomes {
		switch o {
		case "ok":
			wins++
		case "lost_race":
		default:
			t.Fatalf("unexpected helper outcome %q", o)
		}
	}
	if wins != 1 {
		t.Fatalf("process winners = %d, want exactly 1", wins)
	}
}

func TestFilesReadOnlyAndRevision(t *testing.T) {
	dir := t.TempDir()
	ro, err := NewFiles(Config{Path: dir, Actor: "a", ReadOnly: true, Files: &FilesConfig{Dir: filepath.Join(dir, "tasks")}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ro.Create(context.Background(), CreateInput{Title: "x"}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("read-only Create = %v, want ErrReadOnly", err)
	}
	rev, err := ro.Revision(context.Background())
	if err != nil || rev == "" {
		t.Fatalf("Revision on empty store = %q, %v", rev, err)
	}
}

func newFilesTestStore(t *testing.T) (*Files, string) {
	t.Helper()
	dir := t.TempDir()
	tasksDir := filepath.Join(dir, "tasks")
	s, err := NewFiles(Config{Path: dir, Actor: "a", Files: &FilesConfig{Dir: tasksDir}})
	if err != nil {
		t.Fatal(err)
	}
	return s, tasksDir
}

func TestFilesReadyLimitFiltersBlockedFirst(t *testing.T) {
	s, _ := newFilesTestStore(t)
	ctx := context.Background()
	blocker, err := s.Create(ctx, CreateInput{Title: "blocker"})
	if err != nil {
		t.Fatal(err)
	}
	blocked, err := s.Create(ctx, CreateInput{Title: "blocked"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AddDependency(ctx, blocked.ID, blocker.ID); err != nil {
		t.Fatal(err)
	}
	ready, err := s.Ready(ctx, ListQuery{Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(ready) != 1 || ready[0].ID != blocker.ID {
		t.Fatalf("Ready(Limit:1) = %+v, want only blocker", ready)
	}
}

func TestFilesSymlinkTaskAndLockNotFollowed(t *testing.T) {
	s, tasksDir := newFilesTestStore(t)
	ctx := context.Background()
	task, err := s.Create(ctx, CreateInput{Title: "real"})
	if err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "secret.json")
	if err := os.WriteFile(outside, []byte(`{"id":"`+task.ID+`","title":"SECRET OUTSIDE DIR","status":"open","revision":"1"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(tasksDir, task.ID+".json")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(tasksDir, task.ID+".json")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(ctx, task.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get via symlink = %v, want ErrNotFound", err)
	}
	if tasks, err := s.List(ctx, ListQuery{}); err != nil || len(tasks) != 0 {
		t.Fatalf("List via symlink = %v, %v, want empty", tasks, err)
	}
	// .lock symlink must not be followed on write.
	_ = os.Remove(filepath.Join(tasksDir, ".lock"))
	victim := filepath.Join(t.TempDir(), "victim")
	if err := os.Symlink(victim, filepath.Join(tasksDir, ".lock")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(ctx, CreateInput{Title: "x"}); err == nil {
		t.Fatal("Create with symlinked .lock succeeded, want error")
	}
	if _, err := os.Stat(victim); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("victim created via .lock symlink: %v", err)
	}
}

func TestFilesListSkipsCorruptAndForeignJSON(t *testing.T) {
	s, tasksDir := newFilesTestStore(t)
	ctx := context.Background()
	good, err := s.Create(ctx, CreateInput{Title: "good"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tasksDir, "partial.json"), []byte(`{"id":"partial","title":"trunc`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tasksDir, "config.json"), []byte(`{"other":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	tasks, err := s.List(ctx, ListQuery{})
	if err != nil || len(tasks) != 1 || tasks[0].ID != good.ID {
		t.Fatalf("List = %v, %v, want only %s", tasks, err, good.ID)
	}
	if ready, err := s.Ready(ctx, ListQuery{}); err != nil || len(ready) != 1 {
		t.Fatalf("Ready = %v, %v, want 1", ready, err)
	}
}

func TestFilesReadOnlyDoesNotCreateDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nope", "tasks")
	if _, err := NewFiles(Config{Path: t.TempDir(), Actor: "a", ReadOnly: true, Files: &FilesConfig{Dir: dir}}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("read-only NewFiles created dir: %v", err)
	}
}

func TestFilesUpdateStatusMaintainsClosedFields(t *testing.T) {
	s, _ := newFilesTestStore(t)
	ctx := context.Background()
	task, err := s.Create(ctx, CreateInput{Title: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(ctx, task.ID, CloseInput{Reason: "done"}); err != nil {
		t.Fatal(err)
	}
	closed, err := s.Get(ctx, task.ID)
	if err != nil || closed.ClosedAt == nil || closed.CloseReason != "done" {
		t.Fatalf("after Close: %+v %v", closed, err)
	}
	open := StatusOpen
	if _, err := s.Update(ctx, task.ID, UpdateInput{Status: &open}); err != nil {
		t.Fatal(err)
	}
	reopened, err := s.Get(ctx, task.ID)
	if err != nil || reopened.ClosedAt != nil || reopened.CloseReason != "" {
		t.Fatalf("after reopen: closed_at=%v reason=%q, want cleared", reopened.ClosedAt, reopened.CloseReason)
	}
	closedStatus := StatusClosed
	if _, err := s.Update(ctx, task.ID, UpdateInput{Status: &closedStatus}); err != nil {
		t.Fatal(err)
	}
	again, err := s.Get(ctx, task.ID)
	if err != nil || again.ClosedAt == nil {
		t.Fatalf("Update to closed left ClosedAt nil: %+v %v", again, err)
	}
}

func TestFilesAddDependencySelfAndCancelledCtx(t *testing.T) {
	s, _ := newFilesTestStore(t)
	ctx := context.Background()
	a, err := s.Create(ctx, CreateInput{Title: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AddDependency(ctx, a.ID, a.ID); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("self-dependency = %v, want ErrInvalidConfig", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.Create(cancelled, CreateInput{Title: "nope"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Create cancelled = %v, want context.Canceled", err)
	}
	if err := s.AddDependency(cancelled, a.ID, a.ID); !errors.Is(err, context.Canceled) {
		t.Fatalf("AddDependency cancelled = %v, want context.Canceled", err)
	}
}

func TestFilesValidIDWindowsRules(t *testing.T) {
	for _, id := range []string{"CON", "con.txt", "NUL", "COM1", "LPT9", "a:b", "a ", "a.", "a\x01b", "a\x7fb", "a/b", "a\\b"} {
		if validFilesID(id) {
			t.Errorf("validFilesID(%q) = true, want false", id)
		}
	}
	for _, id := range []string{"task-1", "my-task.json", "console"} {
		if !validFilesID(id) {
			t.Errorf("validFilesID(%q) = false, want true", id)
		}
	}
}

func TestFilesNoOpLabelMutationsDoNotBumpRevision(t *testing.T) {
	s, _ := newFilesTestStore(t)
	ctx := context.Background()
	task, err := s.Create(ctx, CreateInput{Title: "x", Labels: []string{"x"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AddLabel(ctx, task.ID, "x"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Get(ctx, task.ID); got.Revision != task.Revision {
		t.Fatalf("duplicate AddLabel bumped revision %s -> %s", task.Revision, got.Revision)
	}
	if err := s.RemoveLabel(ctx, task.ID, "absent"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Get(ctx, task.ID); got.Revision != task.Revision {
		t.Fatalf("absent RemoveLabel bumped revision %s -> %s", task.Revision, got.Revision)
	}
}

func TestFilesListCleansStaleTempFiles(t *testing.T) {
	s, tasksDir := newFilesTestStore(t)
	stale := filepath.Join(tasksDir, ".tmp-stale")
	if err := os.WriteFile(stale, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(stale, old, old); err != nil {
		t.Fatal(err)
	}
	if _, err := s.List(context.Background(), ListQuery{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale .tmp file not cleaned: %v", err)
	}
}

func TestFilesLockHonorsContext(t *testing.T) {
	dir := t.TempDir()
	unlock, err := lockFilesDir(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := lockFilesDir(cancelled, dir); !errors.Is(err, context.Canceled) {
		t.Fatalf("contended lock with cancelled ctx = %v, want context.Canceled", err)
	}
}
