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
