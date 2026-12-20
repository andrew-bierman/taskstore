package taskstore

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"
)

func runSetupCmd(t *testing.T, dir, bin string, args ...string) {
	t.Helper()
	cmd := exec.Command(bin, args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s %v failed: %v\n%s", bin, args, err, string(out))
	}
}

func requireBinary(t *testing.T, name string) string {
	t.Helper()
	p, err := exec.LookPath(name)
	if err != nil {
		// CI installs every backend, so a missing one there is a failure.
		if os.Getenv("CI") != "" {
			t.Fatalf("required binary %q not in PATH: %v", name, err)
		}
		t.Skipf("%s not in PATH", name)
	}
	return p
}

func TestE2EBRSQLiteRoundTripAndConcurrency(t *testing.T) {
	brBin := requireBinary(t, "br")
	dir := t.TempDir()
	runSetupCmd(t, dir, brBin, "init")

	// Verify unset adapter resolves to br-sqlite via Open.
	store, err := Open(Config{Path: dir, Actor: "worker-a", Timeout: 15 * time.Second})
	if err != nil {
		t.Fatalf("Open default br-sqlite: %v", err)
	}
	if _, ok := store.(*BRSQLite); !ok {
		t.Fatalf("expected *BRSQLite, got %T", store)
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
		t.Fatalf("unexpected br-sqlite capabilities: got %+v, want %+v", caps, wantCaps)
	}

	p1 := 1
	blocker, err := store.Create(ctx, CreateInput{Title: "Blocker task", Priority: &p1, Labels: []string{"core"}})
	if err != nil {
		t.Fatalf("Create blocker: %v", err)
	}
	mainTask, err := store.Create(ctx, CreateInput{Title: "Main task", Priority: &p1, Labels: []string{"e2e"}})
	if err != nil {
		t.Fatalf("Create main: %v", err)
	}

	if err := store.AddDependency(ctx, mainTask.ID, blocker.ID); err != nil {
		t.Fatalf("AddDependency: %v", err)
	}
	deps, err := store.Dependencies(ctx, mainTask.ID)
	if err != nil {
		t.Fatalf("Dependencies: %v", err)
	}
	if len(deps) != 1 || deps[0].ID != blocker.ID {
		t.Fatalf("unexpected dependencies: %+v", deps)
	}

	if err := store.RemoveDependency(ctx, mainTask.ID, blocker.ID); err != nil {
		t.Fatalf("RemoveDependency: %v", err)
	}

	if err := store.AddLabel(ctx, mainTask.ID, "urgent"); err != nil {
		t.Fatalf("AddLabel: %v", err)
	}
	if err := store.AddComment(ctx, mainTask.ID, "e2e comment"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}
	comments, err := store.Comments(ctx, mainTask.ID)
	if err != nil || len(comments) != 1 || comments[0].Body != "e2e comment" {
		t.Fatalf("unexpected comments: %+v, err=%v", comments, err)
	}

	claimed, err := store.Claim(ctx, mainTask.ID)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if claimed.Status != StatusInProgress || claimed.Assignee != "worker-a" {
		t.Fatalf("unexpected claimed state: %+v", claimed)
	}
	if err := store.Heartbeat(ctx, mainTask.ID); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if err := store.Release(ctx, mainTask.ID); err != nil {
		t.Fatalf("Release: %v", err)
	}

	ready, err := store.Ready(ctx, ListQuery{Labels: []string{"e2e", "urgent"}})
	if err != nil || len(ready) != 1 || ready[0].ID != mainTask.ID {
		t.Fatalf("unexpected ready: %+v, err=%v", ready, err)
	}

	if err := store.Close(ctx, mainTask.ID, CloseInput{Reason: "verified"}); err != nil {
		t.Fatalf("Close: %v", err)
	}
	got, err := store.Get(ctx, mainTask.ID)
	if err != nil || got.Status != StatusClosed {
		t.Fatalf("expected closed task, got %+v, err=%v", got, err)
	}

	// Concurrent writers must respect br's .write.lock without corruption.
	const writers = 6
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			wStore, err := Open(Config{Path: dir, Actor: fmt.Sprintf("writer-%d", idx), Timeout: 20 * time.Second})
			if err != nil {
				errs <- err
				return
			}
			created, err := wStore.Create(ctx, CreateInput{Title: fmt.Sprintf("Concurrent %d", idx)})
			if err != nil {
				errs <- err
				return
			}
			if _, err := wStore.Claim(ctx, created.ID); err != nil {
				errs <- err
				return
			}
			if err := wStore.Close(ctx, created.ID, CloseInput{Reason: "done"}); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent br writer failed: %v", err)
	}
}

func TestE2EBDDoltRoundTrip(t *testing.T) {
	bdBin := requireBinary(t, "bd")
	dir := t.TempDir()
	runSetupCmd(t, dir, bdBin, "init", "--non-interactive", "--prefix", "e2e")

	store, err := Open(Config{
		Adapter: AdapterBDDolt,
		Path:    dir,
		Actor:   "worker-bd",
		Timeout: 20 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open bd-dolt: %v", err)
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
		t.Fatalf("unexpected bd-dolt capabilities: got %+v, want %+v", caps, wantCaps)
	}
	p1 := 1
	task, err := store.Create(ctx, CreateInput{Title: "Dolt task", Priority: &p1, Labels: []string{"dolt"}})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := store.SetMetadata(ctx, task.ID, "lane", "e2e"); err != nil {
		t.Fatalf("SetMetadata: %v", err)
	}
	val, err := store.GetMetadata(ctx, task.ID, "lane")
	if err != nil || val != "e2e" {
		t.Fatalf("GetMetadata got %q, err=%v", val, err)
	}

	claimed, err := store.Claim(ctx, task.ID)
	if err != nil || claimed.Status != StatusInProgress {
		t.Fatalf("Claim: %+v, err=%v", claimed, err)
	}
	if err := store.Heartbeat(ctx, task.ID); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if err := store.AddComment(ctx, task.ID, "dolt note"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}
	comments, err := store.Comments(ctx, task.ID)
	if err != nil || len(comments) != 1 || comments[0].Body != "dolt note" {
		t.Fatalf("Comments: %+v, err=%v", comments, err)
	}
	if err := store.Close(ctx, task.ID, CloseInput{Reason: "done"}); err != nil {
		t.Fatalf("Close: %v", err)
	}
	got, err := store.Get(ctx, task.ID)
	if err != nil || got.Status != StatusClosed {
		t.Fatalf("Get after close: %+v, err=%v", got, err)
	}
}

func TestE2ETKRoundTrip(t *testing.T) {
	requireBinary(t, "tk")
	dir := t.TempDir()

	store, err := Open(Config{
		Adapter: AdapterTK,
		Path:    dir,
		Actor:   "worker-tk",
		Timeout: 15 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open tk: %v", err)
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
		t.Fatalf("unexpected tk capabilities: got %+v, want %+v", caps, wantCaps)
	}
	p2 := 2
	blocker, err := store.Create(ctx, CreateInput{Title: "TK blocker", Priority: &p2})
	if err != nil {
		t.Fatalf("Create blocker: %v", err)
	}
	task, err := store.Create(ctx, CreateInput{Title: "TK main", Priority: &p2, Labels: []string{"backend"}})
	if err != nil {
		t.Fatalf("Create main: %v", err)
	}
	if err := store.AddDependency(ctx, task.ID, blocker.ID); err != nil {
		t.Fatalf("AddDependency: %v", err)
	}
	deps, err := store.Dependencies(ctx, task.ID)
	if err != nil || len(deps) != 1 || deps[0].ID != blocker.ID {
		t.Fatalf("Dependencies: %+v, err=%v", deps, err)
	}
	if err := store.RemoveDependency(ctx, task.ID, blocker.ID); err != nil {
		t.Fatalf("RemoveDependency: %v", err)
	}

	claimed, err := store.Claim(ctx, task.ID)
	if err != nil || claimed.Status != StatusInProgress {
		t.Fatalf("Claim: %+v, err=%v", claimed, err)
	}
	if err := store.Heartbeat(ctx, task.ID); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if err := store.Release(ctx, task.ID); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if err := store.AddComment(ctx, task.ID, "tk note"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}
	comments, err := store.Comments(ctx, task.ID)
	if err != nil || len(comments) == 0 {
		t.Fatalf("Comments: %+v, err=%v", comments, err)
	}
	if err := store.Close(ctx, task.ID, CloseInput{Reason: "done"}); err != nil {
		t.Fatalf("Close: %v", err)
	}
	got, err := store.Get(ctx, task.ID)
	if err != nil || got.Status != StatusClosed {
		t.Fatalf("Get after close: %+v, err=%v", got, err)
	}
}
