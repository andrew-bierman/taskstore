package taskstore

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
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

// initTracker runs `<bin> init` for br or bd so that neither the init nor any
// later command in the test can reach a store outside dir, such as a real
// ~/.beads when TMPDIR is under the home directory:
//
//   - Both CLIs walk up from the working directory looking for .beads, and init
//     does so before creating one: bd init adopts or refuses the ancestor store,
//     and br init takes its write locks. br also ignores .git boundaries. Naming
//     the store with BEADS_DIR stops the walk; afterwards dir/.beads exists and
//     is found first.
//   - bd writes usage events to ~/.beads, so the home directory is a temp dir.
func initTracker(t *testing.T, dir, bin string, args ...string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, ".config"))
	cmd := exec.Command(bin, append([]string{"init"}, args...)...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "BEADS_DIR="+filepath.Join(dir, ".beads"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%s init %v failed: %v\n%s", bin, args, err, out)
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
	clearTrackerEnv(t)
	brBin := requireBinary(t, "br")
	dir := t.TempDir()
	initTracker(t, dir, brBin)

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
		BulkComments:  true,
		Revision:      true,
	}
	if caps != wantCaps {
		t.Fatalf("unexpected br-sqlite capabilities: got %+v, want %+v", caps, wantCaps)
	}

	revStore := store.(Revisioner)
	// First List after `br init` may perform br's one-time initial auto-import;
	// subsequent read-only Lists must leave Revision unchanged.
	if _, err := store.List(ctx, ListQuery{IncludeClosed: true}); err != nil {
		t.Fatalf("initial List: %v", err)
	}
	rev0 := mustRevision(t, ctx, revStore)
	if _, err := store.List(ctx, ListQuery{IncludeClosed: true}); err != nil {
		t.Fatalf("second List: %v", err)
	}
	if got := mustRevision(t, ctx, revStore); got != rev0 {
		t.Fatalf("br-sqlite Revision changed across read-only List: before=%q after=%q", rev0, got)
	}

	p1 := 1
	blocker, err := store.Create(ctx, CreateInput{Title: "Blocker task", Priority: &p1, Labels: []string{"core"}})
	if err != nil {
		t.Fatalf("Create blocker: %v", err)
	}
	rev1 := mustRevisionChanged(t, ctx, revStore, rev0, "Create blocker")
	mainTask, err := store.Create(ctx, CreateInput{Title: "Main task", Priority: &p1, Labels: []string{"e2e"}})
	if err != nil {
		t.Fatalf("Create main: %v", err)
	}
	rev2 := mustRevisionChanged(t, ctx, revStore, rev1, "Create main")

	if err := store.AddDependency(ctx, mainTask.ID, blocker.ID); err != nil {
		t.Fatalf("AddDependency: %v", err)
	}
	rev3 := mustRevisionChanged(t, ctx, revStore, rev2, "AddDependency")
	deps, err := store.Dependencies(ctx, mainTask.ID)
	if err != nil {
		t.Fatalf("Dependencies: %v", err)
	}
	if len(deps) != 1 || deps[0].ID != blocker.ID {
		t.Fatalf("unexpected dependencies: %+v", deps)
	}
	listed, err := store.List(ctx, ListQuery{IncludeClosed: true})
	if err != nil {
		t.Fatalf("List with dependency: %v", err)
	}
	if got := mustRevision(t, ctx, revStore); got != rev3 {
		t.Fatalf("br-sqlite Revision changed across List with dep: before=%q after=%q", rev3, got)
	}
	mainIdx := slices.IndexFunc(listed, func(task Task) bool { return task.ID == mainTask.ID })
	if mainIdx == -1 {
		t.Fatalf("List missing main task %s", mainTask.ID)
	}
	assertDepRefsEqual(t, listed[mainIdx].BlockedBy, deps)

	if err := store.RemoveDependency(ctx, mainTask.ID, blocker.ID); err != nil {
		t.Fatalf("RemoveDependency: %v", err)
	}
	_ = mustRevisionChanged(t, ctx, revStore, rev3, "RemoveDependency")
	listedAfterRemove, err := store.List(ctx, ListQuery{IncludeClosed: true})
	if err != nil {
		t.Fatalf("List after RemoveDependency: %v", err)
	}
	mainIdx = slices.IndexFunc(listedAfterRemove, func(task Task) bool { return task.ID == mainTask.ID })
	if mainIdx == -1 || len(listedAfterRemove[mainIdx].BlockedBy) != 0 {
		t.Fatalf("expected empty BlockedBy after RemoveDependency, got %+v", listedAfterRemove)
	}

	if err := store.AddLabel(ctx, mainTask.ID, "urgent"); err != nil {
		t.Fatalf("AddLabel: %v", err)
	}
	if err := store.AddComment(ctx, mainTask.ID, "e2e comment"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}
	runSetupCmd(t, dir, brBin, "update", mainTask.ID, "--design", "e2e design", "--notes", "e2e notes", "--acceptance-criteria", "e2e ac")
	comments, err := store.Comments(ctx, mainTask.ID)
	if err != nil || len(comments) != 1 || comments[0].Body != "e2e comment" {
		t.Fatalf("unexpected comments: %+v, err=%v", comments, err)
	}
	listedWithComments, err := store.List(ctx, ListQuery{IncludeClosed: true, IncludeComments: true})
	if err != nil {
		t.Fatalf("List(IncludeComments): %v", err)
	}
	mainIdx = slices.IndexFunc(listedWithComments, func(task Task) bool { return task.ID == mainTask.ID })
	if mainIdx == -1 {
		t.Fatalf("List(IncludeComments) missing main task %s", mainTask.ID)
	}
	mt := listedWithComments[mainIdx]
	if mt.Design != "e2e design" || mt.Notes != "e2e notes" || mt.AcceptanceCriteria != "e2e ac" {
		t.Fatalf("List missing text fields: design=%q notes=%q ac=%q", mt.Design, mt.Notes, mt.AcceptanceCriteria)
	}
	if len(mt.Comments) != 1 || mt.Comments[0].Body != "e2e comment" {
		t.Fatalf("List(IncludeComments) comments = %+v, want e2e comment", mt.Comments)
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

func sortDepRefs(refs []DependencyRef) []DependencyRef {
	cp := slices.Clone(refs)
	slices.SortFunc(cp, func(a, b DependencyRef) int {
		if c := cmp.Compare(a.ID, b.ID); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Type, b.Type); c != 0 {
			return c
		}
		return cmp.Compare(a.Title, b.Title)
	})
	return cp
}

func assertDepRefsEqual(t *testing.T, got, want []DependencyRef) {
	t.Helper()
	sg := sortDepRefs(got)
	sw := sortDepRefs(want)
	if !slices.Equal(sg, sw) {
		t.Fatalf("BlockedBy mismatch:\n got: %+v\nwant: %+v", sg, sw)
	}
}

func TestE2EBRSQLiteListDependencies(t *testing.T) {
	clearTrackerEnv(t)
	brBin := requireBinary(t, "br")
	ctx := context.Background()

	t.Run("auto_flushed_types_and_closed_blockers", func(t *testing.T) {
		dir := t.TempDir()
		initTracker(t, dir, brBin, "--prefix", "dep")

		store, err := Open(Config{Adapter: AdapterBRSQLite, Path: dir, Actor: "worker-dep", Timeout: 15 * time.Second})
		if err != nil {
			t.Fatalf("Open br-sqlite: %v", err)
		}

		openBlocker, err := store.Create(ctx, CreateInput{Title: "Open blocker"})
		if err != nil {
			t.Fatalf("Create openBlocker: %v", err)
		}
		closedBlocker, err := store.Create(ctx, CreateInput{Title: "Closed blocker"})
		if err != nil {
			t.Fatalf("Create closedBlocker: %v", err)
		}
		relatedTask, err := store.Create(ctx, CreateInput{Title: "Related task"})
		if err != nil {
			t.Fatalf("Create relatedTask: %v", err)
		}
		dependent, err := store.Create(ctx, CreateInput{Title: "Dependent task"})
		if err != nil {
			t.Fatalf("Create dependent: %v", err)
		}

		if err := store.AddDependency(ctx, dependent.ID, openBlocker.ID); err != nil {
			t.Fatalf("AddDependency open: %v", err)
		}
		if err := store.AddDependency(ctx, dependent.ID, closedBlocker.ID); err != nil {
			t.Fatalf("AddDependency closed: %v", err)
		}
		runSetupCmd(t, dir, brBin, "dep", "add", dependent.ID, relatedTask.ID, "--type", "related")
		if err := store.Close(ctx, closedBlocker.ID, CloseInput{Reason: "done"}); err != nil {
			t.Fatalf("Close closedBlocker: %v", err)
		}

		wantDeps, err := store.Dependencies(ctx, dependent.ID)
		if err != nil {
			t.Fatalf("Dependencies: %v", err)
		}
		if len(wantDeps) != 3 {
			t.Fatalf("expected 3 dependencies, got %+v", wantDeps)
		}

		// Both default open-only List and IncludeClosed List must match Dependencies(id).
		for _, q := range []ListQuery{{}, {IncludeClosed: true}, {IDs: []string{dependent.ID}}} {
			listed, err := store.List(ctx, q)
			if err != nil {
				t.Fatalf("List(%+v): %v", q, err)
			}
			idx := slices.IndexFunc(listed, func(task Task) bool { return task.ID == dependent.ID })
			if idx == -1 {
				t.Fatalf("List(%+v) missing %s", q, dependent.ID)
			}
			assertDepRefsEqual(t, listed[idx].BlockedBy, wantDeps)
		}
	})

	t.Run("bulk_import_fresh_jsonl_fast_path", func(t *testing.T) {
		dir := t.TempDir()
		initTracker(t, dir, brBin, "--prefix", "bulk")

		const totalIssues = 50
		const withDeps = 35
		now := "2026-06-01T12:00:00Z"

		type jsonlDep struct {
			IssueID     string `json:"issue_id"`
			DependsOnID string `json:"depends_on_id"`
			Type        string `json:"type"`
			CreatedAt   string `json:"created_at"`
			CreatedBy   string `json:"created_by"`
			Metadata    string `json:"metadata"`
			ThreadID    string `json:"thread_id"`
		}
		type jsonlIssue struct {
			ID              string     `json:"id"`
			Title           string     `json:"title"`
			Status          string     `json:"status"`
			Priority        int        `json:"priority"`
			IssueType       string     `json:"issue_type"`
			CreatedAt       string     `json:"created_at"`
			CreatedBy       string     `json:"created_by"`
			UpdatedAt       string     `json:"updated_at"`
			CompactionLevel int        `json:"compaction_level"`
			OriginalSize    int        `json:"original_size"`
			Dependencies    []jsonlDep `json:"dependencies,omitempty"`
		}

		var buf strings.Builder
		wantByID := make(map[string][]DependencyRef, withDeps)
		for i := 0; i < totalIssues; i++ {
			id := fmt.Sprintf("bulk-%03d", i)
			status := "open"
			if i < 5 {
				status = "closed"
			}
			item := jsonlIssue{
				ID:        id,
				Title:     fmt.Sprintf("Bulk task %03d", i),
				Status:    status,
				Priority:  2,
				IssueType: "task",
				CreatedAt: now,
				CreatedBy: "tester",
				UpdatedAt: now,
			}
			if i >= totalIssues-withDeps {
				blockerIdx := i - 1
				blockerID := fmt.Sprintf("bulk-%03d", blockerIdx)
				item.Dependencies = append(item.Dependencies, jsonlDep{
					IssueID:     id,
					DependsOnID: blockerID,
					Type:        "blocks",
					CreatedAt:   now,
					CreatedBy:   "tester",
					Metadata:    "{}",
				})
				wantByID[id] = append(wantByID[id], DependencyRef{
					ID:    blockerID,
					Title: fmt.Sprintf("Bulk task %03d", blockerIdx),
					Type:  "blocks",
				})
				if i%5 == 0 {
					closedBlockerID := "bulk-000"
					item.Dependencies = append(item.Dependencies, jsonlDep{
						IssueID:     id,
						DependsOnID: closedBlockerID,
						Type:        "related",
						CreatedAt:   now,
						CreatedBy:   "tester",
						Metadata:    "{}",
					})
					wantByID[id] = append(wantByID[id], DependencyRef{
						ID:    closedBlockerID,
						Title: "Bulk task 000",
						Type:  "related",
					})
				}
			}
			line, err := json.Marshal(item)
			if err != nil {
				t.Fatalf("marshal jsonl issue %d: %v", i, err)
			}
			buf.Write(line)
			buf.WriteByte('\n')
		}

		jsonlPath := filepath.Join(dir, ".beads", "issues.jsonl")
		if err := os.WriteFile(jsonlPath, []byte(buf.String()), 0o600); err != nil {
			t.Fatalf("write issues.jsonl: %v", err)
		}
		runSetupCmd(t, dir, brBin, "sync", "--import-only")

		store, err := Open(Config{Adapter: AdapterBRSQLite, Path: dir, Actor: "worker-bulk", Timeout: 20 * time.Second})
		if err != nil {
			t.Fatalf("Open br-sqlite: %v", err)
		}

		beforeInfo, err := os.Stat(jsonlPath)
		if err != nil {
			t.Fatalf("stat issues.jsonl before List: %v", err)
		}

		// Call List twice (second call uses cached jsonlPath) and verify open-only too.
		brStore, ok := store.(*BRSQLite)
		if !ok {
			t.Fatalf("expected *BRSQLite, got %T", store)
		}
		for call := 0; call < 2; call++ {
			listed, err := store.List(ctx, ListQuery{IncludeClosed: true})
			if err != nil {
				t.Fatalf("List call %d: %v", call, err)
			}
			if call == 0 {
				brStore.jsonlMu.Lock()
				cachedPath := brStore.jsonlPath
				brStore.jsonlMu.Unlock()
				if cachedPath != jsonlPath {
					t.Fatalf("expected JSONL fast path to cache %q, got %q", jsonlPath, cachedPath)
				}
			}
			if len(listed) != totalIssues {
				t.Fatalf("List call %d returned %d tasks, want %d", call, len(listed), totalIssues)
			}
			hydratedCount := 0
			for _, task := range listed {
				want := wantByID[task.ID]
				if len(task.BlockedBy) > 0 {
					hydratedCount++
				}
				assertDepRefsEqual(t, task.BlockedBy, want)
			}
			if hydratedCount != withDeps {
				t.Fatalf("List call %d hydrated %d tasks with BlockedBy, want %d", call, hydratedCount, withDeps)
			}
		}

		// Open-only List must still populate titles for closed blockers (bulk-000).
		openListed, err := store.List(ctx, ListQuery{})
		if err != nil {
			t.Fatalf("List(open-only): %v", err)
		}
		for _, task := range openListed {
			assertDepRefsEqual(t, task.BlockedBy, wantByID[task.ID])
		}

		// Cross-check a sample against Dependencies(id) for exact field parity.
		for _, sampleID := range []string{"bulk-015", "bulk-020", "bulk-049"} {
			gotDeps, err := store.Dependencies(ctx, sampleID)
			if err != nil {
				t.Fatalf("Dependencies(%s): %v", sampleID, err)
			}
			assertDepRefsEqual(t, wantByID[sampleID], gotDeps)
		}

		// Concurrent List calls on one *BRSQLite must be race-free and consistent.
		const readers = 4
		var wg sync.WaitGroup
		errs := make(chan error, readers)
		for i := 0; i < readers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				tasks, err := store.List(ctx, ListQuery{IncludeClosed: true})
				if err != nil {
					errs <- err
					return
				}
				count := 0
				for _, task := range tasks {
					if len(task.BlockedBy) > 0 {
						count++
					}
				}
				if count != withDeps {
					errs <- fmt.Errorf("concurrent List hydrated %d tasks, want %d", count, withDeps)
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}

		afterInfo, err := os.Stat(jsonlPath)
		if err != nil {
			t.Fatalf("stat issues.jsonl after List: %v", err)
		}
		if !afterInfo.ModTime().Equal(beforeInfo.ModTime()) || afterInfo.Size() != beforeInfo.Size() {
			t.Fatalf("List mutated issues.jsonl: before=(%v,%d) after=(%v,%d)",
				beforeInfo.ModTime(), beforeInfo.Size(), afterInfo.ModTime(), afterInfo.Size())
		}
	})

	t.Run("dirty_unflushed_db_falls_back_to_show", func(t *testing.T) {
		dir := t.TempDir()
		initTracker(t, dir, brBin, "--prefix", "dirty")

		store, err := Open(Config{Adapter: AdapterBRSQLite, Path: dir, Actor: "worker-dirty", Timeout: 20 * time.Second})
		if err != nil {
			t.Fatalf("Open br-sqlite: %v", err)
		}

		// Create 8 auto-flushed tasks so issues.jsonl exists and is clean.
		created := make([]Task, 8)
		for i := range created {
			task, err := store.Create(ctx, CreateInput{Title: fmt.Sprintf("Dirty task %d", i)})
			if err != nil {
				t.Fatalf("Create %d: %v", i, err)
			}
			created[i] = task
		}

		jsonlPath := filepath.Join(dir, ".beads", "issues.jsonl")
		beforeInfo, err := os.Stat(jsonlPath)
		if err != nil {
			t.Fatalf("stat issues.jsonl before unflushed deps: %v", err)
		}

		// Add 6 dependencies with --no-auto-flush (> brShowDirectThreshold) so
		// SQLite has edges that are NOT in issues.jsonl.
		wantByID := make(map[string][]DependencyRef, 6)
		for i := 2; i < 8; i++ {
			runSetupCmd(t, dir, brBin, "dep", "add", created[i].ID, created[i-1].ID, "--no-auto-flush")
			wantByID[created[i].ID] = []DependencyRef{{
				ID:    created[i-1].ID,
				Title: created[i-1].Title,
				Type:  "blocks",
			}}
		}

		listed, err := store.List(ctx, ListQuery{IncludeClosed: true})
		if err != nil {
			t.Fatalf("List on dirty DB: %v", err)
		}
		brStore, ok := store.(*BRSQLite)
		if !ok {
			t.Fatalf("expected *BRSQLite, got %T", store)
		}
		brStore.jsonlMu.Lock()
		cachedPath := brStore.jsonlPath
		brStore.jsonlMu.Unlock()
		if cachedPath != "" {
			t.Fatalf("expected dirty DB to short-circuit JSONL fast path, but jsonlPath=%q was cached", cachedPath)
		}
		for _, task := range listed {
			assertDepRefsEqual(t, task.BlockedBy, wantByID[task.ID])
		}

		// List must stay strictly read-only and must not flush issues.jsonl.
		afterInfo, err := os.Stat(jsonlPath)
		if err != nil {
			t.Fatalf("stat issues.jsonl after List: %v", err)
		}
		if !afterInfo.ModTime().Equal(beforeInfo.ModTime()) || afterInfo.Size() != beforeInfo.Size() {
			t.Fatalf("List flushed issues.jsonl on dirty DB: before=(%v,%d) after=(%v,%d)",
				beforeInfo.ModTime(), beforeInfo.Size(), afterInfo.ModTime(), afterInfo.Size())
		}
	})
}

func TestE2EBDDoltRoundTrip(t *testing.T) {
	clearTrackerEnv(t)
	bdBin := requireBinary(t, "bd")
	dir := t.TempDir()
	initTracker(t, dir, bdBin, "--non-interactive", "--prefix", "e2e")

	store, err := Open(Config{
		Adapter: AdapterBDDolt,
		Path:    dir,
		Actor:   "worker-bd",
		Timeout: 45 * time.Second,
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
		BulkComments:   true,
		Revision:       true,
	}
	if caps != wantCaps {
		t.Fatalf("unexpected bd-dolt capabilities: got %+v, want %+v", caps, wantCaps)
	}
	revStore := store.(Revisioner)
	rev := mustRevision(t, ctx, revStore)
	if _, err := store.List(ctx, ListQuery{IncludeClosed: true}); err != nil {
		t.Fatalf("initial List: %v", err)
	}
	if afterList := mustRevision(t, ctx, revStore); afterList != rev {
		t.Fatalf("bd-dolt Revision changed across read-only List: before=%q after=%q", rev, afterList)
	}

	p1 := 1
	task, err := store.Create(ctx, CreateInput{Title: "Dolt task", Priority: &p1, Labels: []string{"dolt"}})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	rev = mustRevisionChanged(t, ctx, revStore, rev, "Create")
	if err := store.SetMetadata(ctx, task.ID, "lane", "e2e"); err != nil {
		t.Fatalf("SetMetadata: %v", err)
	}
	rev = mustRevisionChanged(t, ctx, revStore, rev, "SetMetadata")
	val, err := store.GetMetadata(ctx, task.ID, "lane")
	if err != nil || val != "e2e" {
		t.Fatalf("GetMetadata got %q, err=%v", val, err)
	}

	claimed, err := store.Claim(ctx, task.ID)
	if err != nil || claimed.Status != StatusInProgress {
		t.Fatalf("Claim: %+v, err=%v", claimed, err)
	}
	rev = mustRevisionChanged(t, ctx, revStore, rev, "Claim")
	if err := store.Heartbeat(ctx, task.ID); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if err := store.AddComment(ctx, task.ID, "dolt note"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}
	rev = mustRevisionChanged(t, ctx, revStore, rev, "AddComment")
	comments, err := store.Comments(ctx, task.ID)
	if err != nil || len(comments) != 1 || comments[0].Body != "dolt note" {
		t.Fatalf("Comments: %+v, err=%v", comments, err)
	}
	runSetupCmd(t, dir, bdBin, "update", task.ID, "--design", "dolt design", "--notes", "dolt notes", "--acceptance", "dolt ac")
	rev = mustRevisionChanged(t, ctx, revStore, rev, "update text fields")

	// Bulk List with IncludeComments uses bd --readonly export without advancing Revision.
	exported, err := store.List(ctx, ListQuery{IncludeClosed: true, IncludeComments: true})
	if err != nil {
		t.Fatalf("List(IncludeComments): %v", err)
	}
	if afterExport := mustRevision(t, ctx, revStore); afterExport != rev {
		t.Fatalf("bd-dolt Revision changed across read-only export List: before=%q after=%q", rev, afterExport)
	}
	tIdx := slices.IndexFunc(exported, func(it Task) bool { return it.ID == task.ID })
	if tIdx == -1 {
		t.Fatalf("List(IncludeComments) missing %s", task.ID)
	}
	if exported[tIdx].Design != "dolt design" || exported[tIdx].Notes != "dolt notes" || exported[tIdx].AcceptanceCriteria != "dolt ac" {
		t.Fatalf("bd-dolt List(IncludeComments) missing text fields: %+v", exported[tIdx])
	}
	if len(exported[tIdx].Comments) != 1 || exported[tIdx].Comments[0].Body != "dolt note" {
		t.Fatalf("bd-dolt List(IncludeComments) comments = %+v, want dolt note", exported[tIdx].Comments)
	}
	// Plain List also exposes Design/Notes/AcceptanceCriteria without extra calls.
	plainListed, err := store.List(ctx, ListQuery{IncludeClosed: true})
	if err != nil {
		t.Fatalf("plain List: %v", err)
	}
	pIdx := slices.IndexFunc(plainListed, func(it Task) bool { return it.ID == task.ID })
	if pIdx == -1 || plainListed[pIdx].Design != "dolt design" || plainListed[pIdx].Notes != "dolt notes" || plainListed[pIdx].AcceptanceCriteria != "dolt ac" {
		t.Fatalf("bd-dolt plain List missing text fields: %+v", plainListed)
	}
	if err := store.Close(ctx, task.ID, CloseInput{Reason: "done"}); err != nil {
		t.Fatalf("Close: %v", err)
	}
	rev = mustRevisionChanged(t, ctx, revStore, rev, "Close")
	if _, err := store.List(ctx, ListQuery{IncludeClosed: true}); err != nil {
		t.Fatalf("List after close: %v", err)
	}
	if afterList := mustRevision(t, ctx, revStore); afterList != rev {
		t.Fatalf("bd-dolt Revision changed across post-close List: before=%q after=%q", rev, afterList)
	}
	got, err := store.Get(ctx, task.ID)
	if err != nil || got.Status != StatusClosed {
		t.Fatalf("Get after close: %+v, err=%v", got, err)
	}
}

func TestE2EBRSQLiteRevisionNoAutoFlush(t *testing.T) {
	clearTrackerEnv(t)
	brBin := requireBinary(t, "br")
	dir := t.TempDir()
	initTracker(t, dir, brBin, "--prefix", "rev")

	store, err := Open(Config{Adapter: AdapterBRSQLite, Path: dir, Actor: "worker-rev", Timeout: 15 * time.Second})
	if err != nil {
		t.Fatalf("Open br-sqlite: %v", err)
	}
	ctx := context.Background()
	revStore := store.(Revisioner)

	t1, err := store.Create(ctx, CreateInput{Title: "First"})
	if err != nil {
		t.Fatalf("Create t1: %v", err)
	}
	t2, err := store.Create(ctx, CreateInput{Title: "Second"})
	if err != nil {
		t.Fatalf("Create t2: %v", err)
	}
	rev := mustRevision(t, ctx, revStore)

	// Read-only List must not change Revision.
	if _, err := store.List(ctx, ListQuery{IncludeClosed: true}); err != nil {
		t.Fatalf("List: %v", err)
	}
	if got := mustRevision(t, ctx, revStore); got != rev {
		t.Fatalf("Revision changed on read-only List: before=%q after=%q", rev, got)
	}

	// Mutations with --no-auto-flush leave issues.jsonl untouched yet MUST advance Revision.
	runSetupCmd(t, dir, brBin, "update", t1.ID, "--title", "First edited", "--no-auto-flush")
	rev = mustRevisionChanged(t, ctx, revStore, rev, "update --no-auto-flush")

	runSetupCmd(t, dir, brBin, "label", "add", t1.ID, "urgent", "--no-auto-flush")
	rev = mustRevisionChanged(t, ctx, revStore, rev, "label add --no-auto-flush")

	runSetupCmd(t, dir, brBin, "dep", "add", t2.ID, t1.ID, "--no-auto-flush")
	rev = mustRevisionChanged(t, ctx, revStore, rev, "dep add --no-auto-flush")

	runSetupCmd(t, dir, brBin, "comments", "add", t1.ID, "unflushed note", "--no-auto-flush")
	_ = mustRevisionChanged(t, ctx, revStore, rev, "comments add --no-auto-flush")
}

func TestE2EBRSQLiteBulkReadAndComments(t *testing.T) {
	clearTrackerEnv(t)
	brBin := requireBinary(t, "br")
	ctx := context.Background()

	t.Run("fresh_jsonl_fast_path_hydrates_comments_and_text_fields", func(t *testing.T) {
		dir := t.TempDir()
		initTracker(t, dir, brBin, "--prefix", "blk")

		const totalIssues = 20
		now := "2026-06-01T12:00:00Z"

		type jsonlComment struct {
			ID        int    `json:"id"`
			IssueID   string `json:"issue_id"`
			Author    string `json:"author"`
			Text      string `json:"text"`
			CreatedAt string `json:"created_at"`
		}
		type jsonlDep struct {
			IssueID     string `json:"issue_id"`
			DependsOnID string `json:"depends_on_id"`
			Type        string `json:"type"`
			CreatedAt   string `json:"created_at"`
			CreatedBy   string `json:"created_by"`
			Metadata    string `json:"metadata"`
			ThreadID    string `json:"thread_id"`
		}
		type jsonlIssue struct {
			ID                 string         `json:"id"`
			Title              string         `json:"title"`
			Description        string         `json:"description,omitempty"`
			Design             string         `json:"design,omitempty"`
			Notes              string         `json:"notes,omitempty"`
			AcceptanceCriteria string         `json:"acceptance_criteria,omitempty"`
			Status             string         `json:"status"`
			Priority           int            `json:"priority"`
			IssueType          string         `json:"issue_type"`
			CreatedAt          string         `json:"created_at"`
			CreatedBy          string         `json:"created_by"`
			UpdatedAt          string         `json:"updated_at"`
			CompactionLevel    int            `json:"compaction_level"`
			OriginalSize       int            `json:"original_size"`
			Dependencies       []jsonlDep     `json:"dependencies,omitempty"`
			Comments           []jsonlComment `json:"comments,omitempty"`
		}

		var buf strings.Builder
		nextCommentID := 1
		for i := 0; i < totalIssues; i++ {
			id := fmt.Sprintf("blk-%03d", i)
			item := jsonlIssue{
				ID:                 id,
				Title:              fmt.Sprintf("Task %03d", i),
				Description:        fmt.Sprintf("desc %03d", i),
				Design:             fmt.Sprintf("design %03d", i),
				Notes:              fmt.Sprintf("notes %03d", i),
				AcceptanceCriteria: fmt.Sprintf("ac %03d", i),
				Status:             "open",
				Priority:           2,
				IssueType:          "task",
				CreatedAt:          now,
				CreatedBy:          "tester",
				UpdatedAt:          now,
			}
			if i > 0 {
				item.Dependencies = []jsonlDep{{
					IssueID:     id,
					DependsOnID: fmt.Sprintf("blk-%03d", i-1),
					Type:        "blocks",
					CreatedAt:   now,
					CreatedBy:   "tester",
					Metadata:    "{}",
				}}
			}
			if i%2 == 0 {
				item.Comments = []jsonlComment{
					{ID: nextCommentID, IssueID: id, Author: "alice", Text: fmt.Sprintf("c1-%03d", i), CreatedAt: now},
					{ID: nextCommentID + 1, IssueID: id, Author: "bob", Text: fmt.Sprintf("c2-%03d", i), CreatedAt: now},
				}
				nextCommentID += 2
			}
			line, err := json.Marshal(item)
			if err != nil {
				t.Fatalf("marshal %d: %v", i, err)
			}
			buf.Write(line)
			buf.WriteByte('\n')
		}

		jsonlPath := filepath.Join(dir, ".beads", "issues.jsonl")
		if err := os.WriteFile(jsonlPath, []byte(buf.String()), 0o600); err != nil {
			t.Fatalf("write issues.jsonl: %v", err)
		}
		runSetupCmd(t, dir, brBin, "sync", "--import-only")

		store, err := Open(Config{Adapter: AdapterBRSQLite, Path: dir, Actor: "worker-blk", Timeout: 20 * time.Second})
		if err != nil {
			t.Fatalf("Open br-sqlite: %v", err)
		}
		brStore := store.(*BRSQLite)

		beforeInfo, err := os.Stat(jsonlPath)
		if err != nil {
			t.Fatalf("stat before: %v", err)
		}

		listed, err := store.List(ctx, ListQuery{IncludeClosed: true, IncludeComments: true})
		if err != nil {
			t.Fatalf("List(IncludeComments): %v", err)
		}
		brStore.jsonlMu.Lock()
		cachedPath := brStore.jsonlPath
		brStore.jsonlMu.Unlock()
		if cachedPath != jsonlPath {
			t.Fatalf("expected JSONL fast path to cache %q, got %q", jsonlPath, cachedPath)
		}
		if len(listed) != totalIssues {
			t.Fatalf("got %d tasks, want %d", len(listed), totalIssues)
		}
		byID := make(map[string]Task, len(listed))
		for _, task := range listed {
			byID[task.ID] = task
		}
		for i := 0; i < totalIssues; i++ {
			id := fmt.Sprintf("blk-%03d", i)
			got := byID[id]
			if got.Design != fmt.Sprintf("design %03d", i) || got.Notes != fmt.Sprintf("notes %03d", i) || got.AcceptanceCriteria != fmt.Sprintf("ac %03d", i) {
				t.Fatalf("task %s text fields mismatch: design=%q notes=%q ac=%q", id, got.Design, got.Notes, got.AcceptanceCriteria)
			}
			if i > 0 {
				wantDep := []DependencyRef{{ID: fmt.Sprintf("blk-%03d", i-1), Title: fmt.Sprintf("Task %03d", i-1), Type: "blocks"}}
				assertDepRefsEqual(t, got.BlockedBy, wantDep)
			}
			if i%2 == 0 {
				if len(got.Comments) != 2 || got.Comments[0].Body != fmt.Sprintf("c1-%03d", i) || got.Comments[1].Body != fmt.Sprintf("c2-%03d", i) {
					t.Fatalf("task %s comments = %+v", id, got.Comments)
				}
			} else if len(got.Comments) != 0 {
				t.Fatalf("task %s unexpected comments = %+v", id, got.Comments)
			}
		}

		afterInfo, err := os.Stat(jsonlPath)
		if err != nil {
			t.Fatalf("stat after: %v", err)
		}
		if !afterInfo.ModTime().Equal(beforeInfo.ModTime()) || afterInfo.Size() != beforeInfo.Size() {
			t.Fatalf("List(IncludeComments) mutated issues.jsonl: before=(%v,%d) after=(%v,%d)",
				beforeInfo.ModTime(), beforeInfo.Size(), afterInfo.ModTime(), afterInfo.Size())
		}
	})

	t.Run("dirty_unflushed_comments_fall_back_to_batched_show_readonly", func(t *testing.T) {
		dir := t.TempDir()
		initTracker(t, dir, brBin, "--prefix", "drc")

		store, err := Open(Config{Adapter: AdapterBRSQLite, Path: dir, Actor: "worker-drc", Timeout: 20 * time.Second})
		if err != nil {
			t.Fatalf("Open br-sqlite: %v", err)
		}
		brStore := store.(*BRSQLite)

		created := make([]Task, 5)
		for i := range created {
			task, err := store.Create(ctx, CreateInput{Title: fmt.Sprintf("Dirty comment task %d", i)})
			if err != nil {
				t.Fatalf("Create %d: %v", i, err)
			}
			created[i] = task
		}

		jsonlPath := filepath.Join(dir, ".beads", "issues.jsonl")
		beforeInfo, err := os.Stat(jsonlPath)
		if err != nil {
			t.Fatalf("stat before: %v", err)
		}

		for i, task := range created {
			runSetupCmd(t, dir, brBin, "comments", "add", task.ID, fmt.Sprintf("unflushed-%d", i), "--no-auto-flush")
		}

		listed, err := store.List(ctx, ListQuery{IncludeClosed: true, IncludeComments: true})
		if err != nil {
			t.Fatalf("List(IncludeComments) on dirty DB: %v", err)
		}
		brStore.jsonlMu.Lock()
		cachedPath := brStore.jsonlPath
		brStore.jsonlMu.Unlock()
		if cachedPath != "" {
			t.Fatalf("expected dirty DB to bypass JSONL cache, got %q", cachedPath)
		}
		byID := make(map[string]Task, len(listed))
		for _, task := range listed {
			byID[task.ID] = task
		}
		for i, task := range created {
			got := byID[task.ID]
			wantBody := fmt.Sprintf("unflushed-%d", i)
			if len(got.Comments) != 1 || got.Comments[0].Body != wantBody {
				t.Fatalf("task %s comments = %+v, want %q", task.ID, got.Comments, wantBody)
			}
		}

		afterInfo, err := os.Stat(jsonlPath)
		if err != nil {
			t.Fatalf("stat after: %v", err)
		}
		if !afterInfo.ModTime().Equal(beforeInfo.ModTime()) || afterInfo.Size() != beforeInfo.Size() {
			t.Fatalf("List(IncludeComments) flushed issues.jsonl on dirty DB: before=(%v,%d) after=(%v,%d)",
				beforeInfo.ModTime(), beforeInfo.Size(), afterInfo.ModTime(), afterInfo.Size())
		}
	})
}

func mustRevision(t *testing.T, ctx context.Context, r Revisioner) string {
	t.Helper()
	rev, err := r.Revision(ctx)
	if err != nil {
		t.Fatalf("Revision: %v", err)
	}
	if strings.TrimSpace(rev) == "" {
		t.Fatal("Revision returned empty token")
	}
	return rev
}

func mustRevisionChanged(t *testing.T, ctx context.Context, r Revisioner, prev, op string) string {
	t.Helper()
	next := mustRevision(t, ctx, r)
	if next == prev {
		t.Fatalf("Revision did not change after %s: still %q", op, next)
	}
	return next
}

func TestE2ETKRoundTrip(t *testing.T) {
	clearTrackerEnv(t)
	requireBinary(t, "tk")
	dir := t.TempDir()
	// Without its own .tickets, tk create would use one in a parent directory.
	mustMkdirAll(t, filepath.Join(dir, ".tickets"))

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
		BulkComments: true,
		Revision:     true,
	}
	if caps != wantCaps {
		t.Fatalf("unexpected tk capabilities: got %+v, want %+v", caps, wantCaps)
	}
	revStore := store.(Revisioner)
	rev := mustRevision(t, ctx, revStore)

	p2 := 2
	blocker, err := store.Create(ctx, CreateInput{Title: "TK blocker", Priority: &p2})
	if err != nil {
		t.Fatalf("Create blocker: %v", err)
	}
	rev = mustRevisionChanged(t, ctx, revStore, rev, "Create blocker")
	if _, err := store.List(ctx, ListQuery{IncludeClosed: true}); err != nil {
		t.Fatalf("List after first create: %v", err)
	}
	if afterList := mustRevision(t, ctx, revStore); afterList != rev {
		t.Fatalf("tk Revision changed across read-only List: before=%q after=%q", rev, afterList)
	}
	task, err := store.Create(ctx, CreateInput{Title: "TK main", Priority: &p2, Labels: []string{"backend"}})
	if err != nil {
		t.Fatalf("Create main: %v", err)
	}
	rev = mustRevisionChanged(t, ctx, revStore, rev, "Create main")
	if err := store.AddDependency(ctx, task.ID, blocker.ID); err != nil {
		t.Fatalf("AddDependency: %v", err)
	}
	rev = mustRevisionChanged(t, ctx, revStore, rev, "AddDependency")
	deps, err := store.Dependencies(ctx, task.ID)
	if err != nil || len(deps) != 1 || deps[0].ID != blocker.ID {
		t.Fatalf("Dependencies: %+v, err=%v", deps, err)
	}
	if err := store.RemoveDependency(ctx, task.ID, blocker.ID); err != nil {
		t.Fatalf("RemoveDependency: %v", err)
	}
	rev = mustRevisionChanged(t, ctx, revStore, rev, "RemoveDependency")

	claimed, err := store.Claim(ctx, task.ID)
	if err != nil || claimed.Status != StatusInProgress {
		t.Fatalf("Claim: %+v, err=%v", claimed, err)
	}
	rev = mustRevisionChanged(t, ctx, revStore, rev, "Claim")
	if err := store.Heartbeat(ctx, task.ID); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if err := store.Release(ctx, task.ID); err != nil {
		t.Fatalf("Release: %v", err)
	}
	rev = mustRevisionChanged(t, ctx, revStore, rev, "Release")
	if err := store.AddComment(ctx, task.ID, "tk note"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}
	rev = mustRevisionChanged(t, ctx, revStore, rev, "AddComment")
	comments, err := store.Comments(ctx, task.ID)
	if err != nil || len(comments) == 0 {
		t.Fatalf("Comments: %+v, err=%v", comments, err)
	}
	listedComments, err := store.List(ctx, ListQuery{IncludeClosed: true, IncludeComments: true})
	if err != nil {
		t.Fatalf("List(IncludeComments): %v", err)
	}
	tkIdx := slices.IndexFunc(listedComments, func(it Task) bool { return it.ID == task.ID })
	if tkIdx == -1 || !slices.ContainsFunc(listedComments[tkIdx].Comments, func(c Comment) bool { return strings.Contains(c.Body, "tk note") }) {
		t.Fatalf("tk List(IncludeComments) comments = %+v, want tk note", listedComments)
	}
	if err := store.Close(ctx, task.ID, CloseInput{Reason: "done"}); err != nil {
		t.Fatalf("Close: %v", err)
	}
	_ = mustRevisionChanged(t, ctx, revStore, rev, "Close")
	got, err := store.Get(ctx, task.ID)
	if err != nil || got.Status != StatusClosed {
		t.Fatalf("Get after close: %+v, err=%v", got, err)
	}
}

func TestE2EBRSQLiteReadOnlyAndEnvScrub(t *testing.T) {
	ctx := context.Background()
	clearTrackerEnv(t)
	brBin := requireBinary(t, "br")
	dir := t.TempDir()
	initTracker(t, dir, brBin, "--prefix", "ro")

	// Stat DB + WAL right after br init BEFORE any read. With ReadOnly: true
	// (--no-auto-import), even the very first List must not write to beads.db!
	dbPath := filepath.Join(dir, ".beads", "beads.db")
	walCertPath := dbPath + "-wal-cert"
	beforeDB, err := os.Stat(dbPath)
	if err != nil {
		t.Fatalf("stat beads.db: %v", err)
	}
	beforeCert, err := os.Stat(walCertPath)
	if err != nil {
		t.Fatalf("stat wal-cert: %v", err)
	}

	// Poison ambient BEADS_* to prove EnvScrub isolates both subprocesses and Revision().
	t.Setenv("BEADS_DB", "/nonexistent/poison.db")
	t.Setenv("BEADS_DIR", "/nonexistent/.beads")

	roStore, err := Open(Config{
		Adapter:        AdapterBRSQLite,
		Path:           dir,
		Actor:          "ro-reader",
		ReadOnly:       true,
		EnvScrub:       []string{"BEADS_*", "BD_*"},
		MaxOutputBytes: 4 << 20,
		Timeout:        15 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open br ReadOnly: %v", err)
	}

	revBefore := mustRevision(t, ctx, roStore.(Revisioner))
	if tasks, err := roStore.List(ctx, ListQuery{IncludeClosed: true}); err != nil || len(tasks) != 0 {
		t.Fatalf("ReadOnly br initial List = (%+v, %v), want empty", tasks, err)
	}
	if revAfter := mustRevision(t, ctx, roStore.(Revisioner)); revAfter != revBefore {
		t.Fatalf("ReadOnly br List mutated Revision even right after br init: before=%q after=%q", revBefore, revAfter)
	}
	afterDB, err := os.Stat(dbPath)
	if err != nil {
		t.Fatalf("stat beads.db after: %v", err)
	}
	afterCert, err := os.Stat(walCertPath)
	if err != nil {
		t.Fatalf("stat wal-cert after: %v", err)
	}
	if !afterDB.ModTime().Equal(beforeDB.ModTime()) || afterCert.Size() != beforeCert.Size() {
		t.Fatalf("ReadOnly br List wrote to DB/WAL: db before=%v after=%v, cert before=%d after=%d",
			beforeDB.ModTime(), afterDB.ModTime(), beforeCert.Size(), afterCert.Size())
	}

	// Writes must fail with ErrReadOnly.
	if _, err := roStore.Create(ctx, CreateInput{Title: "blocked"}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("ReadOnly br Create err = %v, want ErrReadOnly", err)
	}

	// Mutate via a separate writable store (using scrubbed env too), then verify ReadOnly reads see it.
	rwStore, err := Open(Config{
		Adapter:  AdapterBRSQLite,
		Path:     dir,
		Actor:    "rw-writer",
		EnvScrub: []string{"BEADS_*", "BD_*"},
		Timeout:  15 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open br writable: %v", err)
	}
	created, err := rwStore.Create(ctx, CreateInput{Title: "Visible to RO"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := rwStore.AddComment(ctx, created.ID, "ro comment"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}

	listed, err := roStore.List(ctx, ListQuery{IncludeClosed: true, IncludeComments: true})
	if err != nil || len(listed) != 1 || listed[0].ID != created.ID || len(listed[0].Comments) != 1 || listed[0].Comments[0].Body != "ro comment" {
		t.Fatalf("ReadOnly br List(IncludeComments) = (%+v, %v)", listed, err)
	}
	if err := roStore.Close(ctx, created.ID, CloseInput{}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("ReadOnly br Close err = %v, want ErrReadOnly", err)
	}
}

func TestE2EBDDoltReadOnlyAndEnvScrub(t *testing.T) {
	ctx := context.Background()
	clearTrackerEnv(t)
	bdBin := requireBinary(t, "bd")
	dir := t.TempDir()
	initTracker(t, dir, bdBin, "--non-interactive", "--prefix", "ro")

	rwStore, err := Open(Config{
		Adapter: AdapterBDDolt,
		Path:    dir,
		Actor:   "rw-bd",
		Timeout: 45 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open bd writable: %v", err)
	}
	created, err := rwStore.Create(ctx, CreateInput{Title: "Dolt RO task"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := rwStore.AddComment(ctx, created.ID, "bd ro comment"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}

	// Poison ambient BEADS_DOLT_SERVER_HOST to prove EnvScrub isolates Revision() and bd CLI.
	t.Setenv("BEADS_DOLT_SERVER_HOST", "remote.poison.invalid")
	t.Setenv("BEADS_DOLT_SHARED_SERVER", "1")

	roStore, err := Open(Config{
		Adapter:        AdapterBDDolt,
		Path:           dir,
		Actor:          "ro-bd",
		ReadOnly:       true,
		EnvScrub:       []string{"BEADS_*", "BD_*"},
		MaxOutputBytes: 4 << 20,
		Timeout:        45 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open bd ReadOnly: %v", err)
	}

	rev := mustRevision(t, ctx, roStore.(Revisioner))
	listed, err := roStore.List(ctx, ListQuery{IncludeClosed: true})
	if err != nil || len(listed) != 1 || listed[0].ID != created.ID {
		t.Fatalf("ReadOnly bd List = (%+v, %v)", listed, err)
	}
	exported, err := roStore.List(ctx, ListQuery{IncludeClosed: true, IncludeComments: true})
	if err != nil || len(exported) != 1 || len(exported[0].Comments) != 1 || exported[0].Comments[0].Body != "bd ro comment" {
		t.Fatalf("ReadOnly bd List(IncludeComments) = (%+v, %v)", exported, err)
	}
	if gotRev := mustRevision(t, ctx, roStore.(Revisioner)); gotRev != rev {
		t.Fatalf("ReadOnly bd reads changed Revision: before=%q after=%q", rev, gotRev)
	}
	if _, err := roStore.Create(ctx, CreateInput{Title: "blocked"}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("ReadOnly bd Create err = %v, want ErrReadOnly", err)
	}
	if err := roStore.Close(ctx, created.ID, CloseInput{}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("ReadOnly bd Close err = %v, want ErrReadOnly", err)
	}
}
