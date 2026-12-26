package taskstore

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func beadsAuditStore(t *testing.T, adapter AdapterKind, actor string) (TaskStore, string) {
	t.Helper()
	clearTrackerEnv(t)
	dir := t.TempDir()
	if adapter == AdapterBDDolt {
		initTracker(t, dir, requireBinary(t, "bd"), "--non-interactive", "--prefix", "aud")
	} else {
		initTracker(t, dir, requireBinary(t, "br"), "--prefix", "aud")
	}
	return beadsAuditOpen(t, adapter, dir, actor), dir
}

func beadsAuditOpen(t *testing.T, adapter AdapterKind, dir, actor string) TaskStore {
	t.Helper()
	store, err := Open(Config{Adapter: adapter, Path: dir, Actor: actor, Timeout: 90 * time.Second})
	if err != nil {
		t.Fatalf("Open(%s): %v", adapter, err)
	}
	return store
}

func beadsAuditCreate(t *testing.T, store TaskStore, input CreateInput) Task {
	t.Helper()
	task, err := store.Create(context.Background(), input)
	if err != nil {
		t.Fatalf("Create(%+v): %v", input, err)
	}
	return task
}

// beadsAuditDecoy writes a .beads directory like the one bd init leaves and
// returns a function listing every path below it with its size.
func beadsAuditDecoy(t *testing.T, dir string) func() []string {
	t.Helper()
	mustWriteFile(t, filepath.Join(mustMkdirBeads(t, dir), "metadata.json"),
		`{"database":"dolt","backend":"dolt","dolt_mode":"embedded","dolt_database":"decoy"}`)
	return func() []string {
		var out []string
		err := filepath.WalkDir(filepath.Join(dir, ".beads"), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			if d.IsDir() {
				out = append(out, path)
			} else {
				out = append(out, fmt.Sprintf("%s %d", path, info.Size()))
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
}

// testBeadsAuditIsolation proves initTracker keeps a tracker inside its temp
// dir although an ancestor, which is also the home directory, has a store.
func testBeadsAuditIsolation(t *testing.T, adapter AdapterKind, binary string, initArgs ...string) {
	clearTrackerEnv(t)
	bin := requireBinary(t, binary)
	root := t.TempDir()
	snapshot := beadsAuditDecoy(t, root)
	t.Setenv("HOME", root)
	before := snapshot()
	dir := mustMkdirAll(t, filepath.Join(root, "work"))
	initTracker(t, dir, bin, initArgs...)

	ctx := context.Background()
	store := beadsAuditOpen(t, adapter, dir, "w")
	task := beadsAuditCreate(t, store, CreateInput{Title: "inside"})
	if _, err := store.Claim(ctx, task.ID); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if tasks, err := store.List(ctx, ListQuery{IncludeComments: true}); err != nil || len(tasks) != 1 {
		t.Fatalf("List = %+v, %v; want only the new task", tasks, err)
	}
	if after := snapshot(); !slices.Equal(before, after) {
		t.Fatalf("%s changed the ancestor store:\nbefore %q\nafter  %q", binary, before, after)
	}
}

func TestE2EBRSQLiteStaysInTempDir(t *testing.T) {
	testBeadsAuditIsolation(t, AdapterBRSQLite, "br")
}

func TestE2EBDDoltStaysInTempDir(t *testing.T) {
	testBeadsAuditIsolation(t, AdapterBDDolt, "bd", "--non-interactive", "--prefix", "iso")
}

// testBeadsAuditClaimRace runs the claim commands behind Claim's own ownership
// check, so every loser is decided by the tracker, and then whole Claims.
func testBeadsAuditClaimRace(t *testing.T, adapter AdapterKind, rounds int) {
	setup, dir := beadsAuditStore(t, adapter, "setup")
	ctx := context.Background()
	const workers = 4
	stores := make([]TaskStore, workers)
	for i := range stores {
		stores[i] = beadsAuditOpen(t, adapter, dir, fmt.Sprintf("worker-%d", i))
	}
	for round := 0; round < rounds; round++ {
		task := beadsAuditCreate(t, setup, CreateInput{Title: "contested", Description: "body", Labels: []string{"keep"}})
		errs := make([]error, workers)
		tasks := make([]Task, workers)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range stores {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				tasks[i], errs[i] = stores[i].Claim(ctx, task.ID)
			}()
		}
		close(start)
		wg.Wait()
		winner := -1
		for i, err := range errs {
			switch {
			case err == nil && winner >= 0:
				t.Fatalf("round %d: workers %d and %d both won", round, winner, i)
			case err == nil:
				winner = i
			case !errors.Is(err, ErrLostRace):
				t.Errorf("round %d: loser %d got %v, want ErrLostRace", round, i, err)
			}
		}
		if winner < 0 {
			t.Fatalf("round %d: nobody won: %v", round, errs)
		}
		got, err := setup.Get(ctx, task.ID)
		if err != nil || got.Assignee != fmt.Sprintf("worker-%d", winner) || got.Status != StatusInProgress {
			t.Fatalf("round %d: stored %+v, %v; winner %d", round, got, err, winner)
		}
		if w := tasks[winner]; w.Description != "body" || !slices.Equal(w.Labels, []string{"keep"}) || w.Assignee != got.Assignee {
			t.Errorf("round %d: Claim returned an incomplete task: %+v", round, w)
		}
		loser := stores[(winner+1)%workers]
		if err := loser.Release(ctx, task.ID); !errors.Is(err, ErrNotOwner) {
			t.Errorf("Release by a loser: %v, want ErrNotOwner", err)
		}
		if err := loser.Heartbeat(ctx, task.ID); !errors.Is(err, ErrNotOwner) {
			t.Errorf("Heartbeat by a loser: %v, want ErrNotOwner", err)
		}
	}
}

func TestE2EBRSQLiteClaimRace(t *testing.T) { testBeadsAuditClaimRace(t, AdapterBRSQLite, 5) }
func TestE2EBDDoltClaimRace(t *testing.T)   { testBeadsAuditClaimRace(t, AdapterBDDolt, 2) }

// testBeadsAuditLeadingDash checks that text starting with "-" is stored as
// text. "--help" used to report success without writing anything, and "-f<path>"
// posted the contents of that file.
func testBeadsAuditLeadingDash(t *testing.T, adapter AdapterKind) {
	store, _ := beadsAuditStore(t, adapter, "w")
	ctx := context.Background()
	task := beadsAuditCreate(t, store, CreateInput{
		Title: "--help", Description: "- item", Assignee: "-me", Labels: []string{"-x", "ok"},
	})
	got, err := store.Get(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got.Labels)
	if got.Title != "--help" || got.Description != "- item" || got.Assignee != "-me" || !slices.Equal(got.Labels, []string{"-x", "ok"}) {
		t.Errorf("created task = %+v", got)
	}

	title, desc := "-t", "--json --actor nobody"
	if got, err := store.Update(ctx, task.ID, UpdateInput{Title: &title, Description: &desc}); err != nil || got.Title != title || got.Description != desc {
		t.Errorf("Update = %+v, %v", got, err)
	}

	secret := filepath.Join(t.TempDir(), "secret")
	mustWriteFile(t, secret, "file contents")
	want := []string{"--help", "-f" + secret, "- multi\nline, ünï", "--"}
	for _, body := range want {
		if err := store.AddComment(ctx, task.ID, body); err != nil {
			t.Errorf("AddComment(%q): %v", body, err)
		}
	}
	comments, err := store.Comments(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	var bodies []string
	for _, c := range comments {
		bodies = append(bodies, c.Body)
	}
	slices.Sort(bodies)
	slices.Sort(want)
	if !slices.Equal(bodies, want) {
		t.Errorf("comments = %q, want %q", bodies, want)
	}

	if err := store.AddLabel(ctx, task.ID, "-l"); err != nil {
		t.Errorf("AddLabel: %v", err)
	}
	if err := store.RemoveLabel(ctx, task.ID, "-x"); err != nil {
		t.Errorf("RemoveLabel: %v", err)
	}
	// A comma separates labels in both CLIs.
	for name, err := range map[string]error{
		"AddLabel":    store.AddLabel(ctx, task.ID, "a,b"),
		"RemoveLabel": store.RemoveLabel(ctx, task.ID, "-l,ok"),
	} {
		if !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s with a comma: %v, want ErrInvalidConfig", name, err)
		}
	}
	if _, err := store.Create(ctx, CreateInput{Title: "x", Labels: []string{"a,b"}}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("Create with a comma label: %v, want ErrInvalidConfig", err)
	}
	if err := store.Close(ctx, task.ID, CloseInput{Reason: "--help", Force: true}); err != nil {
		t.Errorf("Close: %v", err)
	}
	got, err = store.Get(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got.Labels)
	if !slices.Equal(got.Labels, []string{"-l", "ok"}) || got.Status != StatusClosed || got.CloseReason != "--help" {
		t.Errorf("final task = %+v", got)
	}
	if _, err := store.Get(ctx, "--help"); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("Get(--help): %v, want ErrInvalidConfig", err)
	}
}

func TestE2EBRSQLiteLeadingDash(t *testing.T) { testBeadsAuditLeadingDash(t, AdapterBRSQLite) }
func TestE2EBDDoltLeadingDash(t *testing.T)   { testBeadsAuditLeadingDash(t, AdapterBDDolt) }

// testBeadsAuditClosed covers a worker that closes and then releases (as a
// deferred Release does), and closing twice.
func testBeadsAuditClosed(t *testing.T, adapter AdapterKind) {
	store, _ := beadsAuditStore(t, adapter, "w")
	ctx := context.Background()
	task := beadsAuditCreate(t, store, CreateInput{Title: "a"})
	if _, err := store.Claim(ctx, task.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(ctx, task.ID, CloseInput{Reason: "finished"}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(ctx, task.ID, CloseInput{Reason: "again"}); err != nil {
		t.Errorf("second Close: %v, want nil", err)
	}
	if err := store.Release(ctx, task.ID); !errors.Is(err, ErrNotOwner) {
		t.Errorf("Release of a closed task: %v, want ErrNotOwner", err)
	}
	got, err := store.Get(ctx, task.ID)
	if err != nil || got.Status != StatusClosed || got.CloseReason != "finished" {
		t.Errorf("task = %+v, %v; want it closed as before", got, err)
	}
	if _, err := store.Claim(ctx, task.ID); !errors.Is(err, ErrLostRace) {
		t.Errorf("Claim of a closed task: %v, want ErrLostRace", err)
	}
}

func TestE2EBRSQLiteClosedStaysClosed(t *testing.T) { testBeadsAuditClosed(t, AdapterBRSQLite) }
func TestE2EBDDoltClosedStaysClosed(t *testing.T)   { testBeadsAuditClosed(t, AdapterBDDolt) }

func TestE2EBRSQLiteDeletedIsNotFound(t *testing.T) {
	store, dir := beadsAuditStore(t, AdapterBRSQLite, "w")
	ctx := context.Background()
	gone := beadsAuditCreate(t, store, CreateInput{Title: "gone"})
	dependent := beadsAuditCreate(t, store, CreateInput{Title: "dependent"})
	for i := 0; i < 4; i++ { // enough tasks for the JSONL path
		beadsAuditCreate(t, store, CreateInput{Title: fmt.Sprintf("filler %d", i)})
	}
	if err := store.AddDependency(ctx, dependent.ID, gone.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.AddComment(ctx, gone.ID, "hi"); err != nil {
		t.Fatal(err)
	}
	runSetupCmd(t, dir, requireBinary(t, "br"), "delete", gone.ID, "--force")

	title := "zombie"
	_, getErr := store.Get(ctx, gone.ID)
	_, claimErr := store.Claim(ctx, gone.ID)
	_, updateErr := store.Update(ctx, gone.ID, UpdateInput{Title: &title})
	for name, err := range map[string]error{
		"Get": getErr, "Claim": claimErr, "Update": updateErr,
		"Release":    store.Release(ctx, gone.ID),
		"Heartbeat":  store.Heartbeat(ctx, gone.ID),
		"Close":      store.Close(ctx, gone.ID, CloseInput{}),
		"AddComment": store.AddComment(ctx, gone.ID, "x"),
		"AddLabel":   store.AddLabel(ctx, gone.ID, "x"),
	} {
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("%s on a deleted task: %v, want ErrNotFound", name, err)
		}
	}
	listed, err := store.List(ctx, ListQuery{IncludeClosed: true, IncludeComments: true})
	if err != nil || len(listed) != 5 {
		t.Errorf("List = %d tasks, %v; want 5", len(listed), err)
	}
	ready, err := store.Ready(ctx, ListQuery{})
	if err != nil || len(ready) != 5 {
		t.Errorf("Ready = %d tasks, %v; want 5", len(ready), err)
	}
	for _, task := range append(listed, ready...) {
		if task.ID == gone.ID || len(task.BlockedBy) != 0 {
			t.Errorf("deleted task still visible in %+v", task)
		}
	}
	if deps, err := store.Dependencies(ctx, dependent.ID); err != nil || len(deps) != 0 {
		t.Errorf("Dependencies = %+v, %v; want none", deps, err)
	}
}

func TestE2EBRSQLiteReplaceDescription(t *testing.T) {
	store, _ := beadsAuditStore(t, AdapterBRSQLite, "w")
	ctx := context.Background()
	long := strings.Repeat("long text ", 10)
	blocker := beadsAuditCreate(t, store, CreateInput{Title: "blocker"})
	task := beadsAuditCreate(t, store, CreateInput{Title: "old", Description: long, Labels: []string{"keep"}})

	for _, desc := range []string{"short", ""} {
		title := "title for " + desc
		got, err := store.Update(ctx, task.ID, UpdateInput{Title: &title, Description: &desc})
		if err != nil {
			t.Fatalf("Update(description %q): %v", desc, err)
		}
		if got.Title != title || got.Description != desc || !slices.Equal(got.Labels, []string{"keep"}) || got.CreatedAt == nil {
			t.Errorf("Update(description %q) = %+v", desc, got)
		}
	}

	// Forcing the description must not force the status past an open blocker.
	if _, err := store.Update(ctx, task.ID, UpdateInput{Description: &long}); err != nil {
		t.Fatal(err)
	}
	if err := store.AddDependency(ctx, task.ID, blocker.ID); err != nil {
		t.Fatal(err)
	}
	empty, started := "", StatusInProgress
	if _, err := store.Update(ctx, task.ID, UpdateInput{Description: &empty, Status: &started}); err == nil {
		t.Error("Update started a blocked task")
	}
	got, err := store.Get(ctx, task.ID)
	if err != nil || got.Status != StatusOpen || got.Description != long {
		t.Errorf("after the refused Update: %+v, %v; want nothing changed", got, err)
	}
	if _, err := store.Claim(ctx, task.ID); !errors.Is(err, ErrLostRace) {
		t.Errorf("Claim of a blocked task: %v, want ErrLostRace", err)
	}
}

func TestE2EBDDoltMetadataValues(t *testing.T) {
	store, dir := beadsAuditStore(t, AdapterBDDolt, "w")
	ctx := context.Background()
	task := beadsAuditCreate(t, store, CreateInput{Title: "a", Labels: []string{`say "hi"`}, Metadata: map[string]string{"keep": "1"}})
	values := map[string]string{"n": "5.0", "b": "true", "z": "null", "o": `{"a":1}`, "s": "007", "d": "-x"}
	for k, v := range values {
		if err := store.SetMetadata(ctx, task.ID, k, v); err != nil {
			t.Fatalf("SetMetadata(%s, %s): %v", k, v, err)
		}
	}
	values["keep"] = "1"
	got, err := store.Get(ctx, task.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	for k, v := range values {
		if got.Metadata[k] != v {
			t.Errorf("metadata %s = %q, want %q", k, got.Metadata[k], v)
		}
	}
	if !slices.Equal(got.Labels, []string{`say "hi"`}) {
		t.Errorf("labels = %q", got.Labels)
	}

	// Values that bd itself stored as other JSON types must not break reads.
	bd := requireBinary(t, "bd")
	runSetupCmd(t, dir, bd, "update", task.ID, "--set-metadata", "n=5")
	runSetupCmd(t, dir, bd, "update", task.ID, "--metadata", `{"o":{"x": 2}}`)
	for _, q := range []ListQuery{{Metadata: map[string]string{"n": "5"}}, {IncludeComments: true}} {
		tasks, err := store.List(ctx, q)
		if err != nil || len(tasks) != 1 || tasks[0].Metadata["o"] != `{"x":2}` {
			t.Errorf("List(%+v) = %+v, %v", q, tasks, err)
		}
	}
}

// TestE2EBDDoltClaimNotClaimable claims a task that was started without an
// assignee, which passes Claim's own check and is then refused by bd.
func TestE2EBDDoltClaimNotClaimable(t *testing.T) {
	store, _ := beadsAuditStore(t, AdapterBDDolt, "w")
	ctx := context.Background()
	task := beadsAuditCreate(t, store, CreateInput{Title: "a"})
	started := StatusInProgress
	if _, err := store.Update(ctx, task.ID, UpdateInput{Status: &started}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Claim(ctx, task.ID); !errors.Is(err, ErrLostRace) {
		t.Fatalf("Claim: %v, want ErrLostRace", err)
	}
}

// TestE2EBDDoltReadyIsNotTruncated goes past bd ready's default limit of 100.
func TestE2EBDDoltReadyIsNotTruncated(t *testing.T) {
	store, dir := beadsAuditStore(t, AdapterBDDolt, "w")
	var jsonl strings.Builder
	for i := 0; i < 103; i++ {
		fmt.Fprintf(&jsonl, `{"id":"aud-%03d","title":"T%d","status":"open","priority":2,"issue_type":"task","created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z"}`+"\n", i, i)
	}
	mustWriteFile(t, filepath.Join(dir, "many.jsonl"), jsonl.String())
	runSetupCmd(t, dir, requireBinary(t, "bd"), "import", "many.jsonl")
	ready, err := store.Ready(context.Background(), ListQuery{})
	if err != nil || len(ready) != 103 {
		t.Fatalf("Ready = %d tasks, %v; want 103", len(ready), err)
	}
}

// TestE2EBRSQLiteBatchBoundary hydrates 101 tasks through br show, one more
// than a batch, because the unflushed write makes the JSONL export stale.
func TestE2EBRSQLiteBatchBoundary(t *testing.T) {
	store, dir := beadsAuditStore(t, AdapterBRSQLite, "w")
	ctx := context.Background()
	var jsonl strings.Builder
	const n = brShowBatchSize + 1
	for i := 0; i < n; i++ {
		fmt.Fprintf(&jsonl, `{"id":"aud-%03d","title":"T%d","status":"open","priority":2,"issue_type":"task","created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z","comments":[{"id":%d,"issue_id":"aud-%03d","author":"a","text":"comment %d","created_at":"2026-01-01T00:00:00Z"}]}`+"\n", i, i, i+1, i, i)
	}
	mustWriteFile(t, filepath.Join(dir, ".beads", "issues.jsonl"), jsonl.String())
	br := requireBinary(t, "br")
	runSetupCmd(t, dir, br, "sync", "--import-only")
	runSetupCmd(t, dir, br, "comments", "add", "aud-100", "fresh", "--no-auto-flush")
	tasks, err := store.List(ctx, ListQuery{IncludeComments: true})
	if err != nil || len(tasks) != n {
		t.Fatalf("List = %d tasks, %v; want %d", len(tasks), err, n)
	}
	for _, task := range tasks {
		want := 1
		if task.ID == "aud-100" {
			want = 2
		}
		if len(task.Comments) != want {
			t.Errorf("%s has %d comments, want %d", task.ID, len(task.Comments), want)
		}
	}
	if ready, err := store.Ready(ctx, ListQuery{}); err != nil || len(ready) != n {
		t.Errorf("Ready = %d tasks, %v; want %d", len(ready), err, n)
	}
}

// TestE2EBRSQLiteRevisionSameSizeWrites makes same-length edits as fast as br
// allows, and checks that every one changes the token.
func TestE2EBRSQLiteRevisionSameSizeWrites(t *testing.T) {
	store, dir := beadsAuditStore(t, AdapterBRSQLite, "w")
	br := requireBinary(t, "br")
	task := beadsAuditCreate(t, store, CreateInput{Title: "t-00"})
	seen := map[string]int{mustRevision(t, context.Background(), store.(Revisioner)): -1}
	for i := 0; i < 30; i++ {
		runSetupCmd(t, dir, br, "update", task.ID, "--title", fmt.Sprintf("t+%02d", i), "--no-auto-flush")
		rev := mustRevision(t, context.Background(), store.(Revisioner))
		if prev, dup := seen[rev]; dup {
			t.Fatalf("edit %d has the same revision as edit %d", i, prev)
		}
		seen[rev] = i
	}
}

func TestE2EBRSQLiteLockTimeoutIsNotASentinel(t *testing.T) {
	setup, dir := beadsAuditStore(t, AdapterBRSQLite, "w")
	task := beadsAuditCreate(t, setup, CreateInput{Title: "a"})
	unlock, err := lockTestStateFile(filepath.Join(dir, ".beads", ".write")) // .write.lock
	if err != nil {
		t.Fatal(err)
	}
	store, err := Open(Config{Path: dir, Actor: "w", Timeout: 20 * time.Second, BRLockTimeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.Claim(context.Background(), task.ID)
	var adapterErr *AdapterError
	if !errors.As(err, &adapterErr) || errors.Is(err, ErrNotFound) || errors.Is(err, ErrLostRace) || errors.Is(err, ErrNotOwner) {
		t.Errorf("Claim under a held lock: %v, want a plain AdapterError", err)
	}
	unlock()
	if _, err := store.Claim(context.Background(), task.ID); err != nil {
		t.Errorf("Claim after the lock was released: %v", err)
	}
}

// TestE2EBRSQLiteRevisionForeignRedirect checks that Revision does not keep
// returning the token of a local store that br no longer writes to.
func TestE2EBRSQLiteRevisionForeignRedirect(t *testing.T) {
	store, dir := beadsAuditStore(t, AdapterBRSQLite, "w")
	_, shared := beadsAuditStore(t, AdapterBRSQLite, "w")
	ctx := context.Background()
	mustMkdirAll(t, filepath.Join(dir, ".git")) // puts the shared store out of bounds
	if err := os.WriteFile(filepath.Join(dir, ".beads", "redirect"), []byte(filepath.Join(shared, ".beads")), 0o600); err != nil {
		t.Fatal(err)
	}
	before, beforeErr := store.(Revisioner).Revision(ctx)
	beadsAuditCreate(t, store, CreateInput{Title: "written to the shared store"})
	after, afterErr := store.(Revisioner).Revision(ctx)
	if beforeErr == nil && afterErr == nil && before == after {
		t.Fatal("Revision did not change although a task was created")
	}
	if !errors.Is(afterErr, ErrUnsupported) {
		t.Errorf("Revision = %q, %v; want ErrUnsupported", after, afterErr)
	}
}
