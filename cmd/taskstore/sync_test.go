package main

import (
	"bytes"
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

	taskstore "github.com/andrew-bierman/taskstore"
)

func writeSyncConfig(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "sync.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func filesConfig(aDir, bDir string) string {
	return "sync:\n  owner: a\n  hold: {b: hold-1}\n  fields: [title, description, status]\n  max_creates: 20\n  a:\n    adapter: files\n    files: {dir: " + aDir + "}\n  b:\n    adapter: files\n    files: {dir: " + bDir + "}\n"
}

func seedFiles(t *testing.T, dir, title string) {
	t.Helper()
	store, err := taskstore.Open(taskstore.Config{Adapter: taskstore.AdapterFiles, Files: &taskstore.FilesConfig{Dir: dir}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Create(context.Background(), taskstore.CreateInput{Title: title}); err != nil {
		t.Fatal(err)
	}
}

func listFiles(t *testing.T, dir string) []taskstore.Task {
	t.Helper()
	store, err := taskstore.Open(taskstore.Config{Adapter: taskstore.AdapterFiles, Files: &taskstore.FilesConfig{Dir: dir}})
	if err != nil {
		t.Fatal(err)
	}
	tasks, err := store.List(context.Background(), taskstore.ListQuery{IncludeClosed: true})
	if err != nil {
		t.Fatal(err)
	}
	return tasks
}

func runSync(t *testing.T, cfgPath string, extra ...string) (int, string, string) {
	t.Helper()
	args := append([]string{"sync", "--config", cfgPath}, extra...)
	var out, errBuf bytes.Buffer
	code := run(context.Background(), args, &out, &errBuf)
	return code, out.String(), errBuf.String()
}

func TestSyncCommandDryRunWritesNothing(t *testing.T) {
	dir := t.TempDir()
	aDir, bDir := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	seedFiles(t, aDir, "Fix auth")
	cfg := writeSyncConfig(t, filesConfig(aDir, bDir))
	code, out, errOut := runSync(t, cfg)
	if code != 0 {
		t.Fatalf("code=%d out=%s err=%s", code, out, errOut)
	}
	if !strings.Contains(out, "DRY RUN") || !strings.Contains(out, "create") {
		t.Fatalf("out=%s", out)
	}
	if tasks := listFiles(t, bDir); len(tasks) != 0 {
		t.Fatalf("dry run created %v", tasks)
	}
	if _, err := os.Stat(filepath.Join(dir, "sync.yaml.state.json")); !os.IsNotExist(err) {
		t.Fatalf("dry run wrote state file: %v", err)
	}
}

func TestSyncCommandApplyCreatesHeldMirrorsThenNoop(t *testing.T) {
	dir := t.TempDir()
	aDir, bDir := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	seedFiles(t, aDir, "Fix auth")
	cfg := writeSyncConfig(t, filesConfig(aDir, bDir))
	code, out, errOut := runSync(t, cfg, "--apply")
	if code != 0 {
		t.Fatalf("code=%d out=%s err=%s", code, out, errOut)
	}
	tasks := listFiles(t, bDir)
	if len(tasks) != 1 || tasks[0].Title != "Fix auth" || tasks[0].Assignee != "hold-1" {
		t.Fatalf("mirrors = %+v", tasks)
	}
	info, err := os.Stat(cfg + ".state.json")
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("state file info=%v err=%v", info, err)
	}
	code, out, _ = runSync(t, cfg, "--apply")
	if code != 0 || strings.Contains(out, "\ncreate ") {
		t.Fatalf("second apply code=%d out=%s", code, out)
	}
	if tasks := listFiles(t, bDir); len(tasks) != 1 {
		t.Fatalf("second apply duplicated: %+v", tasks)
	}
}

func TestSyncCommandOwnerEditFlowsAndMirrorDrift(t *testing.T) {
	dir := t.TempDir()
	aDir, bDir := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	seedFiles(t, aDir, "Fix auth")
	cfg := writeSyncConfig(t, filesConfig(aDir, bDir))
	if code, _, _ := runSync(t, cfg, "--apply"); code != 0 {
		t.Fatal("first apply")
	}
	// Owner edit flows.
	aStore, _ := taskstore.Open(taskstore.Config{Adapter: taskstore.AdapterFiles, Files: &taskstore.FilesConfig{Dir: aDir}})
	aTasks := listFiles(t, aDir)
	title := "Fix auth renamed"
	if _, err := aStore.Update(context.Background(), aTasks[0].ID, taskstore.UpdateInput{Title: &title}); err != nil {
		t.Fatal(err)
	}
	if code, out, _ := runSync(t, cfg, "--apply"); code != 0 || !strings.Contains(out, "update") {
		t.Fatalf("owner edit code=%d out=%s", code, out)
	}
	if got := listFiles(t, bDir)[0].Title; got != "Fix auth renamed" {
		t.Fatalf("mirror title = %q", got)
	}
	// Mirror edit is drift, not copied.
	bStore, _ := taskstore.Open(taskstore.Config{Adapter: taskstore.AdapterFiles, Files: &taskstore.FilesConfig{Dir: bDir}})
	bTasks := listFiles(t, bDir)
	mirrorTitle := "mirror only"
	if _, err := bStore.Update(context.Background(), bTasks[0].ID, taskstore.UpdateInput{Title: &mirrorTitle}); err != nil {
		t.Fatal(err)
	}
	code, out, _ := runSync(t, cfg, "--apply")
	if code != 0 || !strings.Contains(out, "drift") {
		t.Fatalf("drift code=%d out=%s", code, out)
	}
	if got := listFiles(t, aDir)[0].Title; got != "Fix auth renamed" {
		t.Fatalf("drift copied back: a=%q", got)
	}
	if got := listFiles(t, bDir)[0].Title; got != "mirror only" {
		t.Fatalf("mirror title changed: %q", got)
	}
}

func TestSyncCommandTwoWayConflictSkipExit3(t *testing.T) {
	dir := t.TempDir()
	aDir, bDir := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	seedFiles(t, aDir, "Task")
	body := "sync:\n  owner: a\n  hold: {b: hold-1}\n  two_way: true\n  conflict: skip\n  fields: [title, description, status]\n  a:\n    adapter: files\n    files: {dir: " + aDir + "}\n  b:\n    adapter: files\n    files: {dir: " + bDir + "}\n"
	cfg := writeSyncConfig(t, body)
	if code, _, _ := runSync(t, cfg, "--apply"); code != 0 {
		t.Fatal("first apply")
	}
	aStore, _ := taskstore.Open(taskstore.Config{Adapter: taskstore.AdapterFiles, Files: &taskstore.FilesConfig{Dir: aDir}})
	bStore, _ := taskstore.Open(taskstore.Config{Adapter: taskstore.AdapterFiles, Files: &taskstore.FilesConfig{Dir: bDir}})
	ta := listFiles(t, aDir)[0]
	tb := listFiles(t, bDir)[0]
	av, bv := "from a", "from b"
	if _, err := aStore.Update(context.Background(), ta.ID, taskstore.UpdateInput{Title: &av}); err != nil {
		t.Fatal(err)
	}
	if _, err := bStore.Update(context.Background(), tb.ID, taskstore.UpdateInput{Title: &bv}); err != nil {
		t.Fatal(err)
	}
	code, out, _ := runSync(t, cfg, "--apply")
	if code != 3 || !strings.Contains(out, "conflict") {
		t.Fatalf("code=%d out=%s", code, out)
	}
	if listFiles(t, aDir)[0].Title != "from a" || listFiles(t, bDir)[0].Title != "from b" {
		t.Fatal("skip conflict overwrote a side")
	}
}

func TestSyncCommandFingerprintMismatchRefused(t *testing.T) {
	dir := t.TempDir()
	aDir, bDir := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	seedFiles(t, aDir, "Task")
	cfg := writeSyncConfig(t, filesConfig(aDir, bDir))
	if code, _, _ := runSync(t, cfg, "--apply"); code != 0 {
		t.Fatal("first apply")
	}
	// Point b at a different directory: fingerprint differs.
	other := filepath.Join(dir, "other")
	cfg2Path := filepath.Join(filepath.Dir(cfg), "sync2.yaml")
	if err := os.WriteFile(cfg2Path, []byte(strings.Replace(filesConfig(aDir, other), "sync:\n", "sync:\n  state: sync.yaml.state.json\n", 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, _, _ := runSync(t, cfg2Path, "--apply"); code != 2 {
		t.Fatalf("code=%d, want 2", code)
	}
	if tasks := listFiles(t, other); len(tasks) != 0 {
		t.Fatalf("mismatch wrote to new store: %+v", tasks)
	}
}

func TestSyncCommandValidation(t *testing.T) {
	dir := t.TempDir()
	aDir, bDir := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	// Unknown key.
	cfg := writeSyncConfig(t, "sync:\n  owner: a\n  hold: {b: hold-1}\n  bogus: 1\n  a: {adapter: files, files: {dir: "+aDir+"}}\n  b: {adapter: files, files: {dir: "+bDir+"}}\n")
	if code, _, _ := runSync(t, cfg); code != 2 {
		t.Fatalf("unknown key code=%d", code)
	}
	// Missing hold for non-owner.
	cfg = writeSyncConfig(t, "sync:\n  owner: a\n  a: {adapter: files, files: {dir: "+aDir+"}}\n  b: {adapter: files, files: {dir: "+bDir+"}}\n")
	if code, _, _ := runSync(t, cfg); code != 2 {
		t.Fatalf("missing hold code=%d", code)
	}
	// Omnigent without explicit project_id.
	cfg = writeSyncConfig(t, "sync:\n  owner: a\n  hold: {b: hold-1}\n  a: {adapter: omnigent, omnigent: {url: http://127.0.0.1:6767}}\n  b: {adapter: files, files: {dir: "+bDir+"}}\n")
	if code, _, _ := runSync(t, cfg); code != 2 {
		t.Fatalf("omnigent code=%d", code)
	}
	// Board without url/name.
	cfg = writeSyncConfig(t, "sync:\n  owner: a\n  hold: {b: hold-1}\n  a: {adapter: board}\n  b: {adapter: files, files: {dir: "+bDir+"}}\n")
	if code, _, _ := runSync(t, cfg); code != 2 {
		t.Fatalf("board code=%d", code)
	}
}

func TestSyncCommandAdoptByTitleSetsHold(t *testing.T) {
	dir := t.TempDir()
	aDir, bDir := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	seedFiles(t, aDir, "Shared task")
	seedFiles(t, bDir, "Shared task")
	body := "sync:\n  owner: a\n  hold: {b: hold-1}\n  adopt_by_title: true\n  fields: [title, description, status]\n  a:\n    adapter: files\n    files: {dir: " + aDir + "}\n  b:\n    adapter: files\n    files: {dir: " + bDir + "}\n"
	cfg := writeSyncConfig(t, body)
	code, out, _ := runSync(t, cfg, "--apply")
	if code != 0 || !strings.Contains(out, "adopt") {
		t.Fatalf("code=%d out=%s", code, out)
	}
	if tasks := listFiles(t, bDir); len(tasks) != 1 || tasks[0].Assignee != "hold-1" {
		t.Fatalf("adopted mirror = %+v", tasks)
	}
}

func TestSyncCommandJSON(t *testing.T) {
	dir := t.TempDir()
	aDir, bDir := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	seedFiles(t, aDir, "Task")
	cfg := writeSyncConfig(t, filesConfig(aDir, bDir))
	code, out, _ := runSync(t, cfg, "--json")
	if code != 0 {
		t.Fatalf("code=%d out=%s", code, out)
	}
	var rep struct {
		Mode      string   `json:"mode"`
		DryRun    bool     `json:"dry_run"`
		NotSynced []string `json:"not_synced"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &rep); err != nil {
		t.Fatalf("json: %v out=%s", err, out)
	}
	if rep.Mode != "DRY RUN" || !rep.DryRun || len(rep.NotSynced) != 5 {
		t.Fatalf("report = %+v", rep)
	}
}

// Each watch cycle must start from the state the previous one saved; reusing
// the startup state would mirror every task again on the second cycle.
func TestSyncCommandWatchDoesNotDuplicate(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for two 10s watch cycles")
	}
	dir := t.TempDir()
	aDir, bDir := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	seedFiles(t, aDir, "Fix auth")
	cfg := writeSyncConfig(t, filesConfig(aDir, bDir))
	ctx, cancel := context.WithTimeout(context.Background(), 13*time.Second)
	defer cancel()
	var out, errBuf bytes.Buffer
	run(ctx, []string{"sync", "--config", cfg, "--apply", "--watch", "--interval", "10s"}, &out, &errBuf)
	if n := strings.Count(out.String(), "mode: APPLY"); n < 2 {
		t.Fatalf("watch ran %d cycles: %s %s", n, out.String(), errBuf.String())
	}
	if tasks := listFiles(t, bDir); len(tasks) != 1 {
		t.Fatalf("watch duplicated mirrors: %+v", tasks)
	}
}

func TestSyncCommandReleaseLabel(t *testing.T) {
	dir := t.TempDir()
	aDir, bDir := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	seedFiles(t, aDir, "Hand me over")
	cfg := writeSyncConfig(t, filesConfig(aDir, bDir)+"  release: {label: factory, claimant: \"lambe@\"}\n")
	apply := func() {
		t.Helper()
		if code, out, errOut := runSync(t, cfg, "--apply"); code != 0 {
			t.Fatalf("code=%d out=%s err=%s", code, out, errOut)
		}
	}
	apply()
	if got := listFiles(t, bDir)[0]; got.Assignee != "hold-1" {
		t.Fatalf("unlabelled mirror is not held: %+v", got)
	}
	open := func(d string) taskstore.TaskStore {
		t.Helper()
		store, err := taskstore.Open(taskstore.Config{Adapter: taskstore.AdapterFiles, Files: &taskstore.FilesConfig{Dir: d}})
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	source := listFiles(t, aDir)[0].ID
	if err := open(aDir).AddLabel(context.Background(), source, "factory"); err != nil {
		t.Fatal(err)
	}
	apply()
	got := listFiles(t, bDir)[0]
	if got.Assignee != "" || !slices.Contains(got.Labels, "factory") {
		t.Fatalf("labelled mirror was not released: %+v", got)
	}
	worker := "lambe@host"
	if _, err := open(bDir).Update(context.Background(), got.ID, taskstore.UpdateInput{Assignee: &worker}); err != nil {
		t.Fatal(err)
	}
	apply()
	if got := listFiles(t, bDir)[0]; got.Assignee != worker {
		t.Fatalf("worker claim changed: %+v", got)
	}
	none := ""
	if _, err := open(bDir).Update(context.Background(), got.ID, taskstore.UpdateInput{Assignee: &none}); err != nil {
		t.Fatal(err)
	}
	if err := open(aDir).RemoveLabel(context.Background(), source, "factory"); err != nil {
		t.Fatal(err)
	}
	apply()
	if got := listFiles(t, bDir)[0]; got.Assignee != "hold-1" || slices.Contains(got.Labels, "factory") {
		t.Fatalf("unlabelled mirror was not held again: %+v", got)
	}
}

// strictStore refuses, as beads does, to close a task held by someone else.
type strictStore struct{ taskstore.TaskStore }

func (s strictStore) Close(ctx context.Context, id string, in taskstore.CloseInput) error {
	t, err := s.Get(ctx, id)
	if err != nil {
		return err
	}
	if t.Assignee != "" && !in.Force {
		return errors.New("not owner: cannot close " + id)
	}
	return s.TaskStore.Close(ctx, id, in)
}

func TestHeldMirrorClose(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name, assignee string
		status         taskstore.Status
		closed         bool
		running        bool
	}{
		{"held", "hq-mirror", taskstore.StatusOpen, true, false},
		{"held, shown as in progress", "hq-mirror", taskstore.StatusInProgress, true, false},
		{"parked by its worker", "lambe@host/repo", taskstore.StatusNeedsHuman, true, false},
		{"worker running", "lambe@host/repo", taskstore.StatusInProgress, false, true},
		{"held by someone else", "sam", taskstore.StatusOpen, false, false},
		{"nobody", "", taskstore.StatusOpen, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			files, err := taskstore.Open(taskstore.Config{Adapter: taskstore.AdapterFiles, Files: &taskstore.FilesConfig{Dir: dir}})
			if err != nil {
				t.Fatal(err)
			}
			task, err := files.Create(ctx, taskstore.CreateInput{Title: "x"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := files.Update(ctx, task.ID, taskstore.UpdateInput{Assignee: &tc.assignee, Status: &tc.status}); err != nil {
				t.Fatal(err)
			}
			err = asMirror(strictStore{files}, taskstore.AdapterBDDolt, "hq-mirror", "lambe@").Close(ctx, task.ID, taskstore.CloseInput{})
			got, getErr := files.Get(ctx, task.ID)
			if getErr != nil {
				t.Fatal(getErr)
			}
			if (got.Status == taskstore.StatusClosed) != tc.closed || (err == nil) != tc.closed || errors.Is(err, errMirrorRunning) != tc.running {
				t.Fatalf("status=%s err=%v", got.Status, err)
			}
		})
	}
}

// A task whose worker runs stays open without failing the run, and closes on a
// later run once the worker has parked it.
func TestSyncCommandClosesMirrorAfterWorkerStops(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	aDir, bDir := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	seedFiles(t, aDir, "Work")
	cfg := writeSyncConfig(t, filesConfig(aDir, bDir)+"  release: {label: factory, claimant: \"lambe@\"}\n")
	open := func(d string) taskstore.TaskStore {
		t.Helper()
		store, err := taskstore.Open(taskstore.Config{Adapter: taskstore.AdapterFiles, Files: &taskstore.FilesConfig{Dir: d}})
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	apply := func() string {
		t.Helper()
		code, out, errOut := runSync(t, cfg, "--apply")
		if code != 0 {
			t.Fatalf("code=%d out=%s err=%s", code, out, errOut)
		}
		return out
	}
	source := listFiles(t, aDir)[0].ID
	if err := open(aDir).AddLabel(ctx, source, "factory"); err != nil {
		t.Fatal(err)
	}
	apply()
	mirror := listFiles(t, bDir)[0].ID
	set := func(status taskstore.Status) {
		t.Helper()
		worker := "lambe@host"
		if _, err := open(bDir).Update(ctx, mirror, taskstore.UpdateInput{Assignee: &worker, Status: &status}); err != nil {
			t.Fatal(err)
		}
	}
	set(taskstore.StatusInProgress)
	if err := open(aDir).Close(ctx, source, taskstore.CloseInput{}); err != nil {
		t.Fatal(err)
	}
	for range 2 { // tried again on every run
		if out := apply(); !strings.Contains(out, "left open while its worker runs") {
			t.Fatalf("skip not reported: %s", out)
		}
	}
	if got := listFiles(t, bDir)[0]; got.Status != taskstore.StatusInProgress || got.Assignee != "lambe@host" {
		t.Fatalf("running task changed: %+v", got)
	}
	set(taskstore.StatusNeedsHuman)
	apply()
	if got := listFiles(t, bDir)[0]; got.Status != taskstore.StatusClosed {
		t.Fatalf("parked mirror not closed: %+v", got)
	}
}

// The board moving to "In progress" must not wake a deferred task, undo a
// parked one, or be tried again on every run. Closing and reopening still pass.
func TestSyncCommandLeavesWorkerStatus(t *testing.T) {
	for _, status := range []taskstore.Status{taskstore.StatusDeferred, taskstore.StatusNeedsHuman} {
		t.Run(string(status), func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			aDir, bDir := filepath.Join(dir, "a"), filepath.Join(dir, "b")
			seedFiles(t, aDir, "Work")
			cfg := writeSyncConfig(t, filesConfig(aDir, bDir)+"  release: {label: factory, claimant: \"lambe@\"}\n")
			open := func(d string) taskstore.TaskStore {
				t.Helper()
				store, err := taskstore.Open(taskstore.Config{Adapter: taskstore.AdapterFiles, Files: &taskstore.FilesConfig{Dir: d}})
				if err != nil {
					t.Fatal(err)
				}
				return store
			}
			sync := func(want taskstore.Status) string {
				t.Helper()
				code, out, errOut := runSync(t, cfg, "--apply")
				if code != 0 {
					t.Fatalf("code=%d out=%s err=%s", code, out, errOut)
				}
				if got := listFiles(t, bDir)[0]; got.Status != want || got.Assignee != "lambe@host" {
					t.Fatalf("mirror %s for %q, want %s\n%s", got.Status, got.Assignee, want, out)
				}
				return out
			}
			source := listFiles(t, aDir)[0].ID
			if err := open(aDir).AddLabel(ctx, source, "factory"); err != nil {
				t.Fatal(err)
			}
			if code, out, errOut := runSync(t, cfg, "--apply"); code != 0 {
				t.Fatalf("code=%d out=%s err=%s", code, out, errOut)
			}
			worker, running, opened := "lambe@host", taskstore.StatusInProgress, taskstore.StatusOpen
			if _, err := open(bDir).Update(ctx, listFiles(t, bDir)[0].ID, taskstore.UpdateInput{Assignee: &worker, Status: &status}); err != nil {
				t.Fatal(err)
			}
			if _, err := open(aDir).Update(ctx, source, taskstore.UpdateInput{Status: &running}); err != nil {
				t.Fatal(err)
			}
			if out := sync(status); !strings.Contains(out, "its worker sets its status") {
				t.Fatalf("not reported: %s", out)
			}
			if out := sync(status); strings.Contains(out, "its worker sets its status") {
				t.Fatalf("tried again: %s", out)
			}
			if err := open(aDir).Close(ctx, source, taskstore.CloseInput{}); err != nil {
				t.Fatal(err)
			}
			sync(taskstore.StatusClosed)
			if _, err := open(aDir).Update(ctx, source, taskstore.UpdateInput{Status: &opened}); err != nil {
				t.Fatal(err)
			}
			sync(taskstore.StatusOpen)
		})
	}
}

func TestOnlyRunning(t *testing.T) {
	running := fmt.Errorf("mirror x: %w", errMirrorRunning)
	other := errors.New("disk full")
	if !onlyRunning(errors.Join(fmt.Errorf("sync update: %w", errors.Join(running)), running, fmt.Errorf("mirror y: %w", errWorkerStatus))) {
		t.Error("running mirrors count as a failure")
	}
	if onlyRunning(errors.Join(running, fmt.Errorf("sync update: %w", errors.Join(running, other)))) {
		t.Error("another failure is hidden")
	}
}

// A refused close is not a status write: the hold check must not hand the task
// to the hold, or the next run would force it closed.
func TestHoldCheckLeavesRefusedCloseAlone(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	files, err := taskstore.Open(taskstore.Config{Adapter: taskstore.AdapterFiles, Files: &taskstore.FilesConfig{Dir: dir}})
	if err != nil {
		t.Fatal(err)
	}
	task, err := files.Create(ctx, taskstore.CreateInput{Title: "x", Assignee: "sam"})
	if err != nil {
		t.Fatal(err)
	}
	refused := []taskstore.SyncAction{{Kind: taskstore.SyncActionUpdate, Target: taskstore.SyncSideB, A: "1", B: task.ID, Fields: []taskstore.SyncField{taskstore.SyncStatus}, Err: errors.New("not owner")}}
	state := taskstore.SyncState{Links: []taskstore.SyncLink{{A: "1", B: task.ID}}}
	if _, err := holdCheck(ctx, files, files, &syncConfig{Owner: "a"}, state, "hq-mirror", refused, true); err != nil {
		t.Fatal(err)
	}
	if got, err := files.Get(ctx, task.ID); err != nil || got.Assignee != "sam" {
		t.Fatalf("assignee=%q err=%v, want sam", got.Assignee, err)
	}
}
