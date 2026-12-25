package taskstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// newTKAuditStore opens a real tk store in a temp dir that already has its own
// .tickets directory, so tk's upward discovery cannot leave the temp dir.
func newTKAuditStore(t *testing.T, dir string) (*TK, string) {
	t.Helper()
	clearTrackerEnv(t)
	requireBinary(t, "tk")
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", home)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	tickets := filepath.Join(dir, ".tickets")
	if err := os.MkdirAll(tickets, 0o700); err != nil {
		t.Fatalf("mkdir .tickets: %v", err)
	}
	store, err := NewTK(Config{Adapter: AdapterTK, Path: dir, Timeout: 30 * time.Second})
	if err != nil {
		t.Fatalf("NewTK: %v", err)
	}
	return store, tickets
}

func writeTKAuditTicket(t *testing.T, tickets, id, status, extra, body string) string {
	t.Helper()
	path := filepath.Join(tickets, id+".md")
	content := fmt.Sprintf("---\nid: %s\nstatus: %s\n%s---\n# Ticket %s\n%s", id, status, extra, id, body)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write ticket: %v", err)
	}
	return path
}

func tkAuditTaskIDs(tasks []Task) []string {
	ids := make([]string, 0, len(tasks))
	for _, task := range tasks {
		ids = append(ids, task.ID)
	}
	slices.Sort(ids)
	return ids
}

func TestE2ETKAuditInexactIDsNeverHitAnotherTicket(t *testing.T) {
	ctx := context.Background()
	closed := StatusClosed
	ops := []struct {
		name string
		run  func(s *TK, id string) error
	}{
		{"Get", func(s *TK, id string) error { _, err := s.Get(ctx, id); return err }},
		{"Comments", func(s *TK, id string) error { _, err := s.Comments(ctx, id); return err }},
		{"Update", func(s *TK, id string) error {
			_, err := s.Update(ctx, id, UpdateInput{Status: &closed})
			return err
		}},
		{"Claim", func(s *TK, id string) error { _, err := s.Claim(ctx, id); return err }},
		{"Close", func(s *TK, id string) error { return s.Close(ctx, id, CloseInput{Reason: "x"}) }},
		{"AddComment", func(s *TK, id string) error { return s.AddComment(ctx, id, "x") }},
		{"AddDependency", func(s *TK, id string) error { return s.AddDependency(ctx, id, "zz-other") }},
		{"AddDependencyTarget", func(s *TK, id string) error { return s.AddDependency(ctx, "zz-other", id) }},
	}
	for _, id := range []string{"", "nw-5c", "*5c46", "../outside"} {
		for _, op := range ops {
			t.Run(fmt.Sprintf("%s_%q", op.name, id), func(t *testing.T) {
				dir := t.TempDir()
				store, tickets := newTKAuditStore(t, dir)
				paths := []string{
					writeTKAuditTicket(t, tickets, "nw-5c46", "open", "deps: []\n", ""),
					writeTKAuditTicket(t, dir, "outside", "open", "deps: []\n", ""),
				}
				if strings.HasPrefix(op.name, "AddDependency") {
					paths = append(paths, writeTKAuditTicket(t, tickets, "zz-other", "open", "deps: []\n", ""))
				}
				var before []string
				for _, p := range paths {
					data, err := os.ReadFile(p)
					if err != nil {
						t.Fatal(err)
					}
					before = append(before, string(data))
				}
				if err := op.run(store, id); !errors.Is(err, ErrNotFound) {
					t.Errorf("err = %v, want ErrNotFound", err)
				}
				for i, p := range paths {
					data, err := os.ReadFile(p)
					if err != nil {
						t.Fatal(err)
					}
					if string(data) != before[i] {
						t.Errorf("%s was modified:\n%s", p, data)
					}
				}
			})
		}
	}
}

func TestE2ETKAuditShowSectionsStayOutOfTask(t *testing.T) {
	ctx := context.Background()
	store, tickets := newTKAuditStore(t, t.TempDir())
	writeTKAuditTicket(t, tickets, "a-main", "open", "deps: [a-dep, a-gone]\nlinks: [a-link]\n", "\nMain body.\n")
	writeTKAuditTicket(t, tickets, "a-dep", "open", "deps: []\nlinks: []\n", "\nDep body.\n")
	writeTKAuditTicket(t, tickets, "a-link", "open", "deps: []\nlinks: [a-main]\n", "")
	writeTKAuditTicket(t, tickets, "a-kid", "open", "deps: []\nparent: a-main\n", "")
	writeTKAuditTicket(t, tickets, "a-user", "open", "deps: []\nlinks: []\n", "\nIntro.\n\n## Linked\n\n- see the wiki\n")
	if err := store.AddComment(ctx, "a-dep", "only note"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}
	for id, want := range map[string]string{
		"a-main": "Main body.",
		"a-dep":  "Dep body.",
		"a-link": "",
		"a-user": "Intro.\n\n## Linked\n\n- see the wiki",
	} {
		task, err := store.Get(ctx, id)
		if err != nil {
			t.Fatalf("Get %s: %v", id, err)
		}
		if task.Description != want {
			t.Errorf("%s description = %q, want %q", id, task.Description, want)
		}
		wantComments := 0
		if id == "a-dep" {
			wantComments = 1
		}
		if len(task.Comments) != wantComments {
			t.Errorf("%s comments = %+v, want %d", id, task.Comments, wantComments)
		}
	}
}

func TestE2ETKAuditCommentsRoundTrip(t *testing.T) {
	ctx := context.Background()
	store, tickets := newTKAuditStore(t, t.TempDir())
	writeTKAuditTicket(t, tickets, "c-1", "open", "deps: []\n", "\nBody.\n")
	writeTKAuditTicket(t, tickets, "c-2", "open", "deps: []\n", "\n## Notes about scope\n\nKeep small.\n")
	bodies := []string{"first para\n\nsecond para", "--dash start", "quote:\n\n## Notes\n\ninner"}
	for _, id := range []string{"c-1", "c-2"} {
		for _, body := range bodies {
			if err := store.AddComment(ctx, id, body); err != nil {
				t.Fatalf("AddComment: %v", err)
			}
		}
	}
	for id, wantDesc := range map[string]string{"c-1": "Body.", "c-2": "## Notes about scope\n\nKeep small."} {
		task, err := store.Get(ctx, id)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if task.Description != wantDesc {
			t.Errorf("%s description = %q, want %q", id, task.Description, wantDesc)
		}
		var got []string
		for _, c := range task.Comments {
			got = append(got, c.Body)
			if c.CreatedAt == nil || c.IssueID != id {
				t.Errorf("%s comment %+v lacks timestamp or issue ID", id, c)
			}
		}
		if !slices.Equal(got, bodies) {
			t.Errorf("%s comments = %q, want %q", id, got, bodies)
		}
	}
}

func TestE2ETKAuditListReturnsAllClosedTickets(t *testing.T) {
	ctx := context.Background()
	store, tickets := newTKAuditStore(t, t.TempDir())
	const n = 120 // tk closed only ever looks at the 100 newest files
	for i := range n {
		writeTKAuditTicket(t, tickets, fmt.Sprintf("d-%03d", i), "closed", "deps: []\n", "")
	}
	if err := os.WriteFile(filepath.Join(tickets, "README.md"), []byte("# not a ticket\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	tasks, err := store.List(ctx, ListQuery{IncludeClosed: true})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(tasks) != n {
		t.Fatalf("List returned %d closed tickets, want %d", len(tasks), n)
	}
}

func TestE2ETKAuditListClosedInDirWithSpace(t *testing.T) {
	ctx := context.Background()
	store, tickets := newTKAuditStore(t, filepath.Join(t.TempDir(), "my repo"))
	writeTKAuditTicket(t, tickets, "s-1", "closed", "deps: []\n", "")
	tasks, err := store.List(ctx, ListQuery{IncludeClosed: true})
	if err != nil || len(tasks) != 1 {
		t.Fatalf("List = %+v, %v; want one ticket", tasks, err)
	}
}

func TestE2ETKAuditEmptyTicketsDirListsNothing(t *testing.T) {
	ctx := context.Background()
	store, _ := newTKAuditStore(t, t.TempDir())
	if tasks, err := store.List(ctx, ListQuery{IncludeClosed: true}); err != nil || len(tasks) != 0 {
		t.Errorf("List = %+v, %v; want empty", tasks, err)
	}
	if tasks, err := store.Ready(ctx, ListQuery{}); err != nil || len(tasks) != 0 {
		t.Errorf("Ready = %+v, %v; want empty", tasks, err)
	}
}

func TestE2ETKAuditCreateRoundTripsOrRejects(t *testing.T) {
	ctx := context.Background()
	accepted := []CreateInput{
		{Title: "-d", Description: "body"},
		{Title: "--tags", Description: "-x"},
		{Title: "-1 is a number", Assignee: "worker"},
		{Title: "at sign", Assignee: "@octocat"},
		{Title: "colon", Assignee: "Team: Core", Labels: []string{"area:cli", "p 1"}},
		{Title: "bracket", Assignee: "[bot] ci", Labels: []string{"@triage"}},
	}
	for _, in := range accepted {
		t.Run("ok_"+in.Title, func(t *testing.T) {
			store, _ := newTKAuditStore(t, t.TempDir())
			task, err := store.Create(ctx, in)
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			if task.Title != in.Title || task.Description != in.Description || task.Assignee != in.Assignee || !slices.Equal(task.Labels, in.Labels) {
				t.Errorf("created %+v, want %+v", task, in)
			}
			if tasks, err := store.List(ctx, ListQuery{}); err != nil || len(tasks) != 1 {
				t.Errorf("List = %+v, %v", tasks, err)
			}
		})
	}
	rejected := map[string]CreateInput{
		"title_newline":      {Title: "one\ntwo"},
		"assignee_injection": {Title: "x", Assignee: "me\nstatus: closed"},
		"type_injection":     {Title: "x", Type: "bug\nstatus: closed"},
		"assignee_comment":   {Title: "x", Assignee: "bob #1"},
		"label_comma":        {Title: "x", Labels: []string{"a,b"}},
		"label_bracket":      {Title: "x", Labels: []string{"a]"}},
	}
	for name, in := range rejected {
		t.Run("reject_"+name, func(t *testing.T) {
			store, tickets := newTKAuditStore(t, t.TempDir())
			if task, err := store.Create(ctx, in); !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("Create = %+v, %v; want ErrInvalidConfig", task, err)
			}
			if entries, _ := os.ReadDir(tickets); len(entries) != 0 {
				t.Errorf("rejected Create wrote %d file(s)", len(entries))
			}
		})
	}
}

func TestE2ETKAuditDependencySubstringIDs(t *testing.T) {
	ctx := context.Background()
	store, tickets := newTKAuditStore(t, t.TempDir())
	writeTKAuditTicket(t, tickets, "e-1", "open", "deps: []\n", "")
	writeTKAuditTicket(t, tickets, "e-12", "open", "deps: []\n", "")
	main := writeTKAuditTicket(t, tickets, "main", "open", "deps: [e-12]\n", "")

	// tk greps for the ID, so it calls e-1 already present because of e-12.
	if err := store.AddDependency(ctx, "main", "e-1"); err == nil {
		deps, _ := store.Dependencies(ctx, "main")
		if !slices.ContainsFunc(deps, func(d DependencyRef) bool { return d.ID == "e-1" }) {
			t.Errorf("AddDependency reported success but deps = %+v", deps)
		}
	}
	// tk's sed would turn e-12 into 2.
	if err := store.RemoveDependency(ctx, "main", "e-1"); !errors.Is(err, ErrNotFound) {
		t.Errorf("RemoveDependency of absent edge = %v, want ErrNotFound", err)
	}
	if err := os.WriteFile(main, []byte("---\nid: main\nstatus: open\ndeps: [e-1, e-12]\n---\n# Main\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := store.RemoveDependency(ctx, "main", "e-1"); err == nil {
		t.Error("RemoveDependency reported success for an edge tk cannot remove safely")
	}
	data, err := os.ReadFile(main)
	if err != nil || !strings.Contains(string(data), "deps: [e-1, e-12]") {
		t.Errorf("deps were corrupted: %s (%v)", data, err)
	}
	if err := store.RemoveDependency(ctx, "main", "e-12"); err != nil {
		t.Errorf("RemoveDependency(e-12): %v", err)
	}
	if deps, err := store.Dependencies(ctx, "main"); err != nil || len(deps) != 1 || deps[0].ID != "e-1" {
		t.Errorf("deps = %+v, %v; want e-1", deps, err)
	}
}

// Another process creating tickets must not make List fail or return a ticket
// without its title.
func TestE2ETKAuditListDuringConcurrentCreates(t *testing.T) {
	ctx := context.Background()
	store, _ := newTKAuditStore(t, t.TempDir())
	var wg sync.WaitGroup
	var mu sync.Mutex
	want := map[string]string{}
	for w := range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 12 {
				title := fmt.Sprintf("w%d-%d", w, i)
				task, err := store.Create(ctx, CreateInput{Title: title})
				if err != nil {
					t.Errorf("Create: %v", err)
					return
				}
				mu.Lock()
				want[task.ID] = title
				mu.Unlock()
			}
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	for running := true; running; {
		select {
		case <-done:
			running = false
		default:
		}
		tasks, err := store.List(ctx, ListQuery{})
		if err != nil {
			t.Errorf("List during creates: %v", err)
			break
		}
		for _, task := range tasks {
			if task.Title == "" {
				t.Errorf("List returned %s without a title", task.ID)
			}
		}
	}
	<-done
	tasks, err := store.List(ctx, ListQuery{})
	if err != nil || len(tasks) != len(want) || len(want) != 36 {
		t.Fatalf("final List = %d tickets, %v; want %d", len(tasks), err, len(want))
	}
	for _, task := range tasks {
		if want[task.ID] != task.Title {
			t.Errorf("%s title = %q, want %q", task.ID, task.Title, want[task.ID])
		}
	}
}

func TestE2ETKAuditMissingToolIsNotErrNotFound(t *testing.T) {
	ctx := context.Background()
	store, tickets := newTKAuditStore(t, t.TempDir())
	writeTKAuditTicket(t, tickets, "m-1", "open", "deps: []\n", "")
	// A PATH with everything tk needs except sed.
	bin := t.TempDir()
	for _, tool := range []string{"env", "bash", "awk", "find", "grep", "head", "basename", "dirname", "mv", "cat"} {
		if err := os.Symlink(requireBinary(t, tool), filepath.Join(bin, tool)); err != nil {
			t.Fatal(err)
		}
	}
	broken, err := NewTK(Config{Adapter: AdapterTK, Path: filepath.Dir(tickets), Binary: store.bin, Env: []string{"PATH=" + bin}})
	if err != nil {
		t.Fatalf("NewTK: %v", err)
	}
	_, err = broken.Claim(ctx, "m-1")
	var aerr *AdapterError
	if errors.Is(err, ErrNotFound) || !errors.As(err, &aerr) {
		t.Fatalf("Claim without sed = %v, want tk_cli AdapterError", err)
	}
}

// tk only stores open, in_progress and closed.
func TestE2ETKAuditUnstorableStatusIsUnsupported(t *testing.T) {
	ctx := context.Background()
	store, tickets := newTKAuditStore(t, t.TempDir())
	path := writeTKAuditTicket(t, tickets, "u-1", "open", "deps: []\n", "")
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, status := range []Status{StatusBlocked, StatusDeferred, StatusNeedsHuman} {
		if _, err := store.Update(ctx, "u-1", UpdateInput{Status: &status}); !errors.Is(err, ErrUnsupported) {
			t.Errorf("Update(%s) = %v, want ErrUnsupported", status, err)
		}
	}
	if after, err := os.ReadFile(path); err != nil || string(after) != string(before) {
		t.Errorf("refused status changed the ticket: %s (%v)", after, err)
	}
	blocked := StatusBlocked
	if _, err := store.Update(ctx, "u-none", UpdateInput{Status: &blocked}); !errors.Is(err, ErrNotFound) {
		t.Errorf("Update of missing ticket = %v, want ErrNotFound", err)
	}
	for _, status := range []Status{StatusInProgress, StatusClosed, StatusOpen} {
		if task, err := store.Update(ctx, "u-1", UpdateInput{Status: &status}); err != nil || task.Status != status {
			t.Errorf("Update(%s) = %+v, %v", status, task, err)
		}
	}
}
