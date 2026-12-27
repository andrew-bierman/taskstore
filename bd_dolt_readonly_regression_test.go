package taskstore

import (
	"context"
	"os"
	"slices"
	"testing"
	"time"
)

// Read-only bd commands must use --readonly even when Config.ReadOnly is false:
// on embedded Dolt the plain command can migrate/backup and rewrite the noms
// manifest and journal, invalidating Revision tokens for reads.
func TestBDDoltReadOnlyInvocationsAlwaysUseReadonlyFlag(t *testing.T) {
	ctx := context.Background()
	logPath := fakeCLIEnv(t, "bd")

	store, err := NewBDDolt(Config{
		Adapter: AdapterBDDolt,
		Path:    t.TempDir(),
		Binary:  os.Args[0],
		Actor:   "reader",
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewBDDolt: %v", err)
	}

	if _, err := store.List(ctx, ListQuery{}); err != nil {
		t.Fatalf("List: %v", err)
	}
	if _, err := store.Ready(ctx, ListQuery{}); err != nil {
		t.Fatalf("Ready: %v", err)
	}
	if _, err := store.Get(ctx, "t-open"); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if _, err := store.Dependencies(ctx, "t-open"); err != nil {
		t.Fatalf("Dependencies: %v", err)
	}
	if _, err := store.Comments(ctx, "t-open"); err != nil {
		t.Fatalf("Comments: %v", err)
	}
	if _, err := store.List(ctx, ListQuery{IncludeClosed: true, IncludeComments: true}); err != nil {
		t.Fatalf("List(IncludeComments): %v", err)
	}

	calls := readFakeCLILog(t, logPath)
	// Dependencies and Comments each show the task first to check its exact ID.
	wantSubcommands := []string{"list", "ready", "show", "show", "dep", "show", "comments", "export"}
	if len(calls) != len(wantSubcommands) {
		t.Fatalf("bd read calls = %v, want %d calls", calls, len(wantSubcommands))
	}
	for i, want := range wantSubcommands {
		argv := calls[i]
		if len(argv) < 2 || argv[0] != "--readonly" {
			t.Fatalf("bd call %d (%v) missing leading --readonly", i, argv)
		}
		if argv[1] != want {
			t.Fatalf("bd call %d subcommand = %q, want %q (argv %v)", i, argv[1], want, argv)
		}
		if slices.Contains(argv[1:], "--readonly") {
			t.Fatalf("bd call %d duplicated --readonly: %v", i, argv)
		}
	}

	// Mutating commands must not be given --readonly.
	if err := store.AddLabel(ctx, "t-open", "audit"); err != nil {
		t.Fatalf("AddLabel: %v", err)
	}
	calls = readFakeCLILog(t, logPath)
	last := calls[len(calls)-1]
	if len(last) == 0 || last[0] != "label" {
		t.Fatalf("AddLabel argv = %v, want label subcommand first", last)
	}
	if slices.Contains(last, "--readonly") {
		t.Fatalf("mutating bd call unexpectedly got --readonly: %v", last)
	}
}

// End-to-end proof that reads on a normal (writable) BDDolt store leave the
// embedded Dolt Revision unchanged.
func TestE2EBDDoltReadsDoNotChangeRevisionWithoutReadOnlyConfig(t *testing.T) {
	clearTrackerEnv(t)
	ctx := context.Background()
	bdBin := requireBinary(t, "bd")
	dir := t.TempDir()
	initTracker(t, dir, bdBin, "--non-interactive", "--prefix", "rdonly")

	store, err := Open(Config{
		Adapter: AdapterBDDolt,
		Path:    dir,
		Actor:   "reader",
		Timeout: 45 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open bd-dolt: %v", err)
	}
	revStore := store.(Revisioner)
	checkUnchanged := func(name string, rev string, call func() error) {
		t.Helper()
		if err := call(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if after := mustRevision(t, ctx, revStore); after != rev {
			t.Fatalf("%s changed Revision: before=%q after=%q", name, rev, after)
		}
	}

	// The first read after bd init used to trigger embedded Dolt's backup and
	// rewrite manifest/journal on a plain command; keep this read first.
	rev := mustRevision(t, ctx, revStore)
	checkUnchanged("Ready", rev, func() error {
		_, err := store.Ready(ctx, ListQuery{})
		return err
	})

	created, err := store.Create(ctx, CreateInput{Title: "Read-only audit task"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := store.AddComment(ctx, created.ID, "audit note"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}

	rev = mustRevision(t, ctx, revStore)
	checkUnchanged("List", rev, func() error {
		_, err := store.List(ctx, ListQuery{IncludeClosed: true})
		return err
	})
	checkUnchanged("Ready", rev, func() error {
		_, err := store.Ready(ctx, ListQuery{})
		return err
	})
	checkUnchanged("Get", rev, func() error {
		_, err := store.Get(ctx, created.ID)
		return err
	})
	checkUnchanged("Dependencies", rev, func() error {
		_, err := store.Dependencies(ctx, created.ID)
		return err
	})
	checkUnchanged("Comments", rev, func() error {
		_, err := store.Comments(ctx, created.ID)
		return err
	})
	checkUnchanged("List(IncludeComments)", rev, func() error {
		_, err := store.List(ctx, ListQuery{IncludeClosed: true, IncludeComments: true})
		return err
	})
}
