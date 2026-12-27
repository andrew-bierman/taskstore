package taskstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// newTKParityStore opens a TK store whose binary is a shell script that logs
// every invocation and answers `show` with a ticket in the given status.
func newTKParityStore(t *testing.T, status string) (*TK, string) {
	t.Helper()
	sh := requireExecAuditShell(t)
	dir := t.TempDir()
	log := filepath.Join(dir, "calls.log")
	bin := filepath.Join(dir, "fake-tk")
	script := "#!" + sh + "\n" +
		"echo \"$*\" >> " + log + "\n" +
		"if [ \"$1\" = show ]; then\n" +
		"printf -- '---\\nid: %s\\nstatus: " + status + "\\n---\\n# T\\n' \"$2\"\n" +
		"fi\n"
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	store, err := NewTK(Config{Adapter: AdapterTK, Path: dir, Binary: bin})
	if err != nil {
		t.Fatal(err)
	}
	return store, log
}

func readTKParityLog(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return string(data)
}

// A flag-like ID used to reach `tk show`, which prints usage and exits 0, and
// surfaced as an opaque parse error. Every beads adapter rejects it up front.
func TestTKRejectsFlagLikeIDBeforeSubprocess(t *testing.T) {
	store, log := newTKParityStore(t, "open")
	ctx := context.Background()
	if _, err := store.Get(ctx, "--help"); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("Get(--help) err = %v, want ErrInvalidConfig", err)
	}
	if err := store.AddComment(ctx, "-x", "hi"); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("AddComment(-x) err = %v, want ErrInvalidConfig", err)
	}
	if got := readTKParityLog(t, log); got != "" {
		t.Errorf("flag-like ID reached tk: %q", got)
	}
}

// Closing a closed ticket is a no-op on br and bd; on tk it used to append a
// new "Close reason" note on every repeat.
func TestTKCloseAlreadyClosedIsNoOp(t *testing.T) {
	store, log := newTKParityStore(t, "closed")
	if err := store.Close(context.Background(), "t-1", CloseInput{Reason: "dup"}); err != nil {
		t.Fatalf("Close of a closed ticket: %v", err)
	}
	got := readTKParityLog(t, log)
	if strings.Contains(got, "add-note") || strings.Contains(got, "close t-1") {
		t.Errorf("closed ticket was written to again:\n%s", got)
	}
}

func TestTKCloseOpenTicketStillCloses(t *testing.T) {
	store, log := newTKParityStore(t, "open")
	if err := store.Close(context.Background(), "t-1", CloseInput{Reason: "done"}); err != nil {
		t.Fatal(err)
	}
	got := readTKParityLog(t, log)
	if !strings.Contains(got, "add-note t-1 Close reason: done") || !strings.Contains(got, "close t-1") {
		t.Errorf("open ticket was not closed:\n%s", got)
	}
}
