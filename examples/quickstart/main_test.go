package main

import (
	"bytes"
	"context"
	"io"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/andrew-bierman/taskstore"
)

// buildBundledAdapter builds ./examples/custom-adapter from the module root
// into dir and returns the binary path.
func buildBundledAdapter(t *testing.T, dir string) string {
	t.Helper()
	bin := filepath.Join(dir, "custom-adapter")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", bin, "./examples/custom-adapter")
	cmd.Dir = filepath.Clean("../..") // module root, relative to this package
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build custom adapter: %v\n%s", err, out)
	}
	return bin
}

func TestRunWalksTheLifecycle(t *testing.T) {
	dir := t.TempDir()
	adapter := buildBundledAdapter(t, dir)

	var out bytes.Buffer
	if err := run(context.Background(), &out, options{adapter: adapter, workDir: dir}); err != nil {
		t.Fatalf("run: %v\noutput:\n%s", err, out.String())
	}

	ctx := context.Background()
	store, err := openStore(dir, adapter, filepath.Join(dir, "tasks.json"), "verifier")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	closed, err := store.List(ctx, taskstore.ListQuery{Statuses: []taskstore.Status{taskstore.StatusClosed}})
	if err != nil {
		t.Fatalf("list closed: %v", err)
	}
	if len(closed) != 1 {
		t.Fatalf("closed tasks = %d, want 1\noutput:\n%s", len(closed), out.String())
	}
	if closed[0].Title != "Write the quickstart" || closed[0].Status != taskstore.StatusClosed {
		t.Fatalf("closed task = %+v, want the first created task closed", closed[0])
	}

	open, err := store.List(ctx, taskstore.ListQuery{})
	if err != nil {
		t.Fatalf("list open: %v", err)
	}
	if len(open) != 1 || open[0].Title != "Read PROTOCOL.md" {
		t.Fatalf("open tasks = %+v, want only the second created task\noutput:\n%s", open, out.String())
	}

	for _, want := range []string{"capabilities:", "create:", "ready:", "claim:", "close:", "list (including closed):"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output missing %q:\n%s", want, out.String())
		}
	}
}

func TestRunWithoutAdapterRequiresRepositoryRoot(t *testing.T) {
	// go test runs in this package directory, which is not the module root, so
	// run must refuse to build rather than write into the repository.
	err := run(context.Background(), io.Discard, options{})
	if err == nil || !strings.Contains(err.Error(), "repository root") {
		t.Fatalf("run = %v, want a repository-root error", err)
	}
}
