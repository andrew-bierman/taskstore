package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/andrew-bierman/taskstore"
)

func buildBundledAdapter(t *testing.T, dir string) string {
	t.Helper()
	bin := filepath.Join(dir, "custom-adapter")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", bin, "./examples/custom-adapter")
	cmd.Dir = filepath.Clean("../..")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build custom adapter: %v\n%s", err, out)
	}
	return bin
}

func TestRunSyncsAndResolvesConflict(t *testing.T) {
	dir := t.TempDir()
	adapter := buildBundledAdapter(t, dir)
	var out bytes.Buffer
	if err := run(context.Background(), &out, options{adapter: adapter, workDir: dir}); err != nil {
		t.Fatalf("run: %v", err)
	}
	stateData, err := os.ReadFile(filepath.Join(dir, "sync-state.json"))
	if err != nil {
		t.Fatalf("read persisted sync state: %v", err)
	}
	var persisted taskstore.SyncState
	if err := json.Unmarshal(stateData, &persisted); err != nil {
		t.Fatalf("parse persisted sync state: %v", err)
	}
	if len(persisted.Links) != 1 || persisted.Links[0].A == "" || persisted.Links[0].B == "" {
		t.Fatalf("persisted state = %+v, want one linked pair", persisted)
	}
	got := out.String()
	for _, want := range []string{
		"TaskStore board-sync",
		"initial mirror",
		"create",
		"propagate local rename",
		"update",
		"resolve conflict (prefer B)",
		"conflict",
		`converged: local="Board conflict title wins" board="Board conflict title wins"`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("output missing %q:\n%s", want, got)
		}
	}
}
