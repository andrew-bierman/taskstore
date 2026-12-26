package taskstore

import (
	"context"
	"errors"
	"net"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func TestBDAuditStoreFailuresAreNotErrNotFound(t *testing.T) {
	base := errors.New("exit status 1")
	for _, msg := range []string{
		`error: failed to open database: database "pd" not found on dolt server at 127.0.0.1:3307`,
		"fresh clone detected: x. the .beads/ directory exists (committed to git) but the database is not found on the configured server.",
		"dolt command not found in path",
	} {
		err := mapBDError(msg, base, 1)
		var aerr *AdapterError
		if errors.Is(err, ErrNotFound) || !errors.As(err, &aerr) || !errors.Is(err, base) {
			t.Errorf("mapBDError(%q) = %v, want a bd_cli AdapterError", msg, err)
		}
	}
	for _, msg := range []string{
		"no issues found matching the provided ids",
		`resolving issue: no issue found matching "x-1"`,
		"issue x-1 not found",
	} {
		if err := mapBDError(msg, base, 1); !errors.Is(err, ErrNotFound) {
			t.Errorf("mapBDError(%q) = %v, want ErrNotFound", msg, err)
		}
	}
}

// A Dolt server without the tracker's database says `database "x" not found`.
// Read as ErrNotFound, that would tell callers every task had been deleted.
func TestE2EBDDoltMissingDatabaseIsNotErrNotFound(t *testing.T) {
	clearTrackerEnv(t)
	requireBinary(t, "bd")
	dolt := requireBinary(t, "dolt")
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("DOLT_ROOT_PATH", home)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	server := exec.Command(dolt, "sql-server", "--host", "127.0.0.1", "--port", strconv.Itoa(port))
	server.Dir = t.TempDir()
	if err := server.Start(); err != nil {
		t.Fatalf("start dolt: %v", err)
	}
	t.Cleanup(func() {
		_ = server.Process.Kill()
		_ = server.Wait()
	})
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			_ = conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("dolt sql-server did not start: %v", err)
		}
	}

	dir := t.TempDir()
	beads := mustMkdirBeads(t, dir)
	mustWriteFile(t, filepath.Join(beads, "metadata.json"),
		`{"database":"dolt","backend":"dolt","dolt_mode":"server","dolt_database":"gone"}`)
	t.Setenv("BEADS_DIR", beads)
	t.Setenv("BEADS_DOLT_SERVER_HOST", "127.0.0.1")
	t.Setenv("BEADS_DOLT_SERVER_PORT", strconv.Itoa(port))
	t.Setenv("BEADS_DOLT_SERVER_USER", "root")
	t.Setenv("BEADS_DOLT_AUTO_START", "0")

	_, err = beadsAuditOpen(t, AdapterBDDolt, dir, "w").Get(context.Background(), "gone-1")
	var aerr *AdapterError
	if errors.Is(err, ErrNotFound) || !errors.As(err, &aerr) {
		t.Fatalf("Get without a database = %v, want a bd_cli AdapterError", err)
	}
}
