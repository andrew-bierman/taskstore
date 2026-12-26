package taskstore

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Malformed or unreadable .beads/metadata.json used to be treated as an empty
// config, so Revision fell back to defaults and fingerprinted a local store
// that may not be the one the tracker actually uses.
func TestRevisionRejectsMalformedBeadsMetadata(t *testing.T) {
	clearTrackerEnv(t)
	ctx := context.Background()

	t.Run("bd_dolt_does_not_fingerprint_local_manifest", func(t *testing.T) {
		dir := anchoredTempDir(t)
		beadsDir := mustMkdirBeads(t, dir)
		nomsDir := mustMkdirAll(t, filepath.Join(beadsDir, "embeddeddolt", "proj", ".dolt", "noms"))
		mustWriteFile(t, filepath.Join(nomsDir, "manifest"), "5:__DOLT__:rootA")

		// Truncated JSON: parse fails, so the configured backend is unknown.
		mustWriteFile(t, filepath.Join(beadsDir, "metadata.json"), `{"dolt_mode":"embedded","dolt_database":"proj"`)

		store, err := NewBDDolt(Config{Adapter: AdapterBDDolt, Path: dir, Binary: os.Args[0]})
		if err != nil {
			t.Fatalf("NewBDDolt: %v", err)
		}
		if _, err := store.Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("Revision with malformed metadata = %v, want ErrUnsupported", err)
		}
	})

	t.Run("br_sqlite_does_not_fingerprint_local_db", func(t *testing.T) {
		dir := anchoredTempDir(t)
		beadsDir := mustMkdirBeads(t, dir)
		header := make([]byte, 128)
		copy(header, "SQLite format 3\x00")
		if err := os.WriteFile(filepath.Join(beadsDir, "beads.db"), header, 0o600); err != nil {
			t.Fatalf("write beads.db: %v", err)
		}
		mustWriteFile(t, filepath.Join(beadsDir, "metadata.json"), `{"database":"beads.db",`)

		store, err := NewBRSQLite(Config{Adapter: AdapterBRSQLite, Path: dir, Binary: os.Args[0]})
		if err != nil {
			t.Fatalf("NewBRSQLite: %v", err)
		}
		if _, err := store.Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("Revision with malformed metadata = %v, want ErrUnsupported", err)
		}
	})
}

// A Dolt manifest larger than maxDoltManifestBytes used to be silently
// truncated, so changes past the cap did not advance the revision token.
func TestRevisionRejectsOversizedDoltManifest(t *testing.T) {
	clearTrackerEnv(t)
	ctx := context.Background()

	dir := anchoredTempDir(t)
	beadsDir := mustMkdirBeads(t, dir)
	nomsDir := mustMkdirAll(t, filepath.Join(beadsDir, "embeddeddolt", "proj", ".dolt", "noms"))
	mustWriteFile(t, filepath.Join(beadsDir, "metadata.json"), `{"dolt_mode":"embedded","dolt_database":"proj"}`)

	manifestPath := filepath.Join(nomsDir, "manifest")
	payload := bytes.Repeat([]byte("a"), maxDoltManifestBytes+1)
	if err := os.WriteFile(manifestPath, payload, 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	store, err := NewBDDolt(Config{Adapter: AdapterBDDolt, Path: dir, Binary: os.Args[0]})
	if err != nil {
		t.Fatalf("NewBDDolt: %v", err)
	}
	if _, err := store.Revision(ctx); err == nil {
		t.Fatal("Revision accepted an oversized manifest by silently hashing a prefix")
	}
}

// The redirect boundary check compared lexical paths only, so a redirect
// target that was a symlink inside the repository could point Revision at an
// unrelated store outside the searched directories.
func TestBeadsRedirectCannotEscapeBoundaryThroughSymlink(t *testing.T) {
	clearTrackerEnv(t)
	ctx := context.Background()

	root := t.TempDir()
	outsideBeads := mustMkdirAll(t, filepath.Join(root, "outside", ".beads"))
	header := make([]byte, 128)
	copy(header, "SQLite format 3\x00")
	if err := os.WriteFile(filepath.Join(outsideBeads, "beads.db"), header, 0o600); err != nil {
		t.Fatalf("write outside beads.db: %v", err)
	}

	repo := mustMkdirAll(t, filepath.Join(root, "repo"))
	mustMkdirAll(t, filepath.Join(repo, ".git"))
	beadsDir := mustMkdirBeads(t, repo)
	if err := os.Symlink(outsideBeads, filepath.Join(repo, "escaped")); err != nil {
		t.Fatalf("symlink escaped: %v", err)
	}
	mustWriteFile(t, filepath.Join(beadsDir, "redirect"), "escaped\n")
	nested := mustMkdirAll(t, filepath.Join(repo, "services"))

	got, ok := findBeadsDir(nested, 0)
	if !ok || got != beadsDir {
		t.Fatalf("findBeadsDir = (%q, %v), want rejected redirect keeping %q", got, ok, beadsDir)
	}

	store, err := NewBRSQLite(Config{Adapter: AdapterBRSQLite, Path: nested, Binary: os.Args[0]})
	if err != nil {
		t.Fatalf("NewBRSQLite: %v", err)
	}
	if _, err := store.Revision(ctx); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("Revision through out-of-bound symlink redirect = %v, want ErrUnsupported", err)
	}
}

// An oversized redirect used to be truncated; if the first maxBeadsRedirectBytes
// were whitespace, Revision treated it as no redirect and fingerprinted a local
// stale database instead of refusing the unresolvable redirect.
func TestBeadsRedirectRejectsOversizedTarget(t *testing.T) {
	clearTrackerEnv(t)
	ctx := context.Background()

	dir := anchoredTempDir(t)
	beadsDir := mustMkdirBeads(t, dir)
	header := make([]byte, 128)
	copy(header, "SQLite format 3\x00")
	if err := os.WriteFile(filepath.Join(beadsDir, "beads.db"), header, 0o600); err != nil {
		t.Fatalf("write stale beads.db: %v", err)
	}
	redirect := strings.Repeat(" ", maxBeadsRedirectBytes) + filepath.Join(dir, "outside", ".beads") + "\n"
	mustWriteFile(t, filepath.Join(beadsDir, "redirect"), redirect)

	store, err := NewBRSQLite(Config{Adapter: AdapterBRSQLite, Path: dir, Binary: os.Args[0]})
	if err != nil {
		t.Fatalf("NewBRSQLite: %v", err)
	}
	if _, err := store.Revision(ctx); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("Revision with oversized redirect = %v, want ErrUnsupported", err)
	}
}

// If .git cannot be inspected because the directory is unreadable, the walk
// must treat that directory as a boundary rather than continuing upward and
// fingerprinting an ancestor store.
func TestBeadsWalkStopsAtUnreadableRepositoryBoundary(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission test cannot run as root")
	}
	clearTrackerEnv(t)

	root := t.TempDir()
	outer := mustMkdirAll(t, filepath.Join(root, "outer"))
	mustMkdirBeads(t, outer)
	repo := mustMkdirAll(t, filepath.Join(outer, "repo"))
	mustMkdirAll(t, filepath.Join(repo, ".git"))

	if err := os.Chmod(repo, 0); err != nil {
		t.Fatalf("chmod repo: %v", err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(repo, 0o700)
	})

	if got, ok := findBeadsDir(repo, 0); ok {
		t.Fatalf("findBeadsDir = (%q, true), want no ancestor store past an unreadable repository root", got)
	}
}
