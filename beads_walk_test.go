package taskstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// clearBeadsWalkEnv blanks every tracker environment variable the revision
// resolvers read so these tests never depend on the ambient environment.
func clearBeadsWalkEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"BEADS_DIR",
		"BEADS_DB",
		"BEADS_DOLT_SERVER_HOST",
		"BEADS_DOLT_SHARED_SERVER",
		"BEADS_DOLT_DATA_DIR",
		"BEADS_DOLT_SERVER_DATABASE",
		"TICKETS_DIR",
	} {
		t.Setenv(key, "")
	}
}

func mustMkdirAll(t *testing.T, dir string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	return dir
}

// anchoredTempDir returns a temp dir that counts as a repository root, so the
// .beads lookup cannot reach a store above the temp root.
func anchoredTempDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	mustMkdirAll(t, filepath.Join(dir, ".git"))
	return dir
}

func mustMkdirBeads(t *testing.T, dir string) string {
	t.Helper()
	return mustMkdirAll(t, filepath.Join(dir, ".beads"))
}

func mustWriteFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// skipIfAmbientGitAbove skips a test that relies on "no .git anywhere above
// the temp tree" when the temporary directory itself lives inside a git
// checkout, which would legitimately anchor the default search.
func skipIfAmbientGitAbove(t *testing.T, dir string) {
	t.Helper()
	cur := filepath.Dir(dir)
	for {
		if hasGitEntry(cur) {
			t.Skipf("ambient .git at %s anchors the default search; temp tree cannot model an unanchored walk", cur)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return
		}
		cur = parent
	}
}

func TestFindBeadsDirDefaultAnchorsToRepository(t *testing.T) {
	clearBeadsWalkEnv(t)

	t.Run("resolves_beads_at_repository_root_from_nested_path", func(t *testing.T) {
		root := t.TempDir()
		repo := mustMkdirAll(t, filepath.Join(root, "repo"))
		mustMkdirAll(t, filepath.Join(repo, ".git"))
		want := mustMkdirBeads(t, repo)
		nested := mustMkdirAll(t, filepath.Join(repo, "services", "api"))

		got, ok := findBeadsDir(nested, 0)
		if !ok {
			t.Fatalf("findBeadsDir(%q, 0) = (_, false), want %q", nested, want)
		}
		if got != want {
			t.Fatalf("findBeadsDir(%q, 0) = %q, want %q", nested, got, want)
		}
	})

	t.Run("resolves_beads_between_path_and_repository_root", func(t *testing.T) {
		root := t.TempDir()
		repo := mustMkdirAll(t, filepath.Join(root, "repo"))
		mustMkdirAll(t, filepath.Join(repo, ".git"))
		mid := mustMkdirAll(t, filepath.Join(repo, "services"))
		want := mustMkdirBeads(t, mid)
		nested := mustMkdirAll(t, filepath.Join(mid, "api", "internal"))

		got, ok := findBeadsDir(nested, 0)
		if !ok {
			t.Fatalf("findBeadsDir(%q, 0) = (_, false), want %q", nested, want)
		}
		if got != want {
			t.Fatalf("findBeadsDir(%q, 0) = %q, want %q", nested, got, want)
		}
	})

	t.Run("ignores_beads_above_repository_root", func(t *testing.T) {
		root := t.TempDir()
		outer := mustMkdirAll(t, filepath.Join(root, "outer"))
		mustMkdirBeads(t, outer)
		repo := mustMkdirAll(t, filepath.Join(outer, "repo"))
		mustMkdirAll(t, filepath.Join(repo, ".git"))
		nested := mustMkdirAll(t, filepath.Join(repo, "services", "api"))

		if got, ok := findBeadsDir(nested, 0); ok {
			t.Fatalf("findBeadsDir(%q, 0) = (%q, true), want no store above the repository boundary", nested, got)
		}
	})
}

func TestFindBeadsDirGitFileActsAsBoundary(t *testing.T) {
	clearBeadsWalkEnv(t)

	t.Run("resolves_beads_at_worktree_root", func(t *testing.T) {
		root := t.TempDir()
		outer := mustMkdirAll(t, filepath.Join(root, "outer"))
		repo := mustMkdirAll(t, filepath.Join(outer, "repo"))
		// A linked git worktree stores a .git FILE, not a directory.
		mustWriteFile(t, filepath.Join(repo, ".git"), "gitdir: "+filepath.Join(root, "main-repo", ".git", "worktrees", "repo")+"\n")
		want := mustMkdirBeads(t, repo)
		nested := mustMkdirAll(t, filepath.Join(repo, "services", "api"))

		got, ok := findBeadsDir(nested, 0)
		if !ok {
			t.Fatalf("findBeadsDir(%q, 0) = (_, false), want %q", nested, want)
		}
		if got != want {
			t.Fatalf("findBeadsDir(%q, 0) = %q, want %q", nested, got, want)
		}
	})

	t.Run("ignores_beads_above_worktree_root", func(t *testing.T) {
		root := t.TempDir()
		outer := mustMkdirAll(t, filepath.Join(root, "outer"))
		mustMkdirBeads(t, outer)
		repo := mustMkdirAll(t, filepath.Join(outer, "repo"))
		mustWriteFile(t, filepath.Join(repo, ".git"), "gitdir: /elsewhere/.git/worktrees/repo\n")
		nested := mustMkdirAll(t, filepath.Join(repo, "services"))

		if got, ok := findBeadsDir(nested, 0); ok {
			t.Fatalf("findBeadsDir(%q, 0) = (%q, true), want no store above the .git file boundary", nested, got)
		}
	})
}

// TestFindBeadsDirDefaultIgnoresAncestorStoreWithoutRepositoryBoundary covers
// the failure that an unbounded ancestor walk causes on machines where an
// ancestor directory (a shared home directory, a mounted volume) holds its own
// .beads store: with no .git anywhere above the start directory, the default
// must not fingerprint that unrelated store.
func TestFindBeadsDirDefaultIgnoresAncestorStoreWithoutRepositoryBoundary(t *testing.T) {
	clearBeadsWalkEnv(t)

	root := t.TempDir()
	skipIfAmbientGitAbove(t, root)
	ancestor := mustMkdirAll(t, filepath.Join(root, "shared-home"))
	want := mustMkdirBeads(t, ancestor)
	nested := mustMkdirAll(t, filepath.Join(ancestor, "workspace", "service", "pkg"))

	if got, ok := findBeadsDir(nested, 0); ok {
		t.Fatalf("findBeadsDir(%q, 0) = (%q, true), want no ancestor store without a repository boundary", nested, got)
	}

	got, ok := findBeadsDir(nested, -1)
	if !ok {
		t.Fatalf("findBeadsDir(%q, -1) = (_, false), want unbounded walk to find %q", nested, want)
	}
	if got != want {
		t.Fatalf("findBeadsDir(%q, -1) = %q, want %q", nested, got, want)
	}
}

func TestFindBeadsDirUnboundedWalkFindsAncestorStore(t *testing.T) {
	clearBeadsWalkEnv(t)

	root := t.TempDir()
	outer := mustMkdirAll(t, filepath.Join(root, "outer"))
	want := mustMkdirBeads(t, outer)
	repo := mustMkdirAll(t, filepath.Join(outer, "repo"))
	mustMkdirAll(t, filepath.Join(repo, ".git"))
	nested := mustMkdirAll(t, filepath.Join(repo, "services", "api"))

	got, ok := findBeadsDir(nested, -1)
	if !ok {
		t.Fatalf("findBeadsDir(%q, -1) = (_, false), want unbounded walk to find %q", nested, want)
	}
	if got != want {
		t.Fatalf("findBeadsDir(%q, -1) = %q, want %q", nested, got, want)
	}
}

func TestFindBeadsDirMaxParentWalkStopsAfterParentCount(t *testing.T) {
	clearBeadsWalkEnv(t)

	root := t.TempDir()
	skipIfAmbientGitAbove(t, root)
	// start is four parents below root: root/a/b/c/start.
	start := mustMkdirAll(t, filepath.Join(root, "a", "b", "c", "start"))
	twoParentsUp := filepath.Join(root, "a", "b")
	fourParentsUp := root

	mustMkdirBeads(t, twoParentsUp)
	got, ok := findBeadsDir(start, 2)
	if !ok {
		t.Fatalf("findBeadsDir(%q, 2) = (_, false), want %q", start, filepath.Join(twoParentsUp, ".beads"))
	}
	if want := filepath.Join(twoParentsUp, ".beads"); got != want {
		t.Fatalf("findBeadsDir(%q, 2) = %q, want %q", start, got, want)
	}

	// A .beads four parents up is out of reach for a two-parent budget.
	if err := os.RemoveAll(filepath.Join(twoParentsUp, ".beads")); err != nil {
		t.Fatalf("remove .beads: %v", err)
	}
	mustMkdirBeads(t, fourParentsUp)
	if got, ok := findBeadsDir(start, 2); ok {
		t.Fatalf("findBeadsDir(%q, 2) = (%q, true), want the walk to stop after two parents", start, got)
	}
	got, ok = findBeadsDir(start, 4)
	if !ok {
		t.Fatalf("findBeadsDir(%q, 4) = (_, false), want %q", start, filepath.Join(fourParentsUp, ".beads"))
	}
	if want := filepath.Join(fourParentsUp, ".beads"); got != want {
		t.Fatalf("findBeadsDir(%q, 4) = %q, want %q", start, got, want)
	}

	// A positive budget still stops after checking a directory holding .git.
	boundary := mustMkdirAll(t, filepath.Join(root, "a"))
	mustMkdirAll(t, filepath.Join(boundary, ".git"))
	if got, ok := findBeadsDir(start, 10); ok {
		t.Fatalf("findBeadsDir(%q, 10) = (%q, true), want the .git boundary to stop the walk", start, got)
	}
}

func TestFollowBeadsRedirectStaysInsideBoundedSearch(t *testing.T) {
	clearBeadsWalkEnv(t)

	t.Run("follows_redirect_inside_boundary", func(t *testing.T) {
		root := t.TempDir()
		repo := mustMkdirAll(t, filepath.Join(root, "repo"))
		mustMkdirAll(t, filepath.Join(repo, ".git"))
		beadsDir := mustMkdirBeads(t, repo)
		want := mustMkdirAll(t, filepath.Join(repo, "shared", ".beads"))
		mustWriteFile(t, filepath.Join(beadsDir, "redirect"), "shared/.beads\n")
		nested := mustMkdirAll(t, filepath.Join(repo, "services"))

		got, ok := findBeadsDir(nested, 0)
		if !ok || got != want {
			t.Fatalf("findBeadsDir(%q, 0) = (%q, %v), want %q", nested, got, ok, want)
		}
	})

	t.Run("rejects_redirect_above_boundary", func(t *testing.T) {
		root := t.TempDir()
		outer := mustMkdirAll(t, filepath.Join(root, "outer"))
		mustMkdirAll(t, filepath.Join(outer, "shared", ".beads"))
		repo := mustMkdirAll(t, filepath.Join(outer, "repo"))
		mustMkdirAll(t, filepath.Join(repo, ".git"))
		beadsDir := mustMkdirBeads(t, repo)
		mustWriteFile(t, filepath.Join(beadsDir, "redirect"), "../shared/.beads\n")
		nested := mustMkdirAll(t, filepath.Join(repo, "services"))

		got, ok := findBeadsDir(nested, 0)
		if !ok {
			t.Fatalf("findBeadsDir(%q, 0) = (_, false), want the in-repository .beads directory", nested)
		}
		if got != beadsDir {
			t.Fatalf("findBeadsDir(%q, 0) = %q, want the redirect rejected and %q kept", nested, got, beadsDir)
		}
	})

	t.Run("unbounded_walk_follows_redirect_above_start", func(t *testing.T) {
		root := t.TempDir()
		outer := mustMkdirAll(t, filepath.Join(root, "outer"))
		want := mustMkdirAll(t, filepath.Join(outer, "shared", ".beads"))
		repo := mustMkdirAll(t, filepath.Join(outer, "repo"))
		mustMkdirAll(t, filepath.Join(repo, ".git"))
		beadsDir := mustMkdirBeads(t, repo)
		mustWriteFile(t, filepath.Join(beadsDir, "redirect"), "../shared/.beads\n")
		nested := mustMkdirAll(t, filepath.Join(repo, "services"))

		got, ok := findBeadsDir(nested, -1)
		if !ok || got != want {
			t.Fatalf("findBeadsDir(%q, -1) = (%q, %v), want %q", nested, got, ok, want)
		}
	})
}

// TestBRSQLiteRevisionIgnoresStoreOutsideRepository reproduces, without
// depending on this machine, the failure an unbounded .beads walk causes: a
// Revisioner configured for one directory must not fingerprint a store that
// lives in an ancestor directory outside its repository.
func TestBRSQLiteRevisionIgnoresStoreOutsideRepository(t *testing.T) {
	clearBeadsWalkEnv(t)
	ctx := context.Background()

	newAncestorStore := func(t *testing.T, dir string) string {
		t.Helper()
		beadsDir := mustMkdirBeads(t, dir)
		header := make([]byte, 128)
		copy(header, "SQLite format 3\x00")
		if err := os.WriteFile(filepath.Join(beadsDir, "beads.db"), header, 0o600); err != nil {
			t.Fatalf("write beads.db: %v", err)
		}
		return beadsDir
	}

	t.Run("no_repository_boundary_ignores_ancestor_store", func(t *testing.T) {
		root := t.TempDir()
		skipIfAmbientGitAbove(t, root)
		ancestor := mustMkdirAll(t, filepath.Join(root, "shared-home"))
		newAncestorStore(t, ancestor)
		start := mustMkdirAll(t, filepath.Join(ancestor, "workspace", "service"))

		store := &BRSQLite{dir: start, env: envPolicy{}}
		if _, err := store.Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("Revision() err = %v, want ErrUnsupported for a store outside the configured directory", err)
		}

		paths, ok := resolveBRRevisionPathsWithEnv(start, envPolicy{}, -1)
		if !ok {
			t.Fatalf("resolveBRRevisionPathsWithEnv(%q, env, -1) = (_, false), want the ancestor store", start)
		}
		if want := filepath.Join(ancestor, ".beads", "beads.db"); paths.dbPath != want {
			t.Fatalf("unbounded dbPath = %q, want %q", paths.dbPath, want)
		}
	})

	t.Run("repository_boundary_ignores_store_above_root", func(t *testing.T) {
		root := t.TempDir()
		outer := mustMkdirAll(t, filepath.Join(root, "outer"))
		newAncestorStore(t, outer)
		repo := mustMkdirAll(t, filepath.Join(outer, "repo"))
		mustMkdirAll(t, filepath.Join(repo, ".git"))
		start := mustMkdirAll(t, filepath.Join(repo, "services", "api"))

		store := &BRSQLite{dir: start, env: envPolicy{}}
		if _, err := store.Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("Revision() err = %v, want ErrUnsupported for a store above the repository root", err)
		}
	})

	t.Run("repository_root_store_still_fingerprints", func(t *testing.T) {
		root := t.TempDir()
		repo := mustMkdirAll(t, filepath.Join(root, "repo"))
		mustMkdirAll(t, filepath.Join(repo, ".git"))
		newAncestorStore(t, repo)
		start := mustMkdirAll(t, filepath.Join(repo, "services", "api"))

		store := &BRSQLite{dir: start, env: envPolicy{}}
		rev, err := store.Revision(ctx)
		if err != nil {
			t.Fatalf("Revision(): %v", err)
		}
		if !strings.HasPrefix(rev, "br:v1:") {
			t.Fatalf("Revision() = %q, want a br:v1: token", rev)
		}
	})
}

func TestConfigMaxParentWalkYAMLAndJSON(t *testing.T) {
	dir := t.TempDir()

	yamlPath := filepath.Join(dir, "taskstore.yaml")
	mustWriteFile(t, yamlPath, "task_store:\n  path: "+dir+"\n  max_parent_walk: -1\n")
	cfg, err := LoadConfig(yamlPath)
	if err != nil {
		t.Fatalf("LoadConfig(yaml): %v", err)
	}
	if cfg.MaxParentWalk != -1 {
		t.Fatalf("yaml MaxParentWalk = %d, want -1", cfg.MaxParentWalk)
	}

	jsonPath := filepath.Join(dir, "taskstore.json")
	mustWriteFile(t, jsonPath, `{"task_store":{"path":"`+dir+`","max_parent_walk":3}}`)
	cfg, err = LoadConfig(jsonPath)
	if err != nil {
		t.Fatalf("LoadConfig(json): %v", err)
	}
	if cfg.MaxParentWalk != 3 {
		t.Fatalf("json MaxParentWalk = %d, want 3", cfg.MaxParentWalk)
	}

	if got := ResolveConfig(Config{}).MaxParentWalk; got != 0 {
		t.Fatalf("zero-value MaxParentWalk = %d, want the repository-anchored default 0", got)
	}
}

// TestNewBRSQLiteHonorsConfigMaxParentWalk proves Config.MaxParentWalk reaches
// a real adapter built by NewBRSQLite, not just the internal resolver. Revision
// reads files directly and never spawns a subprocess, so these trees need no
// tracker binary.
func TestNewBRSQLiteHonorsConfigMaxParentWalk(t *testing.T) {
	clearBeadsWalkEnv(t)
	ctx := context.Background()

	newStore := func(t *testing.T, path string, maxParentWalk int) *BRSQLite {
		t.Helper()
		store, err := NewBRSQLite(Config{
			Path:          path,
			Binary:        os.Args[0],
			MaxParentWalk: maxParentWalk,
		})
		if err != nil {
			t.Fatalf("NewBRSQLite(MaxParentWalk=%d): %v", maxParentWalk, err)
		}
		return store
	}

	writeBeadsDB := func(t *testing.T, dir string) {
		t.Helper()
		beadsDir := mustMkdirBeads(t, dir)
		header := make([]byte, 128)
		copy(header, "SQLite format 3\x00")
		if err := os.WriteFile(filepath.Join(beadsDir, "beads.db"), header, 0o600); err != nil {
			t.Fatalf("write beads.db: %v", err)
		}
	}

	t.Run("default_ignores_ancestor_store_and_unbounded_reaches_it", func(t *testing.T) {
		root := t.TempDir()
		skipIfAmbientGitAbove(t, root)
		ancestor := mustMkdirAll(t, filepath.Join(root, "shared-home"))
		writeBeadsDB(t, ancestor)
		start := mustMkdirAll(t, filepath.Join(ancestor, "workspace", "service"))

		if _, err := newStore(t, start, 0).Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("default Revision() err = %v, want ErrUnsupported for an ancestor store", err)
		}
		rev, err := newStore(t, start, -1).Revision(ctx)
		if err != nil {
			t.Fatalf("MaxParentWalk=-1 Revision(): %v", err)
		}
		if !strings.HasPrefix(rev, "br:v1:") {
			t.Fatalf("MaxParentWalk=-1 Revision() = %q, want a br:v1: token", rev)
		}
	})

	t.Run("positive_cap_bounds_the_walk", func(t *testing.T) {
		root := t.TempDir()
		skipIfAmbientGitAbove(t, root)
		// The store sits two parents above start.
		twoParentsUp := mustMkdirAll(t, filepath.Join(root, "a", "b"))
		writeBeadsDB(t, twoParentsUp)
		start := mustMkdirAll(t, filepath.Join(twoParentsUp, "c", "start"))

		if _, err := newStore(t, start, 1).Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("MaxParentWalk=1 Revision() err = %v, want ErrUnsupported beyond one parent", err)
		}
		rev, err := newStore(t, start, 2).Revision(ctx)
		if err != nil {
			t.Fatalf("MaxParentWalk=2 Revision(): %v", err)
		}
		if !strings.HasPrefix(rev, "br:v1:") {
			t.Fatalf("MaxParentWalk=2 Revision() = %q, want a br:v1: token", rev)
		}
	})
}

// TestNewBDDoltHonorsConfigMaxParentWalk proves the same knob reaches the
// bd-dolt adapter, which resolves .beads through its own manifest path.
func TestNewBDDoltHonorsConfigMaxParentWalk(t *testing.T) {
	clearBeadsWalkEnv(t)
	ctx := context.Background()

	newStore := func(t *testing.T, path string, maxParentWalk int) *BDDolt {
		t.Helper()
		store, err := NewBDDolt(Config{
			Path:          path,
			Binary:        os.Args[0],
			MaxParentWalk: maxParentWalk,
		})
		if err != nil {
			t.Fatalf("NewBDDolt(MaxParentWalk=%d): %v", maxParentWalk, err)
		}
		return store
	}

	writeDoltManifest := func(t *testing.T, dir string) {
		t.Helper()
		beadsDir := mustMkdirBeads(t, dir)
		nomsDir := mustMkdirAll(t, filepath.Join(beadsDir, "embeddeddolt", ".dolt", "noms"))
		mustWriteFile(t, filepath.Join(nomsDir, "manifest"), "manifest-bytes")
	}

	t.Run("default_ignores_ancestor_store_and_unbounded_reaches_it", func(t *testing.T) {
		root := t.TempDir()
		skipIfAmbientGitAbove(t, root)
		ancestor := mustMkdirAll(t, filepath.Join(root, "shared-home"))
		writeDoltManifest(t, ancestor)
		start := mustMkdirAll(t, filepath.Join(ancestor, "workspace", "service"))

		if _, err := newStore(t, start, 0).Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("default Revision() err = %v, want ErrUnsupported for an ancestor store", err)
		}
		rev, err := newStore(t, start, -1).Revision(ctx)
		if err != nil {
			t.Fatalf("MaxParentWalk=-1 Revision(): %v", err)
		}
		if !strings.HasPrefix(rev, "bd:v1:") {
			t.Fatalf("MaxParentWalk=-1 Revision() = %q, want a bd:v1: token", rev)
		}
	})

	t.Run("positive_cap_bounds_the_walk", func(t *testing.T) {
		root := t.TempDir()
		skipIfAmbientGitAbove(t, root)
		twoParentsUp := mustMkdirAll(t, filepath.Join(root, "a", "b"))
		writeDoltManifest(t, twoParentsUp)
		start := mustMkdirAll(t, filepath.Join(twoParentsUp, "c", "start"))

		if _, err := newStore(t, start, 1).Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("MaxParentWalk=1 Revision() err = %v, want ErrUnsupported beyond one parent", err)
		}
		rev, err := newStore(t, start, 2).Revision(ctx)
		if err != nil {
			t.Fatalf("MaxParentWalk=2 Revision(): %v", err)
		}
		if !strings.HasPrefix(rev, "bd:v1:") {
			t.Fatalf("MaxParentWalk=2 Revision() = %q, want a bd:v1: token", rev)
		}
	})
}
