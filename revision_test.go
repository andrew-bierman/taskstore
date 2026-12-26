package taskstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func clearTrackerEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"BEADS_DB",
		"BEADS_DIR",
		"BEADS_DOLT_SERVER_HOST",
		"BEADS_DOLT_SHARED_SERVER",
		"BEADS_DOLT_DATA_DIR",
		"BEADS_DOLT_SERVER_DATABASE",
		"TICKETS_DIR",
	} {
		t.Setenv(key, "")
	}
}

// isolateFakeTK keeps the tk adapter's own directory scan away from a .tickets
// in a parent of the temp dir, so a test with a fake tk sees only its output.
func isolateFakeTK(t *testing.T) {
	t.Helper()
	t.Setenv("TICKETS_DIR", filepath.Join(t.TempDir(), "missing"))
}

func TestBRSQLiteRevisionZeroSubprocessAndEdgeCases(t *testing.T) {
	clearTrackerEnv(t)
	ctx := context.Background()

	t.Run("zero_subprocess_and_detects_all_storage_changes", func(t *testing.T) {
		dir := t.TempDir()
		beadsDir := filepath.Join(dir, ".beads")
		if err := os.MkdirAll(beadsDir, 0o700); err != nil {
			t.Fatalf("mkdir .beads: %v", err)
		}
		dbPath := filepath.Join(beadsDir, "beads.db")
		header := make([]byte, 128)
		copy(header, "SQLite format 3\x00")
		if err := os.WriteFile(dbPath, header, 0o600); err != nil {
			t.Fatalf("write beads.db: %v", err)
		}

		logPath := filepath.Join(dir, "br.log")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_MODE", "br")
		t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)
		t.Setenv("BEADS_DB", "")
		t.Setenv("BEADS_DIR", "")

		store, err := NewBRSQLite(Config{
			Adapter: AdapterBRSQLite,
			Path:    dir,
			Binary:  os.Args[0],
			Timeout: 10 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewBRSQLite: %v", err)
		}

		caps, err := store.Capabilities(ctx)
		if err != nil {
			t.Fatalf("Capabilities: %v", err)
		}
		if !caps.Revision {
			t.Fatalf("expected Capabilities.Revision=true when .beads/beads.db exists, got %+v", caps)
		}
		callsAfterCaps := len(readFakeCLILog(t, logPath))

		rev1, err := store.Revision(ctx)
		if err != nil {
			t.Fatalf("Revision 1: %v", err)
		}
		if !strings.HasPrefix(rev1, "br:v1:") {
			t.Fatalf("unexpected revision format: %q", rev1)
		}
		rev2, err := store.Revision(ctx)
		if err != nil || rev2 != rev1 {
			t.Fatalf("repeated Revision = (%q, %v), want %q", rev2, err, rev1)
		}

		// SQLite header change counter (bytes 24..27) mutating with identical size & mtime.
		origInfo, err := os.Stat(dbPath)
		if err != nil {
			t.Fatalf("stat beads.db: %v", err)
		}
		header[27] = 1
		if err := os.WriteFile(dbPath, header, 0o600); err != nil {
			t.Fatalf("rewrite beads.db: %v", err)
		}
		if err := os.Chtimes(dbPath, origInfo.ModTime(), origInfo.ModTime()); err != nil {
			t.Fatalf("chtimes beads.db: %v", err)
		}
		rev3, err := store.Revision(ctx)
		if err != nil || rev3 == rev2 {
			t.Fatalf("SQLite header counter change not detected: rev3=%q rev2=%q err=%v", rev3, rev2, err)
		}

		// WAL creation and same-size/same-mtime WAL tail overwrite.
		walPath := dbPath + "-wal"
		walData := make([]byte, 128)
		walData[127] = 1
		if err := os.WriteFile(walPath, walData, 0o600); err != nil {
			t.Fatalf("write wal: %v", err)
		}
		rev4, err := store.Revision(ctx)
		if err != nil || rev4 == rev3 {
			t.Fatalf("WAL creation not detected: rev4=%q rev3=%q err=%v", rev4, rev3, err)
		}
		walInfo, err := os.Stat(walPath)
		if err != nil {
			t.Fatalf("stat wal: %v", err)
		}
		walData[127] = 2
		if err := os.WriteFile(walPath, walData, 0o600); err != nil {
			t.Fatalf("rewrite wal: %v", err)
		}
		if err := os.Chtimes(walPath, walInfo.ModTime(), walInfo.ModTime()); err != nil {
			t.Fatalf("chtimes wal: %v", err)
		}
		rev5, err := store.Revision(ctx)
		if err != nil || rev5 == rev4 {
			t.Fatalf("WAL tail change not detected: rev5=%q rev4=%q err=%v", rev5, rev4, err)
		}

		// SHM WalIndexHdr (bytes 0..95) change must advance Revision even with
		// same size & mtime, while aReadMark changes past offset 96 must not.
		shmPath := dbPath + "-shm"
		shmData := make([]byte, 256)
		shmData[16] = 1 // mxFrame inside WalIndexHdr
		if err := os.WriteFile(shmPath, shmData, 0o600); err != nil {
			t.Fatalf("write shm: %v", err)
		}
		revSHM1, err := store.Revision(ctx)
		if err != nil || revSHM1 == rev5 {
			t.Fatalf("shm creation not detected: revSHM1=%q rev5=%q err=%v", revSHM1, rev5, err)
		}
		shmInfo, err := os.Stat(shmPath)
		if err != nil {
			t.Fatalf("stat shm: %v", err)
		}
		// Modifying offset 104 (aReadMark read-lock slot) + mtime must NOT cause false positive.
		shmData[104] = 99
		if err := os.WriteFile(shmPath, shmData, 0o600); err != nil {
			t.Fatalf("rewrite shm read mark: %v", err)
		}
		revSHMRead, err := store.Revision(ctx)
		if err != nil || revSHMRead != revSHM1 {
			t.Fatalf("shm read-lock slot change caused false positive: got %q, want %q (err=%v)", revSHMRead, revSHM1, err)
		}
		// Modifying WalIndexHdr (offset 16) with restored mtime MUST advance Revision.
		shmData[16] = 2
		if err := os.WriteFile(shmPath, shmData, 0o600); err != nil {
			t.Fatalf("rewrite shm wal index hdr: %v", err)
		}
		if err := os.Chtimes(shmPath, shmInfo.ModTime(), shmInfo.ModTime()); err != nil {
			t.Fatalf("chtimes shm: %v", err)
		}
		revSHM2, err := store.Revision(ctx)
		if err != nil || revSHM2 == revSHM1 {
			t.Fatalf("shm WalIndexHdr change not detected: revSHM2=%q revSHM1=%q err=%v", revSHM2, revSHM1, err)
		}

		// WAL cert head & last-touched & issues.jsonl changes.
		if err := os.WriteFile(dbPath+"-wal-cert-head", []byte("cert-head-1"), 0o600); err != nil {
			t.Fatalf("write wal-cert-head: %v", err)
		}
		rev6, err := store.Revision(ctx)
		if err != nil || rev6 == revSHM2 {
			t.Fatalf("wal-cert-head change not detected: rev6=%q revSHM2=%q err=%v", rev6, revSHM2, err)
		}
		if err := os.WriteFile(filepath.Join(beadsDir, "last-touched"), []byte("bd-1\n"), 0o600); err != nil {
			t.Fatalf("write last-touched: %v", err)
		}
		rev7, err := store.Revision(ctx)
		if err != nil || rev7 == rev6 {
			t.Fatalf("last-touched change not detected: rev7=%q rev6=%q err=%v", rev7, rev6, err)
		}
		if err := os.WriteFile(filepath.Join(beadsDir, "issues.jsonl"), []byte(`{"id":"bd-1"}`+"\n"), 0o600); err != nil {
			t.Fatalf("write issues.jsonl: %v", err)
		}
		rev8, err := store.Revision(ctx)
		if err != nil || rev8 == rev7 {
			t.Fatalf("issues.jsonl change not detected: rev8=%q rev7=%q err=%v", rev8, rev7, err)
		}

		// Prove Revision never spawned a single subprocess.
		if gotCalls := len(readFakeCLILog(t, logPath)); gotCalls != callsAfterCaps {
			t.Fatalf("BRSQLite.Revision unexpectedly spawned %d subprocesses", gotCalls-callsAfterCaps)
		}
	})

	t.Run("discovery_subdir_redirect_and_env", func(t *testing.T) {
		root := t.TempDir()
		// The default .beads search stops at the first directory holding a
		// .git entry, so the fixture models one repository rooted at root:
		// nested discovery and the worktree redirect both stay inside it.
		if err := os.MkdirAll(filepath.Join(root, ".git"), 0o700); err != nil {
			t.Fatalf("mkdir root .git: %v", err)
		}
		realBeads := filepath.Join(root, "main", ".beads")
		if err := os.MkdirAll(realBeads, 0o700); err != nil {
			t.Fatalf("mkdir main .beads: %v", err)
		}
		if err := os.WriteFile(filepath.Join(realBeads, "beads.db"), []byte("SQLite format 3\x00"), 0o600); err != nil {
			t.Fatalf("write beads.db: %v", err)
		}

		// Nested subdirectory inside main repo.
		nested := filepath.Join(root, "main", "pkg", "sub")
		if err := os.MkdirAll(nested, 0o700); err != nil {
			t.Fatalf("mkdir nested: %v", err)
		}

		// Worktree using .beads/redirect.
		wt := filepath.Join(root, "wt")
		if err := os.MkdirAll(filepath.Join(wt, ".beads"), 0o700); err != nil {
			t.Fatalf("mkdir wt .beads: %v", err)
		}
		if err := os.WriteFile(filepath.Join(wt, ".beads", "redirect"), []byte("../main/.beads\n"), 0o600); err != nil {
			t.Fatalf("write redirect: %v", err)
		}

		t.Setenv("BEADS_DB", "")
		t.Setenv("BEADS_DIR", "")

		storeMain, err := NewBRSQLite(Config{Path: filepath.Join(root, "main"), Binary: os.Args[0]})
		if err != nil {
			t.Fatalf("NewBRSQLite main: %v", err)
		}
		storeNested, err := NewBRSQLite(Config{Path: nested, Binary: os.Args[0]})
		if err != nil {
			t.Fatalf("NewBRSQLite nested: %v", err)
		}
		storeWT, err := NewBRSQLite(Config{Path: wt, Binary: os.Args[0]})
		if err != nil {
			t.Fatalf("NewBRSQLite wt: %v", err)
		}

		revMain, err := storeMain.Revision(ctx)
		if err != nil {
			t.Fatalf("main Revision: %v", err)
		}
		revNested, err := storeNested.Revision(ctx)
		if err != nil || revNested != revMain {
			t.Fatalf("nested Revision = (%q, %v), want %q", revNested, err, revMain)
		}
		revWT, err := storeWT.Revision(ctx)
		if err != nil || revWT != revMain {
			t.Fatalf("worktree redirect Revision = (%q, %v), want %q", revWT, err, revMain)
		}

		// BEADS_DB override from an unrelated empty dir.
		t.Setenv("BEADS_DB", filepath.Join(realBeads, "beads.db"))
		storeEnv, err := NewBRSQLite(Config{Path: t.TempDir(), Binary: os.Args[0]})
		if err != nil {
			t.Fatalf("NewBRSQLite env: %v", err)
		}
		revEnv, err := storeEnv.Revision(ctx)
		if err != nil || revEnv != revMain {
			t.Fatalf("BEADS_DB Revision = (%q, %v), want %q", revEnv, err, revMain)
		}
	})

	t.Run("missing_db_returns_unsupported_and_cancel_wraps_error", func(t *testing.T) {
		t.Setenv("BEADS_DB", "")
		t.Setenv("BEADS_DIR", "")
		store, err := NewBRSQLite(Config{Path: t.TempDir(), Binary: os.Args[0]})
		if err != nil {
			t.Fatalf("NewBRSQLite: %v", err)
		}
		if _, err := store.Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("missing DB Revision err = %v, want ErrUnsupported", err)
		}

		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		_, err = store.Revision(canceledCtx)
		var aerr *AdapterError
		if !errors.Is(err, context.Canceled) || !errors.As(err, &aerr) || aerr.Category != "br_cli" {
			t.Fatalf("canceled Revision err = %v, want br_cli AdapterError wrapping context.Canceled", err)
		}
	})
}

func TestBDDoltRevisionZeroSubprocessAndEdgeCases(t *testing.T) {
	clearTrackerEnv(t)
	ctx := context.Background()

	t.Run("embedded_manifest_stable_on_mtime_touch_and_detects_writes", func(t *testing.T) {
		dir := t.TempDir()
		beadsDir := filepath.Join(dir, ".beads")
		nomsDir := filepath.Join(beadsDir, "embeddeddolt", "proj", ".dolt", "noms")
		if err := os.MkdirAll(nomsDir, 0o700); err != nil {
			t.Fatalf("mkdir noms: %v", err)
		}
		metaJSON := `{"backend":"dolt","dolt_mode":"embedded","dolt_database":"proj"}`
		if err := os.WriteFile(filepath.Join(beadsDir, "metadata.json"), []byte(metaJSON), 0o600); err != nil {
			t.Fatalf("write metadata.json: %v", err)
		}
		manifestPath := filepath.Join(nomsDir, "manifest")
		journalIdxPath := filepath.Join(nomsDir, "journal.idx")
		chunkJournalPath := filepath.Join(nomsDir, doltChunkJournalFile)

		if err := os.WriteFile(manifestPath, []byte("5:__DOLT__:rootA:lockA:0000:vvvv:100"), 0o600); err != nil {
			t.Fatalf("write manifest: %v", err)
		}
		if err := os.WriteFile(journalIdxPath, make([]byte, 128), 0o600); err != nil {
			t.Fatalf("write journal.idx: %v", err)
		}
		if err := os.WriteFile(chunkJournalPath, make([]byte, 512), 0o600); err != nil {
			t.Fatalf("write chunk journal: %v", err)
		}

		logPath := filepath.Join(dir, "bd.log")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_MODE", "bd")
		t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)
		t.Setenv("BEADS_DIR", "")
		t.Setenv("BEADS_DOLT_SERVER_HOST", "")

		store, err := NewBDDolt(Config{
			Adapter: AdapterBDDolt,
			Path:    dir,
			Binary:  os.Args[0],
			Timeout: 10 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewBDDolt: %v", err)
		}

		caps, err := store.Capabilities(ctx)
		if err != nil {
			t.Fatalf("Capabilities: %v", err)
		}
		if !caps.Revision {
			t.Fatalf("expected Capabilities.Revision=true for local embedded dolt, got %+v", caps)
		}
		callsAfterCaps := len(readFakeCLILog(t, logPath))

		rev1, err := store.Revision(ctx)
		if err != nil {
			t.Fatalf("Revision 1: %v", err)
		}
		if !strings.HasPrefix(rev1, "bd:v1:") {
			t.Fatalf("unexpected revision format: %q", rev1)
		}

		// Simulate read-only bd list rewriting mtimes of manifest + journal files
		// without changing manifest content or journal sizes: token MUST stay identical.
		future := time.Now().Add(5 * time.Second)
		for _, p := range []string{manifestPath, journalIdxPath, chunkJournalPath} {
			if err := os.Chtimes(p, future, future); err != nil {
				t.Fatalf("chtimes %s: %v", p, err)
			}
		}
		revAfterRead, err := store.Revision(ctx)
		if err != nil || revAfterRead != rev1 {
			t.Fatalf("mtime-only touch changed revision: got %q, want %q (err=%v)", revAfterRead, rev1, err)
		}

		// Manifest content change (embedded commit or flushed server commit).
		if err := os.WriteFile(manifestPath, []byte("5:__DOLT__:rootB:lockB:0000:vvvv:101"), 0o600); err != nil {
			t.Fatalf("update manifest: %v", err)
		}
		rev2, err := store.Revision(ctx)
		if err != nil || rev2 == rev1 {
			t.Fatalf("manifest content change not detected: rev2=%q rev1=%q err=%v", rev2, rev1, err)
		}

		// Chunk journal growth before manifest flush (local dolt sql-server commit).
		if err := os.WriteFile(chunkJournalPath, make([]byte, 1024), 0o600); err != nil {
			t.Fatalf("grow chunk journal: %v", err)
		}
		rev3, err := store.Revision(ctx)
		if err != nil || rev3 == rev2 {
			t.Fatalf("chunk journal growth not detected: rev3=%q rev2=%q err=%v", rev3, rev2, err)
		}

		// journal.idx growth before manifest flush.
		if err := os.WriteFile(journalIdxPath, make([]byte, 256), 0o600); err != nil {
			t.Fatalf("grow journal.idx: %v", err)
		}
		rev4, err := store.Revision(ctx)
		if err != nil || rev4 == rev3 {
			t.Fatalf("journal.idx growth not detected: rev4=%q rev3=%q err=%v", rev4, rev3, err)
		}

		// Prove Revision never spawned a single subprocess.
		if gotCalls := len(readFakeCLILog(t, logPath)); gotCalls != callsAfterCaps {
			t.Fatalf("BDDolt.Revision unexpectedly spawned %d subprocesses", gotCalls-callsAfterCaps)
		}
	})

	t.Run("remote_server_rejected_loopback_server_allowed", func(t *testing.T) {
		dir := t.TempDir()
		beadsDir := filepath.Join(dir, ".beads")
		nomsDir := filepath.Join(beadsDir, "dolt", "proj", ".dolt", "noms")
		if err := os.MkdirAll(nomsDir, 0o700); err != nil {
			t.Fatalf("mkdir dolt noms: %v", err)
		}
		if err := os.WriteFile(filepath.Join(nomsDir, "manifest"), []byte("5:__DOLT__:srv1"), 0o600); err != nil {
			t.Fatalf("write manifest: %v", err)
		}

		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_MODE", "bd")
		t.Setenv("BEADS_DIR", "")
		t.Setenv("BEADS_DOLT_SERVER_HOST", "")

		store, err := NewBDDolt(Config{Adapter: AdapterBDDolt, Path: dir, Binary: os.Args[0]})
		if err != nil {
			t.Fatalf("NewBDDolt: %v", err)
		}

		// Remote server host in metadata.json -> must refuse stale local manifest.
		remoteMeta := `{"dolt_mode":"server","dolt_database":"proj","dolt_server_host":"dolt.internal.example"}`
		if err := os.WriteFile(filepath.Join(beadsDir, "metadata.json"), []byte(remoteMeta), 0o600); err != nil {
			t.Fatalf("write remote metadata: %v", err)
		}
		caps, err := store.Capabilities(ctx)
		if err != nil {
			t.Fatalf("Capabilities remote: %v", err)
		}
		if caps.Revision {
			t.Fatalf("expected Capabilities.Revision=false for remote dolt server, got %+v", caps)
		}
		if _, err := store.Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("remote dolt Revision err = %v, want ErrUnsupported", err)
		}

		// Loopback server host -> local manifest is authoritative.
		localMeta := `{"dolt_mode":"server","dolt_database":"proj","dolt_server_host":"127.0.0.1"}`
		if err := os.WriteFile(filepath.Join(beadsDir, "metadata.json"), []byte(localMeta), 0o600); err != nil {
			t.Fatalf("write local metadata: %v", err)
		}
		caps, err = store.Capabilities(ctx)
		if err != nil || !caps.Revision {
			t.Fatalf("expected Capabilities.Revision=true for loopback dolt server, got %+v, err=%v", caps, err)
		}
		if rev, err := store.Revision(ctx); err != nil || !strings.HasPrefix(rev, "bd:v1:") {
			t.Fatalf("loopback dolt Revision = (%q, %v)", rev, err)
		}

		// BEADS_DOLT_SERVER_HOST env override pointing remotely must also refuse local manifest.
		t.Setenv("BEADS_DOLT_SERVER_HOST", "10.0.0.42:3306")
		if _, err := store.Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("remote env dolt Revision err = %v, want ErrUnsupported", err)
		}
		t.Setenv("BEADS_DOLT_SERVER_HOST", "")

		// Remote dolt_server_host with unset dolt_mode must still be rejected.
		implicitRemoteMeta := `{"dolt_database":"proj","dolt_server_host":"dolt.remote.example"}`
		if err := os.WriteFile(filepath.Join(beadsDir, "metadata.json"), []byte(implicitRemoteMeta), 0o600); err != nil {
			t.Fatalf("write implicit remote metadata: %v", err)
		}
		if _, err := store.Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("implicit remote dolt_server_host Revision err = %v, want ErrUnsupported", err)
		}

		// Shared Dolt server env override must refuse local manifest.
		if err := os.WriteFile(filepath.Join(beadsDir, "metadata.json"), []byte(localMeta), 0o600); err != nil {
			t.Fatalf("restore local metadata: %v", err)
		}
		t.Setenv("BEADS_DOLT_SHARED_SERVER", "1")
		if _, err := store.Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("BEADS_DOLT_SHARED_SERVER Revision err = %v, want ErrUnsupported", err)
		}
		t.Setenv("BEADS_DOLT_SHARED_SERVER", "")
	})

	t.Run("strict_root_and_database_matching", func(t *testing.T) {
		dir := t.TempDir()
		beadsDir := filepath.Join(dir, ".beads")
		// Leftover embeddeddolt DB + sibling DB under dolt/.
		staleEmbedded := filepath.Join(beadsDir, "embeddeddolt", "proj", ".dolt", "noms")
		siblingServer := filepath.Join(beadsDir, "dolt", "other", ".dolt", "noms")
		for _, d := range []string{staleEmbedded, siblingServer} {
			if err := os.MkdirAll(d, 0o700); err != nil {
				t.Fatalf("mkdir %s: %v", d, err)
			}
			if err := os.WriteFile(filepath.Join(d, "manifest"), []byte("5:__DOLT__:stale"), 0o600); err != nil {
				t.Fatalf("write manifest: %v", err)
			}
		}

		store, err := NewBDDolt(Config{Adapter: AdapterBDDolt, Path: dir, Binary: os.Args[0]})
		if err != nil {
			t.Fatalf("NewBDDolt: %v", err)
		}

		// dolt_mode=server with explicit dolt_database="proj" must NOT fall back
		// to stale embeddeddolt/proj or sibling dolt/other.
		serverMeta := `{"dolt_mode":"server","dolt_database":"proj"}`
		if err := os.WriteFile(filepath.Join(beadsDir, "metadata.json"), []byte(serverMeta), 0o600); err != nil {
			t.Fatalf("write server metadata: %v", err)
		}
		if _, err := store.Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("missing server db fell back to stale/sibling dir: err=%v, want ErrUnsupported", err)
		}

		// Explicit dolt_data_dir with no manifest must NOT fall back to embeddeddolt.
		customDataDir := filepath.Join(dir, "custom-dolt")
		if err := os.MkdirAll(customDataDir, 0o700); err != nil {
			t.Fatalf("mkdir custom-dolt: %v", err)
		}
		customMeta := `{"dolt_mode":"embedded","dolt_database":"proj","dolt_data_dir":"` + filepath.ToSlash(customDataDir) + `"}`
		if err := os.WriteFile(filepath.Join(beadsDir, "metadata.json"), []byte(customMeta), 0o600); err != nil {
			t.Fatalf("write custom metadata: %v", err)
		}
		if _, err := store.Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("explicit dolt_data_dir fell back to embeddeddolt: err=%v, want ErrUnsupported", err)
		}
	})

	t.Run("missing_manifest_and_canceled_ctx", func(t *testing.T) {
		t.Setenv("BEADS_DIR", "")
		t.Setenv("BEADS_DOLT_SERVER_HOST", "")
		store, err := NewBDDolt(Config{Adapter: AdapterBDDolt, Path: anchoredTempDir(t), Binary: os.Args[0]})
		if err != nil {
			t.Fatalf("NewBDDolt: %v", err)
		}
		if _, err := store.Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("missing manifest Revision err = %v, want ErrUnsupported", err)
		}

		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		_, err = store.Revision(canceledCtx)
		var aerr *AdapterError
		if !errors.Is(err, context.Canceled) || !errors.As(err, &aerr) || aerr.Category != "bd_cli" {
			t.Fatalf("canceled Revision err = %v, want bd_cli AdapterError wrapping context.Canceled", err)
		}
	})
}

func TestTKRevisionZeroSubprocessAndEdgeCases(t *testing.T) {
	clearTrackerEnv(t)
	ctx := context.Background()
	dir := t.TempDir()
	logPath := filepath.Join(dir, "tk.log")
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	t.Setenv("TASKSTORE_FAKE_CLI_MODE", "tk")
	t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)
	t.Setenv("TICKETS_DIR", "")

	store, err := NewTK(Config{Adapter: AdapterTK, Path: dir, Binary: os.Args[0]})
	if err != nil {
		t.Fatalf("NewTK: %v", err)
	}

	caps, err := store.Capabilities(ctx)
	if err != nil || !caps.Revision {
		t.Fatalf("TK Capabilities = (%+v, %v), want Revision=true", caps, err)
	}
	callsAfterCaps := len(readFakeCLILog(t, logPath))

	// Empty repo before .tickets exists.
	revEmpty, err := store.Revision(ctx)
	if err != nil || !strings.HasPrefix(revEmpty, "tk:v1:") {
		t.Fatalf("empty TK Revision = (%q, %v)", revEmpty, err)
	}

	// Non-markdown files inside .tickets should be ignored.
	ticketsDir := filepath.Join(dir, ".tickets")
	if err := os.MkdirAll(ticketsDir, 0o700); err != nil {
		t.Fatalf("mkdir .tickets: %v", err)
	}
	if err := os.WriteFile(filepath.Join(ticketsDir, "README.txt"), []byte("ignore"), 0o600); err != nil {
		t.Fatalf("write README.txt: %v", err)
	}
	revNoMD, err := store.Revision(ctx)
	if err != nil || revNoMD != revEmpty {
		t.Fatalf("non-md file changed TK revision: got %q, want %q (err=%v)", revNoMD, revEmpty, err)
	}

	// Creating, editing, and deleting a markdown ticket must each change the token.
	tPath := filepath.Join(ticketsDir, "tk-1.md")
	if err := os.WriteFile(tPath, []byte("---\nid: tk-1\nstatus: open\n---\n# One\n"), 0o600); err != nil {
		t.Fatalf("write tk-1.md: %v", err)
	}
	rev1, err := store.Revision(ctx)
	if err != nil || rev1 == revEmpty {
		t.Fatalf("ticket creation not detected: rev1=%q revEmpty=%q err=%v", rev1, revEmpty, err)
	}
	if err := os.WriteFile(tPath, []byte("---\nid: tk-1\nstatus: closed\n---\n# One updated\n"), 0o600); err != nil {
		t.Fatalf("update tk-1.md: %v", err)
	}
	rev2, err := store.Revision(ctx)
	if err != nil || rev2 == rev1 {
		t.Fatalf("ticket update not detected: rev2=%q rev1=%q err=%v", rev2, rev1, err)
	}

	// Nested subdirectory discovers parent .tickets.
	nested := filepath.Join(dir, "sub", "deep")
	if err := os.MkdirAll(nested, 0o700); err != nil {
		t.Fatalf("mkdir nested: %v", err)
	}
	nestedStore, err := NewTK(Config{Adapter: AdapterTK, Path: nested, Binary: os.Args[0]})
	if err != nil {
		t.Fatalf("NewTK nested: %v", err)
	}
	revNested, err := nestedStore.Revision(ctx)
	if err != nil || revNested != rev2 {
		t.Fatalf("nested TK Revision = (%q, %v), want %q", revNested, err, rev2)
	}

	// TICKETS_DIR override works from an unrelated directory.
	t.Setenv("TICKETS_DIR", ticketsDir)
	envStore, err := NewTK(Config{Adapter: AdapterTK, Path: t.TempDir(), Binary: os.Args[0]})
	if err != nil {
		t.Fatalf("NewTK env: %v", err)
	}
	revEnv, err := envStore.Revision(ctx)
	if err != nil || revEnv != rev2 {
		t.Fatalf("TICKETS_DIR Revision = (%q, %v), want %q", revEnv, err, rev2)
	}
	t.Setenv("TICKETS_DIR", "")

	// Deleting the ticket returns to the empty revision.
	if err := os.Remove(tPath); err != nil {
		t.Fatalf("remove tk-1.md: %v", err)
	}
	revDeleted, err := store.Revision(ctx)
	if err != nil || revDeleted != revEmpty {
		t.Fatalf("ticket deletion Revision = (%q, %v), want %q", revDeleted, err, revEmpty)
	}

	// Symlinked .md ticket must follow the target file's size/mtime, while a
	// symlinked directory ending in .md must be skipped.
	targetPath := filepath.Join(dir, "external-ticket.md")
	if err := os.WriteFile(targetPath, []byte("# External v1\n"), 0o600); err != nil {
		t.Fatalf("write external target: %v", err)
	}
	linkPath := filepath.Join(ticketsDir, "tk-link.md")
	if err := os.Symlink(targetPath, linkPath); err != nil {
		t.Fatalf("symlink ticket: %v", err)
	}
	dirTarget := filepath.Join(dir, "dir-target")
	if err := os.MkdirAll(dirTarget, 0o700); err != nil {
		t.Fatalf("mkdir dir-target: %v", err)
	}
	if err := os.Symlink(dirTarget, filepath.Join(ticketsDir, "subdir.md")); err != nil {
		t.Fatalf("symlink dir: %v", err)
	}
	revSym1, err := store.Revision(ctx)
	if err != nil || revSym1 == revEmpty {
		t.Fatalf("symlink ticket not detected: revSym1=%q revEmpty=%q err=%v", revSym1, revEmpty, err)
	}
	if err := os.WriteFile(targetPath, []byte("# External v2 updated body\n"), 0o600); err != nil {
		t.Fatalf("update external target: %v", err)
	}
	revSym2, err := store.Revision(ctx)
	if err != nil || revSym2 == revSym1 {
		t.Fatalf("symlink target update not detected: revSym2=%q revSym1=%q err=%v", revSym2, revSym1, err)
	}

	// Prove Revision never spawned a single subprocess.
	if gotCalls := len(readFakeCLILog(t, logPath)); gotCalls != callsAfterCaps {
		t.Fatalf("TK.Revision unexpectedly spawned %d subprocesses", gotCalls-callsAfterCaps)
	}

	// Canceled context.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = store.Revision(canceledCtx)
	var aerr *AdapterError
	if !errors.Is(err, context.Canceled) || !errors.As(err, &aerr) || aerr.Category != "tk_cli" {
		t.Fatalf("canceled TK Revision err = %v, want tk_cli AdapterError wrapping context.Canceled", err)
	}
}

func TestCommandRevisionProtocol(t *testing.T) {
	ctx := context.Background()

	t.Run("string_result", func(t *testing.T) {
		store := newTestCommandStore(t, "worker-a", "revision-raw", `"rev-string-1"`)
		rev, err := store.Revision(ctx)
		if err != nil || rev != "rev-string-1" {
			t.Fatalf("Revision string = (%q, %v), want (%q, nil)", rev, err, "rev-string-1")
		}
	})

	t.Run("object_result", func(t *testing.T) {
		store := newTestCommandStore(t, "worker-a", "revision-raw", `{"revision":"rev-obj-2"}`)
		rev, err := store.Revision(ctx)
		if err != nil || rev != "rev-obj-2" {
			t.Fatalf("Revision object = (%q, %v), want (%q, nil)", rev, err, "rev-obj-2")
		}
	})

	t.Run("unsupported_maps_to_err_unsupported", func(t *testing.T) {
		store := newTestCommandStore(t, "worker-a", "error", "unsupported", "revision not implemented")
		if _, err := store.Revision(ctx); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("Revision unsupported err = %v, want ErrUnsupported", err)
		}
	})

	t.Run("empty_null_or_malformed_returns_tracker_response_error", func(t *testing.T) {
		for _, raw := range []string{`""`, `"   "`, `null`, `{}`, `{"revision":"  "}`, `123`} {
			store := newTestCommandStore(t, "worker-a", "revision-raw", raw)
			_, err := store.Revision(ctx)
			var aerr *AdapterError
			if !errors.As(err, &aerr) || aerr.Category != "tracker_response" {
				t.Fatalf("raw=%s: err = %v, want tracker_response AdapterError", raw, err)
			}
		}
	})
}

func TestBoardDoesNotImplementRevisioner(t *testing.T) {
	mem := newMemBoardBackend()
	store, err := NewBoardWithBackend(mem.forActor("worker-a"), Config{
		Actor: "worker-a",
		Board: &BoardConfig{Channel: "tasks"},
	})
	if err != nil {
		t.Fatalf("NewBoardWithBackend: %v", err)
	}
	caps, err := store.Capabilities(context.Background())
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	if caps.Revision {
		t.Fatalf("expected Board Capabilities.Revision=false, got %+v", caps)
	}
	var ts TaskStore = store
	if _, ok := ts.(Revisioner); ok {
		t.Fatal("expected *Board not to implement Revisioner")
	}
}
