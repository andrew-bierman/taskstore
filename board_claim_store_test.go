package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestFileBoardClaimStorePersistsAcrossInstances(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "nested", "claims.json")
	store, err := NewFileBoardClaimStore(path)
	if err != nil {
		t.Fatalf("NewFileBoardClaimStore: %v", err)
	}
	requireClaimFileMode(t, path)
	if _, ok, err := store.GetClaim(ctx, "missing"); err != nil || ok {
		t.Fatalf("GetClaim(missing) = (ok=%v, err=%v), want (false, nil)", ok, err)
	}

	want := BoardClaim{
		Epoch: 3,
		Token: "secret",
		Until: time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano),
	}
	if err := store.SetClaim(ctx, "task-1", want); err != nil {
		t.Fatalf("SetClaim: %v", err)
	}
	requireClaimFileMode(t, path)

	second, err := NewFileBoardClaimStore(path)
	if err != nil {
		t.Fatalf("reopen NewFileBoardClaimStore: %v", err)
	}
	got, ok, err := second.GetClaim(ctx, "task-1")
	if err != nil || !ok || got != want {
		t.Fatalf("reopened GetClaim = (%+v, %v, %v), want (%+v, true, nil)", got, ok, err, want)
	}
}

func requireClaimFileMode(t *testing.T, path string) {
	t.Helper()
	// Windows synthesizes file modes and ignores Unix permission bits for
	// regular writable files, so only assert 0o600 where it is meaningful.
	if runtime.GOOS == "windows" {
		return
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat claim file: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("claim file mode = %o, want 600", perm)
	}
}

func TestFileBoardClaimStoreRecoversStaleLockFile(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "claims.json")
	store, err := NewFileBoardClaimStore(path)
	if err != nil {
		t.Fatal(err)
	}
	lockPath := path + ".lock"
	if err := os.WriteFile(lockPath, []byte("stale"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(lockPath, old, old); err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	future := time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano)
	if err := store.SetClaim(runCtx, "task-1", BoardClaim{Epoch: 1, Token: "tok", Until: future}); err != nil {
		t.Fatalf("SetClaim with stale lock file: %v", err)
	}
	if got, ok, err := store.GetClaim(runCtx, "task-1"); err != nil || !ok || got.Token != "tok" {
		t.Fatalf("GetClaim after stale lock recovery = (%+v, %v, %v)", got, ok, err)
	}
}

func TestAcquireBoardClaimLockFileStaleAndContended(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	stalePath := filepath.Join(dir, "stale.lock")
	if err := os.WriteFile(stalePath, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-boardClaimLockStaleAfter - time.Minute)
	if err := os.Chtimes(stalePath, old, old); err != nil {
		t.Fatal(err)
	}
	unlock, err := acquireBoardClaimLockFile(ctx, stalePath)
	if err != nil {
		t.Fatalf("acquire stale lock: %v", err)
	}
	if _, err := os.Stat(stalePath); err != nil {
		t.Fatalf("stat held lock: %v", err)
	}
	contended, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if _, err := acquireBoardClaimLockFile(contended, stalePath); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second acquire = %v, want context.DeadlineExceeded", err)
	}
	unlock()
	if _, err := os.Stat(stalePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("lock file still present after unlock: %v", err)
	}
}

func TestAcquireBoardClaimLockFileWaitsForFreshLock(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "fresh.lock")
	if err := os.WriteFile(path, []byte("held"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := acquireBoardClaimLockFile(ctx, path); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("acquire fresh lock = %v, want context.DeadlineExceeded", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("fresh lock was removed: %v", err)
	}
}

func TestFileBoardClaimStoreEpochCASAndMatchingDelete(t *testing.T) {
	ctx := context.Background()
	store, err := NewFileBoardClaimStore(filepath.Join(t.TempDir(), "claims.json"))
	if err != nil {
		t.Fatal(err)
	}
	future := time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano)
	latest := BoardClaim{Epoch: 5, Token: "latest", Until: future}
	if err := store.SetClaim(ctx, "t-1", latest); err != nil {
		t.Fatal(err)
	}
	if err := store.SetClaim(ctx, "t-1", BoardClaim{Epoch: 4, Token: "stale", Until: future}); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := store.GetClaim(ctx, "t-1"); err != nil || !ok || got.Token != "latest" || got.Epoch != 5 {
		t.Fatalf("lower epoch replaced claim: (%+v, %v, %v)", got, ok, err)
	}

	// Equal epoch may update the token (for example after a lease renewal).
	renewed := BoardClaim{Epoch: 5, Token: "renewed", Until: future}
	if err := store.SetClaim(ctx, "t-1", renewed); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := store.GetClaim(ctx, "t-1"); err != nil || !ok || got.Token != "renewed" {
		t.Fatalf("equal epoch update failed: (%+v, %v, %v)", got, ok, err)
	}

	if err := store.DeleteClaim(ctx, "t-1", 4); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := store.GetClaim(ctx, "t-1"); err != nil || !ok || got.Token != "renewed" {
		t.Fatalf("wrong epoch deleted claim: (%+v, %v, %v)", got, ok, err)
	}
	if err := store.DeleteClaim(ctx, "t-1", 5); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := store.GetClaim(ctx, "t-1"); err != nil || ok {
		t.Fatalf("matching epoch did not delete claim: (ok=%v, err=%v)", ok, err)
	}
}

func TestFileBoardClaimStorePrunesExpiredLeases(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "claims.json")
	store, err := NewFileBoardClaimStore(path)
	if err != nil {
		t.Fatal(err)
	}
	past := time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano)
	future := time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano)

	if err := store.SetClaim(ctx, "expired", BoardClaim{Epoch: 1, Token: "old", Until: past}); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := store.GetClaim(ctx, "expired"); err != nil || ok {
		t.Fatalf("expired claim still active: (ok=%v, err=%v)", ok, err)
	}
	if err := store.SetClaim(ctx, "live", BoardClaim{Epoch: 2, Token: "live", Until: future}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetClaim(ctx, "no-until", BoardClaim{Epoch: 1, Token: "no-until"}); err != nil {
		t.Fatal(err)
	}

	// Seed a file directly with one expired and one live lease: the next read
	// removes the expired entry from disk without touching the live one.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var claims map[string]BoardClaim
	if err := json.Unmarshal(raw, &claims); err != nil {
		t.Fatal(err)
	}
	claims["seeded-expired"] = BoardClaim{Epoch: 9, Token: "gone", Until: past}
	data, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := store.GetClaim(ctx, "seeded-expired"); err != nil || ok {
		t.Fatalf("seeded expired claim returned: (ok=%v, err=%v)", ok, err)
	}
	raw, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	claims = nil
	if err := json.Unmarshal(raw, &claims); err != nil {
		t.Fatal(err)
	}
	if _, ok := claims["seeded-expired"]; ok {
		t.Fatal("expired claim was not pruned from disk")
	}
	if got, ok, err := store.GetClaim(ctx, "live"); err != nil || !ok || got.Token != "live" {
		t.Fatalf("live claim lost during pruning: (%+v, %v, %v)", got, ok, err)
	}
	if _, ok, err := store.GetClaim(ctx, "no-until"); err != nil || !ok {
		t.Fatalf("claim without expiry was pruned: (ok=%v, err=%v)", ok, err)
	}
}

func TestFileBoardClaimStoreConcurrentWritersKeepHighestEpoch(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "claims.json")
	const workers = 16
	future := time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano)

	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 1; i <= workers; i++ {
		wg.Add(1)
		go func(epoch int) {
			defer wg.Done()
			store, err := NewFileBoardClaimStore(path)
			if err != nil {
				errs <- err
				return
			}
			if err := store.SetClaim(ctx, "shared", BoardClaim{Epoch: epoch, Token: "tok", Until: future}); err != nil {
				errs <- err
				return
			}
			if err := store.SetClaim(ctx, "unique-"+time.Duration(epoch).String(), BoardClaim{Epoch: 1, Token: "u", Until: future}); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent SetClaim: %v", err)
	}

	store, err := NewFileBoardClaimStore(path)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := store.GetClaim(ctx, "shared")
	if err != nil || !ok || got.Epoch != workers {
		t.Fatalf("shared claim = (%+v, %v, %v), want epoch %d", got, ok, err, workers)
	}
}

func TestFileBoardClaimStoreRejectsBadPathsAndCorruptionAndHonorsContext(t *testing.T) {
	ctx := context.Background()
	if _, err := NewFileBoardClaimStore(""); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("empty path error = %v, want ErrInvalidConfig", err)
	}
	if _, err := NewFileBoardClaimStore(t.TempDir()); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("directory path error = %v, want ErrInvalidConfig", err)
	}

	path := filepath.Join(t.TempDir(), "claims.json")
	if err := os.WriteFile(path, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFileBoardClaimStore(path); err == nil {
		t.Fatal("NewFileBoardClaimStore accepted corrupt file")
	}

	goodPath := filepath.Join(t.TempDir(), "good.json")
	store, err := NewFileBoardClaimStore(goodPath)
	if err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := store.GetClaim(canceled, "t"); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetClaim canceled = %v, want context.Canceled", err)
	}
	if err := store.SetClaim(canceled, "t", BoardClaim{Epoch: 1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("SetClaim canceled = %v, want context.Canceled", err)
	}
	if err := store.DeleteClaim(canceled, "t", 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("DeleteClaim canceled = %v, want context.Canceled", err)
	}
	if _, ok, err := store.GetClaim(ctx, "t"); err != nil || ok {
		t.Fatalf("canceled SetClaim stored a claim: (ok=%v, err=%v)", ok, err)
	}
}

func TestFileBoardClaimStoreSharesBoardLeasesAcrossInstances(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "claims.json")
	storeA, err := NewFileBoardClaimStore(path)
	if err != nil {
		t.Fatal(err)
	}
	storeB, err := NewFileBoardClaimStore(path)
	if err != nil {
		t.Fatal(err)
	}
	mem := newMemBoardBackend()
	boardA, err := NewBoardWithBackend(mem.forActor("worker-a"), Config{
		Actor: "worker-a",
		Board: &BoardConfig{ClaimStore: storeA},
	})
	if err != nil {
		t.Fatal(err)
	}
	boardB, err := NewBoardWithBackend(mem.forActor("worker-a"), Config{
		Actor: "worker-a",
		Board: &BoardConfig{ClaimStore: storeB},
	})
	if err != nil {
		t.Fatal(err)
	}
	task, err := boardA.Create(ctx, CreateInput{Title: "Shared file lease"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := boardA.Claim(ctx, task.ID); err != nil {
		t.Fatalf("Claim A: %v", err)
	}
	if err := boardB.Heartbeat(ctx, task.ID); err != nil {
		t.Fatalf("Heartbeat B: %v", err)
	}
	if err := boardB.Release(ctx, task.ID); err != nil {
		t.Fatalf("Release B: %v", err)
	}
	if got, ok, err := storeA.GetClaim(ctx, task.ID); err != nil || ok {
		t.Fatalf("claim after cross-instance release = (%+v, ok=%v, err=%v), want false", got, ok, err)
	}
}
