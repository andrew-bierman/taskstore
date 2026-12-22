package taskstore

import (
	"context"
	"errors"
	"sync"
	"testing"
)

// errClaimStoreDown is the failure a fake claim store injects.
var errClaimStoreDown = errors.New("claim store unavailable")

// fakeBoardClaimStore is a BoardClaimStore shared by several Board instances.
// It enforces the documented rules (safe for concurrent use, highest epoch
// wins) and can inject failures on every method.
type fakeBoardClaimStore struct {
	mu     sync.Mutex
	claims map[string]BoardClaim

	getErr error
	setErr error
	delErr error
}

func newFakeBoardClaimStore() *fakeBoardClaimStore {
	return &fakeBoardClaimStore{claims: make(map[string]BoardClaim)}
}

func (f *fakeBoardClaimStore) GetClaim(_ context.Context, taskID string) (BoardClaim, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return BoardClaim{}, false, f.getErr
	}
	claim, ok := f.claims[taskID]
	return claim, ok, nil
}

func (f *fakeBoardClaimStore) SetClaim(_ context.Context, taskID string, claim BoardClaim) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.setErr != nil {
		return f.setErr
	}
	if cur, ok := f.claims[taskID]; ok && claim.Epoch < cur.Epoch {
		return nil
	}
	f.claims[taskID] = claim
	return nil
}

func (f *fakeBoardClaimStore) DeleteClaim(_ context.Context, taskID string, epoch int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.delErr != nil {
		return f.delErr
	}
	if cur, ok := f.claims[taskID]; ok && cur.Epoch == epoch {
		delete(f.claims, taskID)
	}
	return nil
}

// naiveBoardClaimStore stores whatever it is handed, without applying the
// epoch rule itself. The adapter must never write a regressing claim to it.
type naiveBoardClaimStore struct {
	mu     sync.Mutex
	claims map[string]BoardClaim
}

func newNaiveBoardClaimStore() *naiveBoardClaimStore {
	return &naiveBoardClaimStore{claims: make(map[string]BoardClaim)}
}

func (n *naiveBoardClaimStore) GetClaim(_ context.Context, taskID string) (BoardClaim, bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	claim, ok := n.claims[taskID]
	return claim, ok, nil
}

func (n *naiveBoardClaimStore) SetClaim(_ context.Context, taskID string, claim BoardClaim) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.claims[taskID] = claim
	return nil
}

func (n *naiveBoardClaimStore) DeleteClaim(_ context.Context, taskID string, epoch int) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if cur, ok := n.claims[taskID]; ok && cur.Epoch == epoch {
		delete(n.claims, taskID)
	}
	return nil
}

func newClaimStoreBoard(t *testing.T, mem *memBoardBackend, claims BoardClaimStore, actor string) *Board {
	t.Helper()
	board, err := NewBoardWithBackend(mem.forActor(actor), Config{
		Actor: actor,
		Board: &BoardConfig{ClaimStore: claims},
	})
	if err != nil {
		t.Fatalf("NewBoardWithBackend: %v", err)
	}
	return board
}

func TestBoardClaimStoreSharesLeasesAcrossInstances(t *testing.T) {
	ctx := context.Background()
	mem := newMemBoardBackend()
	claims := newFakeBoardClaimStore()

	instanceA := newClaimStoreBoard(t, mem, claims, "worker-a")
	instanceB := newClaimStoreBoard(t, mem, claims, "worker-a")

	task, err := instanceA.Create(ctx, CreateInput{Title: "Shared lease"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := instanceA.Claim(ctx, task.ID); err != nil {
		t.Fatalf("Claim with instance A: %v", err)
	}

	// A second process (or a restarted one) holding the same claim store can
	// renew and release the lease it never claimed itself.
	if err := instanceB.Heartbeat(ctx, task.ID); err != nil {
		t.Fatalf("Heartbeat with instance B = %v, want nil", err)
	}
	if err := instanceB.Release(ctx, task.ID); err != nil {
		t.Fatalf("Release with instance B = %v, want nil", err)
	}

	released, err := instanceA.Get(ctx, task.ID)
	if err != nil || released.Status != StatusOpen {
		t.Fatalf("Get after cross-instance Release = %+v, %v; want open", released, err)
	}
	if _, ok, err := claims.GetClaim(ctx, task.ID); err != nil || ok {
		t.Fatalf("shared store after Release = (ok=%v, err=%v), want no claim", ok, err)
	}

	// Without a shared store, a second instance still cannot renew a lease it
	// does not hold itself.
	isolated := newClaimStoreBoard(t, mem, nil, "worker-a")
	if _, err := instanceA.Claim(ctx, task.ID); err != nil {
		t.Fatalf("re-Claim with instance A: %v", err)
	}
	if err := isolated.Heartbeat(ctx, task.ID); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("Heartbeat without a shared claim store = %v, want ErrNotOwner", err)
	}
}

func TestBoardClaimStoreErrorsPropagate(t *testing.T) {
	ctx := context.Background()

	t.Run("set_failure_fails_claim", func(t *testing.T) {
		mem := newMemBoardBackend()
		claims := newFakeBoardClaimStore()
		claims.setErr = errClaimStoreDown
		board := newClaimStoreBoard(t, mem, claims, "worker-a")

		task, err := board.Create(ctx, CreateInput{Title: "Unstorable claim"})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if _, err := board.Claim(ctx, task.ID); !errors.Is(err, errClaimStoreDown) {
			t.Fatalf("Claim with failing claim store = %v, want %v", err, errClaimStoreDown)
		}
	})

	t.Run("get_failure_fails_heartbeat_and_release", func(t *testing.T) {
		mem := newMemBoardBackend()
		claims := newFakeBoardClaimStore()
		board := newClaimStoreBoard(t, mem, claims, "worker-a")

		task, err := board.Create(ctx, CreateInput{Title: "Unreadable claim"})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if _, err := board.Claim(ctx, task.ID); err != nil {
			t.Fatalf("Claim: %v", err)
		}
		claims.mu.Lock()
		claims.getErr = errClaimStoreDown
		claims.mu.Unlock()

		if err := board.Heartbeat(ctx, task.ID); !errors.Is(err, errClaimStoreDown) {
			t.Fatalf("Heartbeat with failing claim store = %v, want %v", err, errClaimStoreDown)
		}
		if err := board.Release(ctx, task.ID); !errors.Is(err, errClaimStoreDown) {
			t.Fatalf("Release with failing claim store = %v, want %v", err, errClaimStoreDown)
		}
	})

	t.Run("delete_failure_fails_release", func(t *testing.T) {
		mem := newMemBoardBackend()
		claims := newFakeBoardClaimStore()
		board := newClaimStoreBoard(t, mem, claims, "worker-a")

		task, err := board.Create(ctx, CreateInput{Title: "Undeletable claim"})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if _, err := board.Claim(ctx, task.ID); err != nil {
			t.Fatalf("Claim: %v", err)
		}
		claims.mu.Lock()
		claims.delErr = errClaimStoreDown
		claims.mu.Unlock()

		if err := board.Release(ctx, task.ID); !errors.Is(err, errClaimStoreDown) {
			t.Fatalf("Release with failing claim store = %v, want %v", err, errClaimStoreDown)
		}
	})

	t.Run("delete_failure_on_lost_claim_stays_in_the_error_chain", func(t *testing.T) {
		mem := newMemBoardBackend()
		claims := newFakeBoardClaimStore()
		board := newClaimStoreBoard(t, mem, claims, "worker-a")

		task, err := board.Create(ctx, CreateInput{Title: "Undeletable lost claim"})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if _, err := board.Claim(ctx, task.ID); err != nil {
			t.Fatalf("Claim: %v", err)
		}
		mem.expireClaim(task.ID)
		claims.mu.Lock()
		claims.delErr = errClaimStoreDown
		claims.mu.Unlock()

		// The board reports the lease as lost, so the adapter drops the stored
		// claim; when that delete fails the returned error must still carry
		// both ErrNotOwner and the claim store failure.
		err = board.Heartbeat(ctx, task.ID)
		if !errors.Is(err, ErrNotOwner) {
			t.Fatalf("Heartbeat on a lost claim = %v, want ErrNotOwner", err)
		}
		if !errors.Is(err, errClaimStoreDown) {
			t.Fatalf("Heartbeat on a lost claim = %v, want %v in the error chain", err, errClaimStoreDown)
		}
	})
}

func TestBoardClaimStoreKeepsHighestEpoch(t *testing.T) {
	ctx := context.Background()

	t.Run("adapter_never_writes_a_regressing_claim", func(t *testing.T) {
		// The naive store applies no epoch rule of its own, so the adapter must
		// not hand it a claim that would replace a higher epoch.
		board := newClaimStoreBoard(t, newMemBoardBackend(), newNaiveBoardClaimStore(), "worker-a")

		if err := board.storeClaim(context.Background(), "t-1", BoardClaim{Epoch: 5, Token: "new"}); err != nil {
			t.Fatalf("storeClaim: %v", err)
		}
		if err := board.storeClaim(context.Background(), "t-1", BoardClaim{Epoch: 4, Token: "old"}); err != nil {
			t.Fatalf("storeClaim: %v", err)
		}

		claim, ok, err := board.loadClaim(context.Background(), "t-1")
		if err != nil {
			t.Fatalf("loadClaim: %v", err)
		}
		if !ok || claim.Epoch != 5 || claim.Token != "new" {
			t.Fatalf("stored claim = (%+v, %v), want epoch 5 token new", claim, ok)
		}
	})

	t.Run("shared_store_keeps_the_higher_epoch", func(t *testing.T) {
		claims := newFakeBoardClaimStore()
		board := newClaimStoreBoard(t, newMemBoardBackend(), claims, "worker-a")

		if err := board.storeClaim(context.Background(), "t-1", BoardClaim{Epoch: 5, Token: "new"}); err != nil {
			t.Fatalf("storeClaim: %v", err)
		}
		if err := board.storeClaim(context.Background(), "t-1", BoardClaim{Epoch: 4, Token: "old"}); err != nil {
			t.Fatalf("storeClaim: %v", err)
		}

		stored, ok, err := claims.GetClaim(ctx, "t-1")
		if err != nil || !ok || stored.Epoch != 5 || stored.Token != "new" {
			t.Fatalf("shared store claim = (%+v, %v, %v), want epoch 5 token new", stored, ok, err)
		}
	})
}
