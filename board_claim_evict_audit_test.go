package taskstore

import (
	"context"
	"sync"
	"testing"
	"time"
)

// boardAuditEvictStore lets a test pause a claim read and coordinate a
// concurrent refresh of the same claim.
type boardAuditEvictStore struct {
	mu     sync.Mutex
	claim  BoardClaim
	held   bool
	gets   int
	once   [3]sync.Once
	first  chan struct{} // first GetClaim reached
	wake   chan struct{} // release the first GetClaim
	second chan struct{} // second GetClaim started
	stored chan struct{} // refreshed claim was written
}

func newBoardAuditEvictStore(claim BoardClaim) *boardAuditEvictStore {
	return &boardAuditEvictStore{
		claim:  claim,
		held:   true,
		first:  make(chan struct{}),
		wake:   make(chan struct{}),
		second: make(chan struct{}),
		stored: make(chan struct{}),
	}
}

func (s *boardAuditEvictStore) GetClaim(_ context.Context, _ string) (BoardClaim, bool, error) {
	s.mu.Lock()
	s.gets++
	n := s.gets
	claim, held := s.claim, s.held
	s.mu.Unlock()
	if n == 1 {
		s.once[0].Do(func() { close(s.first) })
		<-s.wake
	}
	if n == 2 {
		s.once[1].Do(func() { close(s.second) })
	}
	return claim, held, nil
}

func (s *boardAuditEvictStore) SetClaim(_ context.Context, _ string, claim BoardClaim) error {
	s.mu.Lock()
	s.claim, s.held = claim, true
	s.mu.Unlock()
	s.once[2].Do(func() { close(s.stored) })
	return nil
}

func (s *boardAuditEvictStore) DeleteClaim(_ context.Context, _ string, epoch int) error {
	// Hold the delete until the refresh wrote its new expiry, so a stale
	// eviction that read before the refresh removes the renewed claim.
	<-s.stored
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.held && s.claim.Epoch == epoch {
		s.held = false
		s.claim = BoardClaim{}
	}
	return nil
}

// A stale-claim eviction that read the old expiry must not delete a lease
// that was renewed before the eviction removed it.
func TestBoardAuditStaleEvictionDoesNotDeleteRenewedClaim(t *testing.T) {
	ctx := context.Background()
	past := time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano)
	future := time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano)
	store := newBoardAuditEvictStore(BoardClaim{Epoch: 1, Token: "tok", Until: past})
	board, err := NewBoardWithBackend(newMemBoardBackend().forActor("w"), Config{
		Actor: "w",
		Board: &BoardConfig{ClaimStore: store},
	})
	if err != nil {
		t.Fatal(err)
	}

	refreshed := make(chan error, 1)
	go func() {
		refreshed <- board.refreshClaimUntil(ctx, "t-1", 1, future)
	}()
	<-store.first

	evicted := make(chan error, 1)
	go func() {
		evicted <- board.evictStaleClaim(ctx, "t-1", time.Now().UTC())
	}()
	select {
	case <-store.second:
		// The eviction read the stale record while the refresh was paused.
	case <-time.After(500 * time.Millisecond):
		// A correct eviction blocks on the claim lock until the refresh ends.
	}
	close(store.wake)

	if err := <-refreshed; err != nil {
		t.Fatalf("refreshClaimUntil: %v", err)
	}
	if err := <-evicted; err != nil {
		t.Fatalf("evictStaleClaim: %v", err)
	}
	claim, held, err := store.GetClaim(ctx, "t-1")
	if err != nil {
		t.Fatal(err)
	}
	if !held || claim.Epoch != 1 || claim.Until != future {
		t.Fatalf("stored claim = (%+v, %v), want epoch 1 renewed until %s", claim, held, future)
	}
}
