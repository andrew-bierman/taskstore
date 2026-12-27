package taskstore

import (
	"context"
	"errors"
	"testing"
)

// A retried Close whose lost response already completed the task reports nil,
// but not when removing the finished claim from the claim store fails.
func TestBoardAuditCloseRetryReportsClaimDeleteFailure(t *testing.T) {
	ctx := context.Background()
	claims := newFakeBoardClaimStore()
	board, err := NewBoardWithBackend(&boardAuditFaults{
		BoardBackend: newMemBoardBackend().forActor("w"),
		loseComplete: 1,
	}, Config{Actor: "w", Board: &BoardConfig{ClaimStore: claims}})
	if err != nil {
		t.Fatal(err)
	}
	task := mustCreate(t, board, CreateInput{Title: "x"})
	if _, err := board.Claim(ctx, task.ID); err != nil {
		t.Fatal(err)
	}
	if err := board.Close(ctx, task.ID, CloseInput{Reason: "done"}); !errors.Is(err, errBoardAuditLost) {
		t.Fatalf("first Close = %v, want the lost response", err)
	}

	claims.mu.Lock()
	claims.delErr = errClaimStoreDown
	claims.mu.Unlock()
	if err := board.Close(ctx, task.ID, CloseInput{Reason: "done"}); !errors.Is(err, errClaimStoreDown) {
		t.Fatalf("retried Close = %v, want the claim store delete failure", err)
	}

	claims.mu.Lock()
	if _, held := claims.claims[task.ID]; !held {
		claims.mu.Unlock()
		t.Fatal("claim disappeared although DeleteClaim failed")
	}
	claims.delErr = nil
	claims.mu.Unlock()
	if err := board.Close(ctx, task.ID, CloseInput{Reason: "done"}); err != nil {
		t.Fatalf("Close after the store recovered = %v, want nil", err)
	}
	if _, held, err := claims.GetClaim(ctx, task.ID); err != nil || held {
		t.Fatalf("claim after recovery = (held=%v, err=%v), want removed", held, err)
	}
}
