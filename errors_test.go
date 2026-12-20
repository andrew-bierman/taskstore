package taskstore

import (
	"errors"
	"fmt"
	"testing"
)

func TestLostRaceErrorMatchesSentinelAndCarriesOwner(t *testing.T) {
	err := fmt.Errorf("claim: %w", &LostRaceError{ID: "t-1", Owner: "host-b"})
	if !errors.Is(err, ErrLostRace) {
		t.Fatal("LostRaceError does not match ErrLostRace")
	}
	var lost *LostRaceError
	if !errors.As(err, &lost) || lost.Owner != "host-b" {
		t.Fatalf("owner not recoverable from %v", err)
	}
}
