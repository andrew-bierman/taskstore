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
	if got, want := lost.Error(), `lost race: task t-1 held by "host-b"`; got != want {
		t.Fatalf("LostRaceError.Error() = %q, want %q", got, want)
	}
}

func TestLostRaceErrorWithoutOwner(t *testing.T) {
	err := &LostRaceError{ID: "t-2"}
	if !errors.Is(err, ErrLostRace) {
		t.Fatal("LostRaceError does not match ErrLostRace")
	}
	if got, want := err.Error(), "lost race: task t-2 is not claimable"; got != want {
		t.Fatalf("LostRaceError.Error() = %q, want %q", got, want)
	}
}
