package taskstore

import (
	"errors"
	"fmt"
	"strings"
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

func TestErrOutputLimitTextIsPathNeutral(t *testing.T) {
	if got, want := ErrOutputLimit.Error(), "output limit exceeded"; got != want {
		t.Fatalf("ErrOutputLimit.Error() = %q, want %q", got, want)
	}
	if strings.Contains(ErrOutputLimit.Error(), "subprocess") {
		t.Fatalf("ErrOutputLimit text still names subprocess: %q", ErrOutputLimit.Error())
	}
}

func TestErrOutputLimitMatchesSubprocessAndBoardOverflows(t *testing.T) {
	// Subprocess stdout overflow through the real limitedBuffer wrapping from
	// exec.go; adapter-level coverage lives in TestMaxOutputBytesConfigAndErrOutputLimit.
	buf := &limitedBuffer{stream: "stdout", max: 4}
	_, err := buf.Write([]byte("12345"))
	if !errors.Is(err, ErrOutputLimit) {
		t.Fatalf("stdout overflow err = %v, want ErrOutputLimit", err)
	}
	if !strings.Contains(err.Error(), "stdout") {
		t.Fatalf("stdout overflow err = %v, want stream name in context", err)
	}

	// Board HTTP response overflow: an AdapterError whose cause wraps the
	// sentinel with board-specific context.
	boardErr := fmt.Errorf("list: %w", &AdapterError{
		Category: "board_api",
		Cause:    fmt.Errorf("%w: board response exceeds %d bytes", ErrOutputLimit, 1024),
	})
	if !errors.Is(boardErr, ErrOutputLimit) {
		t.Fatalf("board overflow err = %v, want ErrOutputLimit", boardErr)
	}
	var aerr *AdapterError
	if !errors.As(boardErr, &aerr) || aerr.Category != "board_api" {
		t.Fatalf("board overflow err = %v, want *AdapterError(board_api)", boardErr)
	}
	if !strings.Contains(boardErr.Error(), "board response exceeds 1024 bytes") {
		t.Fatalf("board overflow err = %v, want board context", boardErr)
	}
	if strings.Contains(boardErr.Error(), "subprocess") {
		t.Fatalf("board overflow message names subprocess: %q", boardErr.Error())
	}
}
