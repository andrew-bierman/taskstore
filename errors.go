package taskstore

import (
	"errors"
	"fmt"
	"strings"
)

var (
	// ErrNotFound indicates the requested task or resource does not exist.
	ErrNotFound = errors.New("task not found")
	// ErrLostRace indicates a guarded write lost a concurrent state or ownership check.
	ErrLostRace = errors.New("lost race")
	// ErrNotOwner indicates the caller does not own the task lease or assignment.
	ErrNotOwner = errors.New("not owner")
	// ErrFrozen indicates the backing store is temporarily frozen for migration.
	ErrFrozen = errors.New("store frozen")
	// ErrUnsupported indicates the configured adapter does not support this operation.
	ErrUnsupported = errors.New("unsupported operation")
	// ErrJournalDisabled indicates the adapter does not expose an event journal.
	ErrJournalDisabled = errors.New("event journal disabled")
	// ErrInvalidConfig indicates invalid or incomplete TaskStore configuration.
	ErrInvalidConfig = errors.New("invalid taskstore config")
)

// AdapterError wraps an adapter-reported or transport failure with a category code.
type AdapterError struct {
	Category string
	Cause    error
}

// Error implements error.
func (e *AdapterError) Error() string {
	return fmt.Sprintf("%s: %v", e.Category, e.Cause)
}

// Unwrap returns the underlying cause.
func (e *AdapterError) Unwrap() error {
	return e.Cause
}

// TruncatedError indicates a requested event sequence is older than the journal floor.
type TruncatedError struct {
	Floor int64
	Head  int64
}

// Error implements error.
func (e *TruncatedError) Error() string {
	return fmt.Sprintf("journal truncated: floor=%d head=%d", e.Floor, e.Head)
}

func mapProtocolError(code, message string, floor, head int64) error {
	switch code {
	case "not_found":
		return fmt.Errorf("%w: %s", ErrNotFound, message)
	case "lost_race":
		return fmt.Errorf("%w: %s", ErrLostRace, message)
	case "not_owner":
		return fmt.Errorf("%w: %s", ErrNotOwner, message)
	case "frozen":
		return fmt.Errorf("%w: %s", ErrFrozen, message)
	case "unsupported":
		return fmt.Errorf("%w: %s", ErrUnsupported, message)
	case "journal_disabled":
		return fmt.Errorf("%w: %s", ErrJournalDisabled, message)
	case "journal_truncated":
		return &TruncatedError{Floor: floor, Head: head}
	default:
		cat := strings.TrimSpace(code)
		if cat == "" {
			cat = "tracker_response"
		}
		return &AdapterError{Category: cat, Cause: errors.New(message)}
	}
}
