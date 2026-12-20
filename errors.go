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
	// ErrInvalidConfig indicates invalid or incomplete TaskStore configuration.
	ErrInvalidConfig = errors.New("invalid taskstore config")
)

// LostRaceError reports a claim lost to another owner. It matches
// ErrLostRace with errors.Is.
type LostRaceError struct {
	ID    string
	Owner string
}

// Error implements error.
func (e *LostRaceError) Error() string {
	if e.Owner == "" {
		return fmt.Sprintf("lost race: task %s is not claimable", e.ID)
	}
	return fmt.Sprintf("lost race: task %s held by %q", e.ID, e.Owner)
}

// Is reports whether target is ErrLostRace.
func (e *LostRaceError) Is(target error) bool { return target == ErrLostRace }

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

func mapProtocolError(code, message string) error {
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
	default:
		cat := strings.TrimSpace(code)
		if cat == "" {
			cat = "tracker_response"
		}
		return &AdapterError{Category: cat, Cause: errors.New(message)}
	}
}
