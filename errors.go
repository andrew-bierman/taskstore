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
	// ErrInvalidConfig indicates invalid or incomplete TaskStore configuration or input.
	ErrInvalidConfig = errors.New("invalid taskstore config")
	// ErrReadOnly indicates a mutating operation was attempted on a TaskStore opened with Config.ReadOnly.
	ErrReadOnly = errors.New("store is read-only")
	// ErrOutputLimit indicates a byte cap was exceeded: subprocess stdout
	// (Config.MaxOutputBytes) or stderr (1 MiB), or a board HTTP response.
	// Each path wraps this sentinel with its own context naming the stream or
	// response and the cap, so match it with [errors.Is].
	ErrOutputLimit = errors.New("output limit exceeded")
)

// LostRaceError reports a claim that failed because the task is no longer
// claimable or is already held by another owner. It matches [ErrLostRace] with
// [errors.Is].
type LostRaceError struct {
	// ID is the identifier of the task that could not be claimed.
	ID string
	// Owner is the current holder of the task, or empty if the task is unclaimable (for example, closed).
	Owner string
}

// Error implements the error interface.
func (e *LostRaceError) Error() string {
	if e.Owner == "" {
		return fmt.Sprintf("lost race: task %s is not claimable", e.ID)
	}
	return fmt.Sprintf("lost race: task %s held by %q", e.ID, e.Owner)
}

// Is reports whether target is [ErrLostRace].
func (e *LostRaceError) Is(target error) bool { return target == ErrLostRace }

// AdapterError wraps an adapter-reported or transport failure with a category code.
type AdapterError struct {
	// Category identifies the failure domain (for example, "br_cli", "bd_cli", "tk_cli", "tracker_request", or "tracker_response").
	Category string
	// Cause is the underlying error reported by the subprocess, decoder, or protocol.
	Cause error
}

// Error implements the error interface.
func (e *AdapterError) Error() string {
	return fmt.Sprintf("%s: %v", e.Category, e.Cause)
}

// Unwrap returns the underlying cause for use with [errors.Is] and [errors.As].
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
