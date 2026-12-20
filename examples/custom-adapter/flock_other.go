//go:build !unix

package main

// atomicClaimSupported is false on non-Unix platforms where this example does
// not implement OS-level cross-process file locking.
const atomicClaimSupported = false

// lockStateFile is a no-op on non-Unix platforms. Production adapters on
// Windows or other non-Unix targets should replace this with platform file
// locking (for example, LockFileEx) or delegate concurrency control to a
// transactional database or API.
func lockStateFile(_ string) (func(), error) {
	return func() {}, nil
}
