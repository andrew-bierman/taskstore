//go:build !windows && (aix || solaris || !unix)

package taskstore

import "context"

// acquireBoardClaimLock uses the filesystem fallback on platforms without
// flock or LockFileEx. Stale lock files left by crashed processes are
// reclaimed after boardClaimLockStaleAfter.
func acquireBoardClaimLock(ctx context.Context, path string) (func(), error) {
	return acquireBoardClaimLockFile(ctx, path)
}
