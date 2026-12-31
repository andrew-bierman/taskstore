package taskstore

import (
	"context"
	"errors"
	"os"
	"time"
)

// boardClaimLockStaleAfter bounds how long a fallback O_EXCL lock file may
// exist before it is assumed to belong to a crashed process and reclaimed.
const boardClaimLockStaleAfter = 30 * time.Second

// acquireBoardClaimLockFile implements the non-OS-locking fallback. It creates
// an exclusive sidecar file and removes it on unlock. A lock file older than
// boardClaimLockStaleAfter is treated as stale so a crash cannot deadlock the
// store forever.
func acquireBoardClaimLockFile(ctx context.Context, path string) (func(), error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err == nil {
			_ = f.Close()
			return func() { _ = os.Remove(path) }, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, err
		}
		info, statErr := os.Stat(path)
		if statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			return nil, statErr
		}
		if time.Since(info.ModTime()) >= boardClaimLockStaleAfter {
			if rmErr := os.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return nil, rmErr
			}
			continue
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
	}
}
