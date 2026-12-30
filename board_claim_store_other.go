//go:build !unix

package taskstore

import (
	"context"
	"errors"
	"os"
	"time"
)

// acquireBoardClaimLock uses an exclusive sidecar lock file on platforms
// without flock. The lock file is removed on unlock.
func acquireBoardClaimLock(ctx context.Context, path string) (func(), error) {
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
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
	}
}
