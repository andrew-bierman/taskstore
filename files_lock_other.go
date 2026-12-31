//go:build !unix

package taskstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

const noFollowFlag = 0

// lockFilesDir acquires an exclusive lock on <dir>/.lock via O_EXCL creation
// on non-Unix platforms. A lock file left by a crashed holder is stale once
// it is older than the timeout; it is claimed by renaming it aside (only one
// contender wins) so a crash cannot deadlock every later mutation.
func lockFilesDir(ctx context.Context, dir string) (func(), error) {
	lockPath := filepath.Join(dir, ".lock")
	deadline := time.Now().Add(30 * time.Second)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err == nil {
			_ = f.Close()
			return func() { _ = os.Remove(lockPath) }, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, err
		}
		if info, statErr := os.Stat(lockPath); statErr == nil && time.Since(info.ModTime()) > 30*time.Second {
			stale := lockPath + ".stale-" + strconv.Itoa(os.Getpid()) + "-" + strconv.FormatInt(time.Now().UnixNano(), 10)
			if renameErr := os.Rename(lockPath, stale); renameErr == nil {
				_ = os.Remove(stale)
			}
			// Another contender may have won the rename; loop and retry.
			continue
		}
		if time.Now().After(deadline) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}
