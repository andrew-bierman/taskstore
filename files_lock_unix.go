//go:build unix

package taskstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

const noFollowFlag = syscall.O_NOFOLLOW

// lockFilesDir acquires an exclusive advisory lock on <dir>/.lock, held
// until the returned function runs. flock locks are tied to the open file
// description, so the kernel releases the lock if the process crashes.
// O_NOFOLLOW refuses a pre-planted symlink at .lock.
func lockFilesDir(ctx context.Context, dir string) (func(), error) {
	lockPath := filepath.Join(dir, ".lock")
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR|noFollowFlag, 0o600)
	if err != nil {
		return nil, err
	}
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EINTR) && !errors.Is(err, syscall.EWOULDBLOCK) {
			_ = f.Close()
			return nil, err
		}
		select {
		case <-ctx.Done():
			_ = f.Close()
			return nil, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}, nil
}
