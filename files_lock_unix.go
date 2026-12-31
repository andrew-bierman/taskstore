//go:build unix

package taskstore

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

// lockFilesDir acquires an exclusive advisory lock on <dir>/.lock, held
// until the returned function runs. flock locks are tied to the open file
// description, so the kernel releases the lock if the process crashes.
func lockFilesDir(dir string) (func(), error) {
	lockPath := filepath.Join(dir, ".lock")
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}, nil
}
