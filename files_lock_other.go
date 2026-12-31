//go:build !unix

package taskstore

import (
	"errors"
	"os"
	"path/filepath"
	"time"
)

// lockFilesDir acquires an exclusive lock on <dir>/.lock via O_EXCL creation
// on non-Unix platforms, spinning until it is free.
func lockFilesDir(dir string) (func(), error) {
	lockPath := filepath.Join(dir, ".lock")
	deadline := time.Now().Add(30 * time.Second)
	for {
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err == nil {
			_ = f.Close()
			return func() { _ = os.Remove(lockPath) }, nil
		}
		if !errors.Is(err, os.ErrExist) || time.Now().After(deadline) {
			return nil, err
		}
		time.Sleep(5 * time.Millisecond)
	}
}
