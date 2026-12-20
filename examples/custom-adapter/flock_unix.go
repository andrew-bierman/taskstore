//go:build unix

package main

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

// atomicClaimSupported is true on Unix because lockStateFile serializes
// loadState -> mutate -> saveState across processes with flock(2).
const atomicClaimSupported = true

// lockStateFile acquires an exclusive advisory lock on a sidecar file
// (path + ".lock"). Because flock(2) locks are tied to the open file
// description, the kernel releases the lock automatically if the process
// crashes or receives SIGKILL.
func lockStateFile(path string) (func(), error) {
	lockPath := path + ".lock"
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o755); err != nil {
		return nil, err
	}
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
