//go:build windows

package taskstore

import (
	"context"
	"errors"
	"os"
	"syscall"
	"time"
	"unsafe"
)

var (
	boardClaimKernel32         = syscall.NewLazyDLL("kernel32.dll")
	boardClaimLockFileEx       = boardClaimKernel32.NewProc("LockFileEx")
	boardClaimUnlockFileEx     = boardClaimKernel32.NewProc("UnlockFileEx")
	boardClaimErrLockViolation = syscall.Errno(33) // ERROR_LOCK_VIOLATION
)

const (
	boardClaimLockfileFailImmediately = 0x00000001
	boardClaimLockfileExclusiveLock   = 0x00000002
)

// acquireBoardClaimLock takes an exclusive LockFileEx lock on a sidecar file.
// The Windows kernel releases the lock automatically if the process exits
// unexpectedly, matching flock behavior on Unix.
func acquireBoardClaimLock(ctx context.Context, path string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	var overlapped syscall.Overlapped
	for {
		r1, _, callErr := boardClaimLockFileEx.Call(
			f.Fd(),
			uintptr(boardClaimLockfileExclusiveLock|boardClaimLockfileFailImmediately),
			0,
			1,
			0,
			uintptr(unsafe.Pointer(&overlapped)),
		)
		if r1 != 0 {
			return func() {
				_, _, _ = boardClaimUnlockFileEx.Call(
					f.Fd(),
					0,
					1,
					0,
					uintptr(unsafe.Pointer(&overlapped)),
				)
				_ = f.Close()
			}, nil
		}
		if !errors.Is(callErr, boardClaimErrLockViolation) && !errors.Is(callErr, syscall.ERROR_IO_PENDING) {
			_ = f.Close()
			if callErr == nil {
				callErr = errors.New("LockFileEx failed")
			}
			return nil, callErr
		}
		select {
		case <-ctx.Done():
			_ = f.Close()
			return nil, ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
	}
}
