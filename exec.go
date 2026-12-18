package taskstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"time"
)

const maxOutputBytes = 16 << 20

type limitedBuffer struct {
	buf bytes.Buffer
	max int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if len(p) > b.max-b.buf.Len() {
		return 0, fmt.Errorf("subprocess output exceeds %d bytes", b.max)
	}
	return b.buf.Write(p)
}

func runSubprocess(ctx context.Context, dir, bin string, args []string, stdin []byte, timeout time.Duration) ([]byte, []byte, int, error) {
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd := exec.CommandContext(runCtx, bin, args...) // #nosec G204 -- explicit operator config
	cmd.Dir = dir
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	configureProcessGroup(cmd)
	cmd.WaitDelay = time.Second

	stdout := &limitedBuffer{max: maxOutputBytes}
	stderr := &limitedBuffer{max: 1 << 20}
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	err := cmd.Run()
	killProcessGroup(cmd)

	if runCtx.Err() != nil {
		err = runCtx.Err()
	}

	exitCode := 0
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			exitCode = -1
		}
	}
	return stdout.buf.Bytes(), stderr.buf.Bytes(), exitCode, err
}
