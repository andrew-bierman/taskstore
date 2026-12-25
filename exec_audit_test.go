package taskstore

import (
	"bytes"
	"context"
	"errors"
	"os/exec"
	"testing"
	"time"
)

func requireExecAuditShell(t *testing.T) string {
	t.Helper()
	if !supportsProcessGroupKill {
		t.Skip("needs process groups")
	}
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("sh not found")
	}
	return sh
}

// A command that exits 0 has done its work. A background process it left
// holding the output pipes must not turn that into a failure.
func TestExecAuditSuccessWithLingeringGrandchild(t *testing.T) {
	sh := requireExecAuditShell(t)
	for name, timeout := range map[string]time.Duration{
		"within_timeout":         20 * time.Second,
		"timeout_while_draining": 500 * time.Millisecond,
	} {
		t.Run(name, func(t *testing.T) {
			start := time.Now()
			stdout, _, code, err := runSubprocess(context.Background(), t.TempDir(), sh,
				[]string{"-c", "sleep 30 & echo done"}, nil, timeout)
			if err != nil || code != 0 || string(stdout) != "done\n" {
				t.Fatalf("got stdout=%q code=%d err=%v, want success", stdout, code, err)
			}
			if d := time.Since(start); d > 10*time.Second {
				t.Fatalf("took %v", d)
			}
		})
	}
}

func TestExecAuditFailureClassification(t *testing.T) {
	sh := requireExecAuditShell(t)
	run := func(script string, stdin []byte) (int, error) {
		_, _, code, err := runSubprocess(context.Background(), t.TempDir(), sh, []string{"-c", script}, stdin, 20*time.Second)
		return code, err
	}
	var exitErr *exec.ExitError
	if code, err := run("sleep 30 & exit 3", nil); code != 3 || !errors.As(err, &exitErr) {
		t.Errorf("exit 3 with lingering grandchild: code=%d err=%v", code, err)
	}
	if code, err := run("kill -9 $$", nil); code != -1 || !errors.As(err, &exitErr) || errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("self-SIGKILL: code=%d err=%v", code, err)
	}
	// The child never reads a request larger than the pipe buffer.
	if code, err := run("exit 0", bytes.Repeat([]byte("x"), 4<<20)); code != 0 || err != nil {
		t.Errorf("unread stdin: code=%d err=%v", code, err)
	}
}
