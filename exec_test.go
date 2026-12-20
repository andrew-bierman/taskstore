package taskstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const execHelperFlag = "--taskstore-exec-helper"

func runExecHelper(args []string) int {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "missing exec helper mode")
		return 2
	}
	switch args[0] {
	case "dump-env":
		for _, kv := range os.Environ() {
			fmt.Fprintln(os.Stdout, kv)
		}
		return 0

	case "echo":
		in, err := io.ReadAll(os.Stdin)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		stderrMsg := ""
		if len(args) > 1 {
			stderrMsg = args[1]
		}
		exitCode := 0
		if len(args) > 2 {
			code, err := strconv.Atoi(args[2])
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				return 2
			}
			exitCode = code
		}
		fmt.Fprintf(os.Stdout, "stdout:%s", string(in))
		if stderrMsg != "" {
			fmt.Fprint(os.Stderr, stderrMsg)
		}
		return exitCode

	case "sleep":
		if len(args) > 1 && args[1] != "" {
			_ = os.WriteFile(args[1], []byte("ready"), 0o600)
		}
		time.Sleep(30 * time.Second)
		return 0

	case "spawn-child-and-sleep":
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, "missing pid file path")
			return 2
		}
		pidPath := args[1]
		child := exec.Command(os.Args[0], execHelperFlag, "sleep")
		// Keep stdout/stderr inherited so an unkilled grandchild holds pipe FDs open.
		child.Stdout = os.Stdout
		child.Stderr = os.Stderr
		if err := child.Start(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		tmpPath := pidPath + ".tmp"
		if err := os.WriteFile(tmpPath, []byte(strconv.Itoa(child.Process.Pid)), 0o600); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		if err := os.Rename(tmpPath, pidPath); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		time.Sleep(30 * time.Second)
		return 0

	case "flood-stdout", "flood-stderr":
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, "missing byte count")
			return 2
		}
		total, err := strconv.Atoi(args[1])
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		dst := os.Stdout
		if args[0] == "flood-stderr" {
			dst = os.Stderr
		}
		chunk := bytes.Repeat([]byte("a"), 32*1024)
		for rem := total; rem > 0; {
			n := len(chunk)
			if rem < n {
				n = rem
			}
			if _, err := dst.Write(chunk[:n]); err != nil {
				return 0
			}
			rem -= n
		}
		return 0

	default:
		fmt.Fprintf(os.Stderr, "unknown exec helper mode %q\n", args[0])
		return 2
	}
}

func TestLimitedBuffer(t *testing.T) {
	t.Run("within_cap_and_exact_cap", func(t *testing.T) {
		b := &limitedBuffer{max: 10}
		n, err := b.Write([]byte("hello"))
		if err != nil || n != 5 {
			t.Fatalf("first Write = (%d, %v), want (5, nil)", n, err)
		}
		n, err = b.Write([]byte("world"))
		if err != nil || n != 5 {
			t.Fatalf("second Write exact cap = (%d, %v), want (5, nil)", n, err)
		}
		if got := b.buf.String(); got != "helloworld" {
			t.Fatalf("buf = %q, want %q", got, "helloworld")
		}
	})

	t.Run("overflow_returns_error_and_preserves_prior_bytes", func(t *testing.T) {
		b := &limitedBuffer{max: 8}
		if _, err := b.Write([]byte("12345")); err != nil {
			t.Fatalf("initial Write: %v", err)
		}
		n, err := b.Write([]byte("6789"))
		if err == nil || !strings.Contains(err.Error(), "exceeds 8 bytes") {
			t.Fatalf("overflow Write = (%d, %v), want error containing 'exceeds 8 bytes'", n, err)
		}
		if n != 0 {
			t.Fatalf("overflow Write returned n=%d, want 0", n)
		}
		if got := b.buf.String(); got != "12345" {
			t.Fatalf("buf modified on overflow: got %q, want %q", got, "12345")
		}
	})
}

func TestRunSubprocessCaptureAndExitCode(t *testing.T) {
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	dir := t.TempDir()

	t.Run("success_captures_stdout_and_stderr", func(t *testing.T) {
		stdout, stderr, code, err := runSubprocess(
			context.Background(),
			dir,
			os.Args[0],
			[]string{execHelperFlag, "echo", "warning-line", "0"},
			[]byte("hello-stdin"),
			5*time.Second,
		)
		if err != nil {
			t.Fatalf("runSubprocess failed: %v", err)
		}
		if code != 0 {
			t.Fatalf("exitCode = %d, want 0", code)
		}
		if string(stdout) != "stdout:hello-stdin" {
			t.Fatalf("stdout = %q, want %q", string(stdout), "stdout:hello-stdin")
		}
		if string(stderr) != "warning-line" {
			t.Fatalf("stderr = %q, want %q", string(stderr), "warning-line")
		}
	})

	t.Run("nonzero_exit_code_extraction", func(t *testing.T) {
		stdout, stderr, code, err := runSubprocess(
			context.Background(),
			dir,
			os.Args[0],
			[]string{execHelperFlag, "echo", "boom-stderr", "13"},
			[]byte("partial"),
			5*time.Second,
		)
		if err == nil {
			t.Fatal("expected error for non-zero exit")
		}
		if code != 13 {
			t.Fatalf("exitCode = %d, want 13", code)
		}
		if string(stdout) != "stdout:partial" {
			t.Fatalf("stdout = %q, want %q", string(stdout), "stdout:partial")
		}
		if string(stderr) != "boom-stderr" {
			t.Fatalf("stderr = %q, want %q", string(stderr), "boom-stderr")
		}
	})
}

func TestRunSubprocessTimeoutAndProcessGroupCleanup(t *testing.T) {
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "grandchild.pid")

	args := []string{execHelperFlag, "sleep"}
	if supportsProcessGroupKill {
		args = []string{execHelperFlag, "spawn-child-and-sleep", pidFile}
	}

	start := time.Now()
	_, _, code, err := runSubprocess(
		context.Background(),
		dir,
		os.Args[0],
		args,
		nil,
		1*time.Second,
	)
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got err=%v (code=%d)", err, code)
	}
	if code != -1 {
		t.Fatalf("exitCode = %d, want -1 on timeout", code)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("runSubprocess hung for %v waiting on child process group", elapsed)
	}

	if supportsProcessGroupKill {
		rawPID, readErr := os.ReadFile(pidFile)
		if readErr != nil {
			t.Fatalf("expected grandchild pid file to be written before timeout: %v", readErr)
		}
		pid, convErr := strconv.Atoi(strings.TrimSpace(string(rawPID)))
		if convErr != nil || pid <= 0 {
			t.Fatalf("invalid grandchild pid %q: %v", string(rawPID), convErr)
		}
		deadline := time.Now().Add(2 * time.Second)
		for processExists(pid) && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if processExists(pid) {
			t.Fatalf("grandchild process %d is still alive after process-group kill", pid)
		}
	}
}

func TestRunSubprocessCallerContextCancel(t *testing.T) {
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	dir := t.TempDir()
	readyFile := filepath.Join(dir, "ready")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	defer func() {
		close(done)
		wg.Wait()
	}()

	go func() {
		defer wg.Done()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(readyFile); err == nil {
				cancel()
				return
			}
			select {
			case <-done:
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
		cancel()
	}()

	start := time.Now()
	_, _, code, err := runSubprocess(
		ctx,
		dir,
		os.Args[0],
		[]string{execHelperFlag, "sleep", readyFile},
		nil,
		10*time.Second,
	)
	elapsed := time.Since(start)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got err=%v (code=%d)", err, code)
	}
	if code != -1 {
		t.Fatalf("exitCode = %d, want -1 on cancel", code)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("runSubprocess took %v after context cancel", elapsed)
	}
}

func TestRunSubprocessOutputCaps(t *testing.T) {
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	dir := t.TempDir()

	t.Run("stdout_cap_enforced", func(t *testing.T) {
		stdout, _, _, err := runSubprocess(
			context.Background(),
			dir,
			os.Args[0],
			[]string{execHelperFlag, "flood-stdout", strconv.Itoa(maxOutputBytes + 64*1024)},
			nil,
			10*time.Second,
		)
		if err == nil {
			t.Fatal("expected error when stdout exceeds maxOutputBytes")
		}
		if errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("stdout cap test timed out instead of hitting cap: %v", err)
		}
		if !strings.Contains(err.Error(), "exceeds") && !strings.Contains(err.Error(), "broken pipe") {
			t.Fatalf("unexpected stdout cap error: %v", err)
		}
		if len(stdout) > maxOutputBytes || len(stdout) < maxOutputBytes-64*1024 {
			t.Fatalf("captured stdout %d bytes outside expected cap range [%d, %d]", len(stdout), maxOutputBytes-64*1024, maxOutputBytes)
		}
	})

	t.Run("stderr_cap_enforced", func(t *testing.T) {
		const stderrCap = 1 << 20
		_, stderr, _, err := runSubprocess(
			context.Background(),
			dir,
			os.Args[0],
			[]string{execHelperFlag, "flood-stderr", strconv.Itoa(stderrCap + 64*1024)},
			nil,
			10*time.Second,
		)
		if err == nil {
			t.Fatal("expected error when stderr exceeds 1 MiB cap")
		}
		if errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("stderr cap test timed out instead of hitting cap: %v", err)
		}
		if !strings.Contains(err.Error(), "exceeds") && !strings.Contains(err.Error(), "broken pipe") {
			t.Fatalf("unexpected stderr cap error: %v", err)
		}
		if len(stderr) > stderrCap || len(stderr) < stderrCap-64*1024 {
			t.Fatalf("captured stderr %d bytes outside expected cap range [%d, %d]", len(stderr), stderrCap-64*1024, stderrCap)
		}
	})
}

func TestRunSubprocessConcurrentRace(t *testing.T) {
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	dir := t.TempDir()

	const workers = 10
	var wg sync.WaitGroup
	errs := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			payload := fmt.Sprintf("worker-%d-payload", idx)
			stderrWant := fmt.Sprintf("err-%d", idx)
			wantCode := idx % 3
			stdout, stderr, code, err := runSubprocess(
				context.Background(),
				dir,
				os.Args[0],
				[]string{execHelperFlag, "echo", stderrWant, strconv.Itoa(wantCode)},
				[]byte(payload),
				10*time.Second,
			)
			if wantCode == 0 && err != nil {
				errs <- fmt.Errorf("worker %d unexpected err: %v", idx, err)
				return
			}
			if wantCode != 0 && err == nil {
				errs <- fmt.Errorf("worker %d expected err for exit %d", idx, wantCode)
				return
			}
			if code != wantCode {
				errs <- fmt.Errorf("worker %d exitCode=%d want %d", idx, code, wantCode)
				return
			}
			if string(stdout) != "stdout:"+payload {
				errs <- fmt.Errorf("worker %d stdout=%q want %q", idx, string(stdout), "stdout:"+payload)
				return
			}
			if string(stderr) != stderrWant {
				errs <- fmt.Errorf("worker %d stderr=%q want %q", idx, string(stderr), stderrWant)
				return
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
