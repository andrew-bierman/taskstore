package taskstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"time"
)

const maxOutputBytes = DefaultMaxOutputBytes

// readLimit returns how many bytes to read to tell a response of exactly
// maxBytes from a longer one, without overflowing for a huge maxBytes.
func readLimit(maxBytes int64) int64 {
	if maxBytes == math.MaxInt64 {
		return maxBytes
	}
	return maxBytes + 1
}

type limitedBuffer struct {
	buf         bytes.Buffer
	stream      string
	max         int
	overflowErr error
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if len(p) > b.max-b.buf.Len() {
		if b.overflowErr == nil {
			stream := b.stream
			if stream == "" {
				stream = "output"
			}
			b.overflowErr = fmt.Errorf("%w: %s exceeds %d bytes", ErrOutputLimit, stream, b.max)
		}
		return 0, b.overflowErr
	}
	return b.buf.Write(p)
}

type envPolicy struct {
	explicit []string // non-nil when Config.Env was set
	allow    []string
	scrub    []string
}

func newEnvPolicy(cfg Config) (envPolicy, error) {
	var p envPolicy
	if cfg.Env != nil {
		p.explicit = make([]string, len(cfg.Env))
		for i, entry := range cfg.Env {
			if strings.ContainsRune(entry, 0) {
				return envPolicy{}, fmt.Errorf("%w: env entry must not contain NUL", ErrInvalidConfig)
			}
			k, _, ok := strings.Cut(entry, "=")
			if !ok || k == "" {
				return envPolicy{}, fmt.Errorf("%w: env entry %q must have KEY=VALUE form", ErrInvalidConfig, entry)
			}
			p.explicit[i] = entry
		}
	}
	var err error
	if p.allow, err = validateEnvPatterns("env_allow", cfg.EnvAllow); err != nil {
		return envPolicy{}, err
	}
	if p.scrub, err = validateEnvPatterns("env_scrub", cfg.EnvScrub); err != nil {
		return envPolicy{}, err
	}
	return p, nil
}

func validateEnvPatterns(field string, raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(raw))
	for _, pat := range raw {
		if strings.ContainsRune(pat, 0) {
			return nil, fmt.Errorf("%w: %s pattern must not contain NUL", ErrInvalidConfig, field)
		}
		trimmed := strings.TrimSpace(pat)
		if trimmed == "" {
			return nil, fmt.Errorf("%w: %s pattern must not be empty", ErrInvalidConfig, field)
		}
		if strings.ContainsRune(trimmed, '=') {
			return nil, fmt.Errorf("%w: %s pattern %q must be a variable name or prefix, not KEY=VALUE", ErrInvalidConfig, field, pat)
		}
		if idx := strings.IndexByte(trimmed, '*'); idx != -1 && idx != len(trimmed)-1 {
			return nil, fmt.Errorf("%w: %s pattern %q only supports a trailing '*'", ErrInvalidConfig, field, pat)
		}
		out = append(out, trimmed)
	}
	return out, nil
}

func (p envPolicy) isDefault() bool {
	return p.explicit == nil && len(p.allow) == 0 && len(p.scrub) == 0
}

func (p envPolicy) resolve() []string {
	if p.isDefault() {
		return nil
	}
	var base []string
	if p.explicit != nil {
		base = slices.Clone(p.explicit)
	} else {
		base = os.Environ()
	}
	out := make([]string, 0, len(base))
	for _, entry := range base {
		k, _, ok := strings.Cut(entry, "=")
		if !ok || k == "" {
			continue
		}
		if p.explicit == nil && len(p.allow) > 0 && !matchesAnyEnvPattern(k, p.allow) {
			continue
		}
		if len(p.scrub) > 0 && matchesAnyEnvPattern(k, p.scrub) {
			continue
		}
		out = append(out, entry)
	}
	return out
}

func (p envPolicy) getenv(key string) string {
	if p.isDefault() {
		return os.Getenv(key)
	}
	env := p.resolve()
	val := ""
	for _, entry := range env {
		k, v, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if envKeyEqual(k, key) {
			val = v
		}
	}
	return val
}

func matchesAnyEnvPattern(key string, patterns []string) bool {
	for _, pat := range patterns {
		if strings.HasSuffix(pat, "*") {
			prefix := pat[:len(pat)-1]
			if envKeyHasPrefix(key, prefix) {
				return true
			}
			continue
		}
		if envKeyEqual(key, pat) {
			return true
		}
	}
	return false
}

func envKeyEqual(a, b string) bool {
	if runtime.GOOS == "windows" {
		return strings.EqualFold(a, b)
	}
	return a == b
}

func envKeyHasPrefix(key, prefix string) bool {
	if runtime.GOOS == "windows" {
		return len(key) >= len(prefix) && strings.EqualFold(key[:len(prefix)], prefix)
	}
	return strings.HasPrefix(key, prefix)
}

type subprocessOptions struct {
	dir            string
	env            envPolicy
	maxOutputBytes int
	timeout        time.Duration
}

func runSubprocess(ctx context.Context, dir, bin string, args []string, stdin []byte, timeout time.Duration) ([]byte, []byte, int, error) {
	return runSubprocessWithOptions(ctx, subprocessOptions{
		dir:            dir,
		maxOutputBytes: DefaultMaxOutputBytes,
		timeout:        timeout,
	}, bin, args, stdin)
}

func runSubprocessWithOptions(ctx context.Context, opts subprocessOptions, bin string, args []string, stdin []byte) ([]byte, []byte, int, error) {
	timeout := opts.timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	maxOut := opts.maxOutputBytes
	if maxOut <= 0 {
		maxOut = DefaultMaxOutputBytes
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd := exec.CommandContext(runCtx, bin, args...) // #nosec G204 -- explicit operator config
	cmd.Dir = opts.dir
	if env := opts.env.resolve(); env != nil {
		cmd.Env = env
	}
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	configureProcessGroup(cmd)
	cmd.WaitDelay = time.Second

	stdout := &limitedBuffer{stream: "stdout", max: maxOut}
	stderr := &limitedBuffer{stream: "stderr", max: 1 << 20}
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	err := cmd.Run()
	killProcessGroup(cmd)

	// Wait reports ErrWaitDelay only when the command itself exited 0 but a
	// background process still held its output pipes. The command's work is
	// done and its own output has been read, so that is a success.
	if errors.Is(err, exec.ErrWaitDelay) {
		err = nil
	}

	// A command that finished successfully stays successful even if the context
	// ended while its output was being drained.
	if err != nil && runCtx.Err() != nil {
		err = runCtx.Err()
	} else if stdout.overflowErr != nil {
		err = stdout.overflowErr
	} else if stderr.overflowErr != nil {
		err = stderr.overflowErr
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
