package taskstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// brLockTimeoutArgv drives one br Get through the fake CLI and returns the
// recorded argv, failing the test unless exactly one subprocess ran.
func brLockTimeoutArgv(t *testing.T, cfg Config) []string {
	t.Helper()
	clearTrackerEnv(t)
	logPath := filepath.Join(t.TempDir(), "br.log")
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	t.Setenv("TASKSTORE_FAKE_CLI_MODE", "br")
	t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

	cfg.Adapter = AdapterBRSQLite
	cfg.Binary = os.Args[0]
	cfg.Actor = "worker-a"
	cfg.Timeout = 10 * time.Second
	if cfg.Path == "" {
		cfg.Path = t.TempDir()
	}

	store, err := NewBRSQLite(cfg)
	if err != nil {
		t.Fatalf("NewBRSQLite: %v", err)
	}
	if _, err := store.Get(context.Background(), "t-1"); err != nil {
		t.Fatalf("Get: %v", err)
	}
	calls := readFakeCLILog(t, logPath)
	if len(calls) != 1 {
		t.Fatalf("expected exactly 1 br invocation, got %v", calls)
	}
	return calls[0]
}

func TestBRSQLiteLockTimeoutArgv(t *testing.T) {
	tests := []struct {
		name        string
		lockTimeout time.Duration
		readOnly    bool
		want        []string
	}{
		{
			name: "unset keeps the 5s default",
			want: []string{"show", "t-1", "--actor", "worker-a", "--lock-timeout", "5000", "--json"},
		},
		{
			name:        "zero keeps the 5s default",
			lockTimeout: 0,
			want:        []string{"show", "t-1", "--actor", "worker-a", "--lock-timeout", "5000", "--json"},
		},
		{
			name:        "negative keeps the 5s default",
			lockTimeout: -2 * time.Second,
			want:        []string{"show", "t-1", "--actor", "worker-a", "--lock-timeout", "5000", "--json"},
		},
		{
			name:        "configured value is sent as milliseconds",
			lockTimeout: 12 * time.Second,
			want:        []string{"show", "t-1", "--actor", "worker-a", "--lock-timeout", "12000", "--json"},
		},
		{
			name:        "sub-second value truncates to whole milliseconds",
			lockTimeout: 1500 * time.Microsecond,
			want:        []string{"show", "t-1", "--actor", "worker-a", "--lock-timeout", "1", "--json"},
		},
		{
			name:        "absurd value is passed through unchanged",
			lockTimeout: 30 * 24 * time.Hour,
			want:        []string{"show", "t-1", "--actor", "worker-a", "--lock-timeout", "2592000000", "--json"},
		},
		{
			name:        "read-only mode keeps --no-auto-import before the timeout",
			lockTimeout: 12 * time.Second,
			readOnly:    true,
			want:        []string{"show", "t-1", "--actor", "worker-a", "--no-auto-import", "--lock-timeout", "12000", "--json"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := brLockTimeoutArgv(t, Config{BRLockTimeout: tc.lockTimeout, ReadOnly: tc.readOnly})
			if !slices.Equal(got, tc.want) {
				t.Fatalf("argv = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestBRSQLiteLockTimeoutRejectsSubMillisecond(t *testing.T) {
	clearTrackerEnv(t)
	dir := t.TempDir()
	logPath := filepath.Join(dir, "br.log")
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	t.Setenv("TASKSTORE_FAKE_CLI_MODE", "br")
	t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

	_, err := NewBRSQLite(Config{
		Adapter:       AdapterBRSQLite,
		Path:          dir,
		Binary:        os.Args[0],
		Actor:         "worker-a",
		Timeout:       10 * time.Second,
		BRLockTimeout: 500 * time.Microsecond,
	})
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for sub-millisecond br_lock_timeout, got %v", err)
	}
	if calls := readFakeCLILog(t, logPath); len(calls) != 0 {
		t.Fatalf("rejected configuration spawned br subprocesses: %v", calls)
	}
}

func TestBRSQLiteLockTimeoutThroughOpen(t *testing.T) {
	clearTrackerEnv(t)
	dir := t.TempDir()
	logPath := filepath.Join(dir, "br.log")
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	t.Setenv("TASKSTORE_FAKE_CLI_MODE", "br")
	t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

	store, err := Open(Config{
		Adapter:       AdapterBRSQLite,
		Path:          dir,
		Binary:        os.Args[0],
		Actor:         "worker-a",
		Timeout:       10 * time.Second,
		BRLockTimeout: 2500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := store.Get(context.Background(), "t-1"); err != nil {
		t.Fatalf("Get: %v", err)
	}
	calls := readFakeCLILog(t, logPath)
	want := []string{"show", "t-1", "--actor", "worker-a", "--lock-timeout", "2500", "--json"}
	if len(calls) != 1 || !slices.Equal(calls[0], want) {
		t.Fatalf("argv = %v, want %v", calls, want)
	}
}

func TestBRSQLiteLockTimeoutWithCLIArgs(t *testing.T) {
	t.Run("cli_args_sit_between_the_timeout_and_json", func(t *testing.T) {
		got := brLockTimeoutArgv(t, Config{
			BRLockTimeout: 12 * time.Second,
			CLIArgs:       []string{"--verbose", "--no-auto-import"},
		})
		want := []string{
			"show", "t-1", "--actor", "worker-a",
			"--lock-timeout", "12000",
			"--verbose", "--no-auto-import",
			"--json",
		}
		if !slices.Equal(got, want) {
			t.Fatalf("argv = %v, want %v", got, want)
		}
	})

	t.Run("default_timeout_still_applies_with_cli_args", func(t *testing.T) {
		got := brLockTimeoutArgv(t, Config{CLIArgs: []string{"--verbose"}})
		want := []string{"show", "t-1", "--actor", "worker-a", "--lock-timeout", "5000", "--verbose", "--json"}
		if !slices.Equal(got, want) {
			t.Fatalf("argv = %v, want %v", got, want)
		}
	})

	for _, bad := range []string{"--lock-timeout", "--lock-timeout=9000", "--json", "--actor"} {
		t.Run("rejects_owned_flag_"+bad, func(t *testing.T) {
			clearTrackerEnv(t)
			dir := t.TempDir()
			logPath := filepath.Join(dir, "br.log")
			t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
			t.Setenv("TASKSTORE_FAKE_CLI_MODE", "br")
			t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

			_, err := NewBRSQLite(Config{
				Adapter:       AdapterBRSQLite,
				Path:          dir,
				Binary:        os.Args[0],
				Actor:         "worker-a",
				Timeout:       10 * time.Second,
				BRLockTimeout: 12 * time.Second,
				CLIArgs:       []string{"--verbose", bad},
			})
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("CLIArgs containing %q with a valid BRLockTimeout: expected ErrInvalidConfig, got %v", bad, err)
			}
			if calls := readFakeCLILog(t, logPath); len(calls) != 0 {
				t.Fatalf("rejected configuration spawned br subprocesses: %v", calls)
			}
		})
	}
}

func TestBRSQLiteLockTimeoutFromConfigFile(t *testing.T) {
	t.Run("yaml_duration", func(t *testing.T) {
		cfgPath := filepath.Join(t.TempDir(), "taskstore.yaml")
		content := "task_store:\n  br_lock_timeout: 12s\n"
		if err := os.WriteFile(cfgPath, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(cfgPath)
		if err != nil {
			t.Fatalf("LoadConfig YAML failed: %v", err)
		}
		if cfg.BRLockTimeout != 12*time.Second {
			t.Fatalf("BRLockTimeout = %v, want %v", cfg.BRLockTimeout, 12*time.Second)
		}
	})

	t.Run("json_nanoseconds", func(t *testing.T) {
		cfgPath := filepath.Join(t.TempDir(), "taskstore.json")
		content := `{"task_store":{"br_lock_timeout":12000000000}}`
		if err := os.WriteFile(cfgPath, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(cfgPath)
		if err != nil {
			t.Fatalf("LoadConfig JSON failed: %v", err)
		}
		if cfg.BRLockTimeout != 12*time.Second {
			t.Fatalf("BRLockTimeout = %v, want %v", cfg.BRLockTimeout, 12*time.Second)
		}
	})

	t.Run("unset_stays_zero", func(t *testing.T) {
		cfgPath := filepath.Join(t.TempDir(), "taskstore.yaml")
		if err := os.WriteFile(cfgPath, []byte("task_store:\n  actor: worker-a\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(cfgPath)
		if err != nil {
			t.Fatalf("LoadConfig YAML failed: %v", err)
		}
		if cfg.BRLockTimeout != 0 {
			t.Fatalf("BRLockTimeout = %v, want 0", cfg.BRLockTimeout)
		}
	})
}
