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

// cliArgsExtras is a representative Config.CLIArgs value: a flag the adapters
// do not own plus its value.
var cliArgsExtras = []string{"--workspace-flag", "extra-value"}

// fakeCLIEnv points the fake CLI harness at mode and returns the argv log path.
func fakeCLIEnv(t *testing.T, mode string) string {
	t.Helper()
	clearTrackerEnv(t)
	logPath := filepath.Join(t.TempDir(), mode+".log")
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	t.Setenv("TASKSTORE_FAKE_CLI_MODE", mode)
	t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)
	return logPath
}

func findFakeCLICall(t *testing.T, calls [][]string, first string) []string {
	t.Helper()
	for _, argv := range calls {
		if len(argv) > 0 && argv[0] == first {
			return argv
		}
		if len(argv) > 1 && argv[0] == "--readonly" && argv[1] == first {
			return argv
		}
	}
	t.Fatalf("no fake CLI call starting with %q in %v", first, calls)
	return nil
}

func TestCLIArgsAppliedToAdapterArgv(t *testing.T) {
	ctx := context.Background()

	t.Run("br_before_trailing_json", func(t *testing.T) {
		logPath := fakeCLIEnv(t, "br")
		store, err := NewBRSQLite(Config{
			Adapter: AdapterBRSQLite,
			Path:    t.TempDir(),
			Binary:  os.Args[0],
			Actor:   "worker-a",
			Timeout: 10 * time.Second,
			CLIArgs: cliArgsExtras,
		})
		if err != nil {
			t.Fatalf("NewBRSQLite: %v", err)
		}
		if _, err := store.Capabilities(ctx); err != nil {
			t.Fatalf("Capabilities: %v", err)
		}
		if _, err := store.List(ctx, ListQuery{}); err != nil {
			t.Fatalf("List: %v", err)
		}

		calls := readFakeCLILog(t, logPath)
		probe := findFakeCLICall(t, calls, "--version")
		if !slices.Equal(probe, []string{"--version"}) {
			t.Fatalf("br --version probe must stay minimal, got %v", probe)
		}
		list := findFakeCLICall(t, calls, "list")
		want := []string{"list", "--limit", "0", "--actor", "worker-a", "--lock-timeout", "5000", "--workspace-flag", "extra-value", "--json"}
		if !slices.Equal(list, want) {
			t.Fatalf("br list argv = %v, want %v", list, want)
		}
	})

	t.Run("bd_before_trailing_json", func(t *testing.T) {
		logPath := fakeCLIEnv(t, "bd")
		store, err := NewBDDolt(Config{
			Adapter: AdapterBDDolt,
			Path:    t.TempDir(),
			Binary:  os.Args[0],
			Actor:   "worker-bd",
			Timeout: 10 * time.Second,
			CLIArgs: cliArgsExtras,
		})
		if err != nil {
			t.Fatalf("NewBDDolt: %v", err)
		}
		if _, err := store.Capabilities(ctx); err != nil {
			t.Fatalf("Capabilities: %v", err)
		}
		if _, err := store.List(ctx, ListQuery{}); err != nil {
			t.Fatalf("List: %v", err)
		}

		calls := readFakeCLILog(t, logPath)
		probe := findFakeCLICall(t, calls, "--version")
		if !slices.Equal(probe, []string{"--version"}) {
			t.Fatalf("bd --version probe must stay minimal, got %v", probe)
		}
		list := findFakeCLICall(t, calls, "list")
		want := []string{"--readonly", "list", "--limit", "0", "--workspace-flag", "extra-value", "--json", "--actor", "worker-bd"}
		if !slices.Equal(list, want) {
			t.Fatalf("bd list argv = %v, want %v", list, want)
		}
	})

	t.Run("bd_run_raw_appends_at_end", func(t *testing.T) {
		logPath := fakeCLIEnv(t, "bd")
		store, err := NewBDDolt(Config{
			Adapter: AdapterBDDolt,
			Path:    t.TempDir(),
			Binary:  os.Args[0],
			Actor:   "worker-bd",
			Timeout: 10 * time.Second,
			CLIArgs: cliArgsExtras,
		})
		if err != nil {
			t.Fatalf("NewBDDolt: %v", err)
		}
		if _, err := store.List(ctx, ListQuery{IncludeComments: true}); err != nil {
			t.Fatalf("List(IncludeComments): %v", err)
		}

		calls := readFakeCLILog(t, logPath)
		export := findFakeCLICall(t, calls, "export")
		want := []string{"--readonly", "export", "--actor", "worker-bd", "--workspace-flag", "extra-value"}
		if !slices.Equal(export, want) {
			t.Fatalf("bd export argv = %v, want %v", export, want)
		}
	})

	t.Run("tk_appends_at_end", func(t *testing.T) {
		logPath := fakeCLIEnv(t, "tk")
		store, err := NewTK(Config{
			Adapter: AdapterTK,
			Path:    t.TempDir(),
			Binary:  os.Args[0],
			Timeout: 10 * time.Second,
			CLIArgs: cliArgsExtras,
		})
		if err != nil {
			t.Fatalf("NewTK: %v", err)
		}
		if _, err := store.Capabilities(ctx); err != nil {
			t.Fatalf("Capabilities: %v", err)
		}
		if _, err := store.Get(ctx, "tk-open"); err != nil {
			t.Fatalf("Get: %v", err)
		}

		calls := readFakeCLILog(t, logPath)
		probe := findFakeCLICall(t, calls, "help")
		if !slices.Equal(probe, []string{"help"}) {
			t.Fatalf("tk help probe must stay minimal, got %v", probe)
		}
		show := findFakeCLICall(t, calls, "show")
		want := []string{"show", "tk-open", "--workspace-flag", "extra-value"}
		if !slices.Equal(show, want) {
			t.Fatalf("tk show argv = %v, want %v", show, want)
		}
	})
}

func TestCLIArgsEmptyLeavesArgvUnchanged(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name   string
		mode   string
		cliArg []string
	}{{"nil", "br", nil}, {"empty", "br", []string{}}} {
		t.Run("br_"+tc.name, func(t *testing.T) {
			logPath := fakeCLIEnv(t, "br")
			store, err := NewBRSQLite(Config{
				Adapter: AdapterBRSQLite,
				Path:    t.TempDir(),
				Binary:  os.Args[0],
				Actor:   "worker-a",
				Timeout: 10 * time.Second,
				CLIArgs: tc.cliArg,
			})
			if err != nil {
				t.Fatalf("NewBRSQLite: %v", err)
			}
			if _, err := store.List(ctx, ListQuery{}); err != nil {
				t.Fatalf("List: %v", err)
			}
			list := findFakeCLICall(t, readFakeCLILog(t, logPath), "list")
			want := []string{"list", "--limit", "0", "--actor", "worker-a", "--lock-timeout", "5000", "--json"}
			if !slices.Equal(list, want) {
				t.Fatalf("br list argv = %v, want %v", list, want)
			}
		})
	}

	t.Run("bd", func(t *testing.T) {
		logPath := fakeCLIEnv(t, "bd")
		store, err := NewBDDolt(Config{
			Adapter: AdapterBDDolt,
			Path:    t.TempDir(),
			Binary:  os.Args[0],
			Actor:   "worker-bd",
			Timeout: 10 * time.Second,
			CLIArgs: []string{},
		})
		if err != nil {
			t.Fatalf("NewBDDolt: %v", err)
		}
		if _, err := store.List(ctx, ListQuery{}); err != nil {
			t.Fatalf("List: %v", err)
		}
		if _, err := store.List(ctx, ListQuery{IncludeComments: true}); err != nil {
			t.Fatalf("List(IncludeComments): %v", err)
		}
		calls := readFakeCLILog(t, logPath)
		list := findFakeCLICall(t, calls, "list")
		if want := []string{"--readonly", "list", "--limit", "0", "--json", "--actor", "worker-bd"}; !slices.Equal(list, want) {
			t.Fatalf("bd list argv = %v, want %v", list, want)
		}
		export := findFakeCLICall(t, calls, "export")
		if want := []string{"--readonly", "export", "--actor", "worker-bd"}; !slices.Equal(export, want) {
			t.Fatalf("bd export argv = %v, want %v", export, want)
		}
	})

	t.Run("tk", func(t *testing.T) {
		logPath := fakeCLIEnv(t, "tk")
		store, err := NewTK(Config{
			Adapter: AdapterTK,
			Path:    t.TempDir(),
			Binary:  os.Args[0],
			Timeout: 10 * time.Second,
			CLIArgs: nil,
		})
		if err != nil {
			t.Fatalf("NewTK: %v", err)
		}
		if _, err := store.Get(ctx, "tk-open"); err != nil {
			t.Fatalf("Get: %v", err)
		}
		show := findFakeCLICall(t, readFakeCLILog(t, logPath), "show")
		if want := []string{"show", "tk-open"}; !slices.Equal(show, want) {
			t.Fatalf("tk show argv = %v, want %v", show, want)
		}
	})
}

func TestCLIArgsRejectedWhenReadOnly(t *testing.T) {
	constructors := []struct {
		name string
		mode string
		open func(Config) error
	}{
		{"br-sqlite", "br", func(cfg Config) error { _, err := NewBRSQLite(cfg); return err }},
		{"bd-dolt", "bd", func(cfg Config) error { _, err := NewBDDolt(cfg); return err }},
		{"tk", "tk", func(cfg Config) error { _, err := NewTK(cfg); return err }},
	}

	for _, tc := range constructors {
		t.Run(tc.name, func(t *testing.T) {
			logPath := fakeCLIEnv(t, tc.mode)
			err := tc.open(Config{
				Path:     t.TempDir(),
				Binary:   os.Args[0],
				Actor:    "reader",
				Timeout:  10 * time.Second,
				ReadOnly: true,
				CLIArgs:  cliArgsExtras,
			})
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("constructor with ReadOnly+CLIArgs = %v, want ErrInvalidConfig", err)
			}
			if calls := readFakeCLILog(t, logPath); len(calls) != 0 {
				t.Fatalf("rejected constructor spawned subprocesses: %v", calls)
			}
		})
	}
}

func TestCLIArgsRejectsUnsafeElements(t *testing.T) {
	constructors := []struct {
		name string
		mode string
		open func(Config) error
	}{
		{"br-sqlite", "br", func(cfg Config) error { _, err := NewBRSQLite(cfg); return err }},
		{"bd-dolt", "bd", func(cfg Config) error { _, err := NewBDDolt(cfg); return err }},
		{"tk", "tk", func(cfg Config) error { _, err := NewTK(cfg); return err }},
	}

	unsafe := []struct {
		name string
		arg  string
	}{
		{"nul_byte", "--flag\x00value"},
		{"owned_json", "--json"},
		{"owned_actor", "--actor"},
		{"owned_lock_timeout", "--lock-timeout"},
		{"owned_lock_timeout_eq", "--lock-timeout=10000"},
	}

	for _, tc := range constructors {
		for _, bad := range unsafe {
			t.Run(tc.name+"/"+bad.name, func(t *testing.T) {
				logPath := fakeCLIEnv(t, tc.mode)
				err := tc.open(Config{
					Path:    t.TempDir(),
					Binary:  os.Args[0],
					Actor:   "worker",
					Timeout: 10 * time.Second,
					CLIArgs: []string{bad.arg},
				})
				if !errors.Is(err, ErrInvalidConfig) {
					t.Fatalf("constructor with CLIArgs %q = %v, want ErrInvalidConfig", bad.arg, err)
				}
				if calls := readFakeCLILog(t, logPath); len(calls) != 0 {
					t.Fatalf("rejected constructor spawned subprocesses: %v", calls)
				}
			})
		}
	}
}

func TestValidateCLIArgs(t *testing.T) {
	if err := validateCLIArgs(Config{}); err != nil {
		t.Fatalf("nil CLIArgs: %v", err)
	}
	if err := validateCLIArgs(Config{CLIArgs: []string{}}); err != nil {
		t.Fatalf("empty CLIArgs: %v", err)
	}
	if err := validateCLIArgs(Config{ReadOnly: true}); err != nil {
		t.Fatalf("ReadOnly without CLIArgs: %v", err)
	}
	// --readonly and --no-auto-import are added by the adapters themselves
	// (bd prepends --readonly on read-only commands even outside read-only
	// mode), while Config.ReadOnly rejects CLIArgs outright; both forms remain
	// accepted here for compatibility.
	for _, arg := range []string{"--readonly", "--readonly=true", "--no-auto-import", "--no-auto-import=false"} {
		if err := validateCLIArgs(Config{CLIArgs: []string{arg}}); err != nil {
			t.Fatalf("validateCLIArgs(%q) = %v, want nil", arg, err)
		}
	}
	// --lock-timeout is rejected in both the bare and --flag=value forms: br
	// always appends --lock-timeout 5000 and CLI precedence is unverified.
	for _, arg := range []string{"--lock-timeout", "--lock-timeout=10000", "--lock-timeout="} {
		if err := validateCLIArgs(Config{CLIArgs: []string{arg}}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("validateCLIArgs(%q) = %v, want ErrInvalidConfig", arg, err)
		}
	}
	// --json and --actor stay rejected; their = forms are not adapter-owned
	// spellings and remain the caller's responsibility.
	if err := validateCLIArgs(Config{CLIArgs: []string{"--json"}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("validateCLIArgs(--json) = %v, want ErrInvalidConfig", err)
	}
	if err := validateCLIArgs(Config{CLIArgs: []string{"--actor"}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("validateCLIArgs(--actor) = %v, want ErrInvalidConfig", err)
	}
	if err := validateCLIArgs(Config{CLIArgs: []string{"--flag\x00value"}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("validateCLIArgs(NUL) = %v, want ErrInvalidConfig", err)
	}
	if err := validateCLIArgs(Config{ReadOnly: true, CLIArgs: []string{"--readonly"}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("validateCLIArgs(ReadOnly+CLIArgs) = %v, want ErrInvalidConfig", err)
	}
}

// The flags the adapters add only in read-only mode are reachable through
// CLIArgs outside read-only mode, in the documented position.
func TestCLIArgsAllowsReadOnlyModeFlagsOutsideReadOnly(t *testing.T) {
	ctx := context.Background()

	t.Run("br_no_auto_import", func(t *testing.T) {
		logPath := fakeCLIEnv(t, "br")
		store, err := NewBRSQLite(Config{
			Adapter: AdapterBRSQLite,
			Path:    t.TempDir(),
			Binary:  os.Args[0],
			Actor:   "worker-a",
			Timeout: 10 * time.Second,
			CLIArgs: []string{"--no-auto-import"},
		})
		if err != nil {
			t.Fatalf("NewBRSQLite: %v", err)
		}
		if _, err := store.List(ctx, ListQuery{}); err != nil {
			t.Fatalf("List: %v", err)
		}
		list := findFakeCLICall(t, readFakeCLILog(t, logPath), "list")
		want := []string{"list", "--limit", "0", "--actor", "worker-a", "--lock-timeout", "5000", "--no-auto-import", "--json"}
		if !slices.Equal(list, want) {
			t.Fatalf("br list argv = %v, want %v", list, want)
		}
	})

	t.Run("bd_readonly", func(t *testing.T) {
		logPath := fakeCLIEnv(t, "bd")
		store, err := NewBDDolt(Config{
			Adapter: AdapterBDDolt,
			Path:    t.TempDir(),
			Binary:  os.Args[0],
			Actor:   "worker-bd",
			Timeout: 10 * time.Second,
			CLIArgs: []string{"--readonly"},
		})
		if err != nil {
			t.Fatalf("NewBDDolt: %v", err)
		}
		if _, err := store.List(ctx, ListQuery{}); err != nil {
			t.Fatalf("List: %v", err)
		}
		list := findFakeCLICall(t, readFakeCLILog(t, logPath), "list")
		want := []string{"--readonly", "list", "--limit", "0", "--readonly", "--json", "--actor", "worker-bd"}
		if !slices.Equal(list, want) {
			t.Fatalf("bd list argv = %v, want %v", list, want)
		}
	})
}

func TestCLIArgsLoadConfigAndResolveClone(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "taskstore.yaml")
	content := "task_store:\n  adapter: tk\n  cli_args:\n    - --workspace-flag\n    - extra-value\n"
	if err := os.WriteFile(cfgPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if !slices.Equal(cfg.CLIArgs, cliArgsExtras) {
		t.Fatalf("CLIArgs = %v, want %v", cfg.CLIArgs, cliArgsExtras)
	}

	original := []string{"--one"}
	resolved := ResolveConfig(Config{CLIArgs: original})
	original[0] = "--mutated"
	if !slices.Equal(resolved.CLIArgs, []string{"--one"}) {
		t.Fatalf("ResolveConfig did not clone CLIArgs: %v", resolved.CLIArgs)
	}
}
