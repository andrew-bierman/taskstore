package taskstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestReadOnlyBlocksAllMutationsAcrossAllAdapters(t *testing.T) {
	ctx := context.Background()

	assertAllMutationsReadOnly := func(t *testing.T, store TaskStore) {
		t.Helper()
		title := "renamed"
		status := StatusClosed
		cases := []struct {
			name string
			call func() error
		}{
			{"Create", func() error { _, err := store.Create(ctx, CreateInput{Title: "New"}); return err }},
			{"Update_populated", func() error { _, err := store.Update(ctx, "t-1", UpdateInput{Title: &title}); return err }},
			{"Update_noop", func() error { _, err := store.Update(ctx, "t-1", UpdateInput{}); return err }},
			{"Update_status", func() error { _, err := store.Update(ctx, "t-1", UpdateInput{Status: &status}); return err }},
			{"Claim", func() error { _, err := store.Claim(ctx, "t-1"); return err }},
			{"Release", func() error { return store.Release(ctx, "t-1") }},
			{"Heartbeat", func() error { return store.Heartbeat(ctx, "t-1") }},
			{"Close", func() error { return store.Close(ctx, "t-1", CloseInput{Reason: "done"}) }},
			{"AddDependency", func() error { return store.AddDependency(ctx, "t-1", "t-2") }},
			{"RemoveDependency", func() error { return store.RemoveDependency(ctx, "t-1", "t-2") }},
			{"AddLabel", func() error { return store.AddLabel(ctx, "t-1", "urgent") }},
			{"RemoveLabel", func() error { return store.RemoveLabel(ctx, "t-1", "urgent") }},
			{"AddComment", func() error { return store.AddComment(ctx, "t-1", "note") }},
			{"SetMetadata", func() error { return store.SetMetadata(ctx, "t-1", "k", "v") }},
		}
		for _, tc := range cases {
			if err := tc.call(); !errors.Is(err, ErrReadOnly) {
				t.Errorf("%s on ReadOnly store: got %v, want ErrReadOnly", tc.name, err)
			}
		}
	}

	t.Run("br-sqlite", func(t *testing.T) {
		clearTrackerEnv(t)
		dir := t.TempDir()
		logPath := filepath.Join(dir, "br.log")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_MODE", "br")
		t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

		store, err := Open(Config{
			Adapter:  AdapterBRSQLite,
			Path:     dir,
			Binary:   os.Args[0],
			Actor:    "reader",
			ReadOnly: true,
			Timeout:  10 * time.Second,
		})
		if err != nil {
			t.Fatalf("Open br-sqlite ReadOnly: %v", err)
		}

		assertAllMutationsReadOnly(t, store)
		if calls := readFakeCLILog(t, logPath); len(calls) != 0 {
			t.Fatalf("ReadOnly mutations spawned br subprocesses: %v", calls)
		}

		// Reads succeed and pass --no-auto-import.
		if _, err := store.List(ctx, ListQuery{}); err != nil {
			t.Fatalf("ReadOnly br List: %v", err)
		}
		calls := readFakeCLILog(t, logPath)
		if len(calls) != 1 || !slices.Contains(calls[0], "--no-auto-import") {
			t.Fatalf("expected br List to pass --no-auto-import, calls=%v", calls)
		}
	})

	t.Run("bd-dolt", func(t *testing.T) {
		clearTrackerEnv(t)
		dir := t.TempDir()
		logPath := filepath.Join(dir, "bd.log")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_MODE", "bd")
		t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

		store, err := Open(Config{
			Adapter:  AdapterBDDolt,
			Path:     dir,
			Binary:   os.Args[0],
			Actor:    "reader",
			ReadOnly: true,
			Timeout:  10 * time.Second,
		})
		if err != nil {
			t.Fatalf("Open bd-dolt ReadOnly: %v", err)
		}

		assertAllMutationsReadOnly(t, store)
		if calls := readFakeCLILog(t, logPath); len(calls) != 0 {
			t.Fatalf("ReadOnly mutations spawned bd subprocesses: %v", calls)
		}

		// Reads succeed and prepend --readonly (without duplicating on export).
		if _, err := store.List(ctx, ListQuery{}); err != nil {
			t.Fatalf("ReadOnly bd List: %v", err)
		}
		if _, err := store.List(ctx, ListQuery{IncludeComments: true}); err != nil {
			t.Fatalf("ReadOnly bd List(IncludeComments): %v", err)
		}
		if _, err := store.Get(ctx, "t-open"); err != nil {
			t.Fatalf("ReadOnly bd Get: %v", err)
		}
		calls := readFakeCLILog(t, logPath)
		if len(calls) != 3 {
			t.Fatalf("expected 3 bd read calls, got %v", calls)
		}
		for i, argv := range calls {
			if len(argv) < 2 || argv[0] != "--readonly" {
				t.Fatalf("bd call %d missing leading --readonly: %v", i, argv)
			}
			if argv[1] == "--readonly" {
				t.Fatalf("bd call %d duplicated --readonly: %v", i, argv)
			}
		}
	})

	t.Run("tk", func(t *testing.T) {
		clearTrackerEnv(t)
		dir := t.TempDir()
		logPath := filepath.Join(dir, "tk.log")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_FAKE_CLI_MODE", "tk")
		t.Setenv("TASKSTORE_FAKE_CLI_LOG", logPath)

		store, err := Open(Config{
			Adapter:  AdapterTK,
			Path:     dir,
			Binary:   os.Args[0],
			ReadOnly: true,
			Timeout:  10 * time.Second,
		})
		if err != nil {
			t.Fatalf("Open tk ReadOnly: %v", err)
		}

		assertAllMutationsReadOnly(t, store)
		if calls := readFakeCLILog(t, logPath); len(calls) != 0 {
			t.Fatalf("ReadOnly mutations spawned tk subprocesses: %v", calls)
		}
		if _, err := store.List(ctx, ListQuery{}); err != nil {
			t.Fatalf("ReadOnly tk List: %v", err)
		}
	})

	t.Run("command", func(t *testing.T) {
		dir := t.TempDir()
		statePath := filepath.Join(dir, "cmd-state.json")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")

		store, err := Open(Config{
			Adapter:  AdapterCommand,
			Path:     dir,
			Command:  []string{os.Args[0], commandHelperFlag, "state", statePath},
			Actor:    "reader",
			ReadOnly: true,
			Timeout:  10 * time.Second,
		})
		if err != nil {
			t.Fatalf("Open command ReadOnly: %v", err)
		}

		assertAllMutationsReadOnly(t, store)
		// Verify no state file was created by any blocked mutation.
		if _, err := os.Stat(statePath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("ReadOnly command mutations unexpectedly invoked helper (stat err=%v)", err)
		}
		if _, err := store.List(ctx, ListQuery{}); err != nil {
			t.Fatalf("ReadOnly command List: %v", err)
		}
	})

	t.Run("omnigent", func(t *testing.T) {
		store, err := NewOmnigent(Config{ReadOnly: true, Actor: "reader", Omnigent: &OmnigentConfig{URL: "http://127.0.0.1:1", ProjectID: "p"}})
		if err != nil {
			t.Fatal(err)
		}
		assertAllMutationsReadOnly(t, store)
	})

	t.Run("gh-projects", func(t *testing.T) {
		runner := &fakeGHProjectsRunner{}
		store, err := NewGHProjects(Config{ReadOnly: true, Actor: "reader", GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1, Runner: runner}})
		if err != nil {
			t.Fatal(err)
		}
		assertAllMutationsReadOnly(t, store)
		if len(runner.calls) != 0 {
			t.Fatalf("ReadOnly mutations ran gh: %q", runner.calls)
		}
	})

	t.Run("board", func(t *testing.T) {
		mem := newMemBoardBackend()
		store, err := NewBoardWithBackend(mem.forActor("reader"), Config{
			Actor:    "reader",
			ReadOnly: true,
			Board:    &BoardConfig{Channel: "tasks"},
		})
		if err != nil {
			t.Fatalf("NewBoardWithBackend ReadOnly: %v", err)
		}

		assertAllMutationsReadOnly(t, store)
		if _, err := store.List(ctx, ListQuery{}); err != nil {
			t.Fatalf("ReadOnly board List: %v", err)
		}
	})
}

func TestReadOnlySubcommandAllowLists(t *testing.T) {
	// br allow-list defense in depth
	for _, args := range [][]string{
		{"list", "--limit", "0"},
		{"ready"},
		{"show", "t-1"},
		{"where"},
		{"dep", "list", "t-1"},
		{"comments", "list", "t-1"},
		{"sync", "--status"},
	} {
		if !isBRReadOnlyArgs(args) {
			t.Errorf("isBRReadOnlyArgs(%v) = false, want true", args)
		}
	}
	for _, args := range [][]string{
		nil,
		{"create", "x"},
		{"update", "t-1"},
		{"close", "t-1"},
		{"dep", "add", "t-1", "t-2"},
		{"dep", "remove", "t-1", "t-2"},
		{"comments", "add", "t-1", "hi"},
		{"label", "add", "t-1", "x"},
		{"sync", "--flush-only"},
		{"sync", "--import-only"},
		{"sync", "--status", "--flush-only"},
	} {
		if isBRReadOnlyArgs(args) {
			t.Errorf("isBRReadOnlyArgs(%v) = true, want false", args)
		}
	}

	// bd allow-list defense in depth
	for _, args := range [][]string{
		{"list", "--limit", "0", "--json"},
		{"--readonly", "export"},
		{"ready", "--json"},
		{"show", "t-1", "--json"},
		{"dep", "list", "t-1", "--json"},
		{"comments", "t-1", "--json"},
	} {
		if !isBDReadOnlyArgs(args) {
			t.Errorf("isBDReadOnlyArgs(%v) = false, want true", args)
		}
	}
	for _, args := range [][]string{
		nil,
		{"create", "x"},
		{"update", "t-1"},
		{"close", "t-1"},
		{"dep", "add", "t-1", "t-2"},
		{"comments", "add", "t-1", "hi"},
		{"comments", "t-1", "extra"},
		{"comments", "--help"},
		{"export", "-o", "out.jsonl"},
		{"label", "add", "t-1", "x"},
	} {
		if isBDReadOnlyArgs(args) {
			t.Errorf("isBDReadOnlyArgs(%v) = true, want false", args)
		}
	}

	// tk allow-list defense in depth
	for _, args := range [][]string{{"help"}, {"ready"}, {"blocked"}, {"closed"}, {"show", "tk-1"}} {
		if !isTKReadOnlyArgs(args) {
			t.Errorf("isTKReadOnlyArgs(%v) = false, want true", args)
		}
	}
	for _, args := range [][]string{nil, {"create", "x"}, {"start", "tk-1"}, {"close", "tk-1"}, {"dep", "a", "b"}, {"add-note", "a", "hi"}} {
		if isTKReadOnlyArgs(args) {
			t.Errorf("isTKReadOnlyArgs(%v) = true, want false", args)
		}
	}

	// command allow-list defense in depth
	for _, m := range []string{"capabilities", "dispatchable", "get_metadata", "revision"} {
		if !isCommandReadOnlyMethod(m) {
			t.Errorf("isCommandReadOnlyMethod(%q) = false, want true", m)
		}
	}
	for _, m := range []string{"", "create_task", "rename_task", "defer", "claim", "release", "heartbeat", "close", "move_task", "comment", "put_metadata"} {
		if isCommandReadOnlyMethod(m) {
			t.Errorf("isCommandReadOnlyMethod(%q) = true, want false", m)
		}
	}
}

func TestEnvPolicyValidationAndSubprocessIsolation(t *testing.T) {
	ctx := context.Background()

	t.Run("validation_rejects_invalid_entries_and_patterns", func(t *testing.T) {
		badConfigs := []Config{
			{Env: []string{"NO_EQUALS"}},
			{Env: []string{"=missing_key"}},
			{Env: []string{"KEY=bad\x00val"}},
			{EnvAllow: []string{""}},
			{EnvAllow: []string{"FOO=bar"}},
			{EnvAllow: []string{"FOO*BAR"}},
			{EnvScrub: []string{"   "}},
			{EnvScrub: []string{"BEADS_DB=1"}},
			{EnvScrub: []string{"BAD\x00PAT"}},
			{EnvScrub: []string{"A*B"}},
		}
		for i, cfg := range badConfigs {
			if _, err := newEnvPolicy(cfg); !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("case %d (%+v): err = %v, want ErrInvalidConfig", i, cfg, err)
			}
		}
	})

	dumpChildEnv := func(t *testing.T, cfg Config) map[string]string {
		t.Helper()
		policy, err := newEnvPolicy(cfg)
		if err != nil {
			t.Fatalf("newEnvPolicy: %v", err)
		}
		stdout, stderr, _, err := runSubprocessWithOptions(ctx, subprocessOptions{
			dir:            t.TempDir(),
			env:            policy,
			maxOutputBytes: DefaultMaxOutputBytes,
			timeout:        10 * time.Second,
		}, os.Args[0], []string{execHelperFlag, "dump-env"}, nil)
		if err != nil {
			t.Fatalf("dump-env failed: %v (stderr=%s)", err, string(stderr))
		}
		envMap := make(map[string]string)
		for _, line := range strings.Split(strings.TrimSpace(string(stdout)), "\n") {
			if line == "" {
				continue
			}
			if k, v, ok := strings.Cut(line, "="); ok {
				envMap[k] = v
			}
		}
		return envMap
	}

	t.Run("env_scrub_removes_exact_and_prefix", func(t *testing.T) {
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("BEADS_DB", "/secret/beads.db")
		t.Setenv("BEADS_DIR", "/secret/.beads")
		t.Setenv("BD_TOKEN", "secret-token")
		t.Setenv("KEEP_ME_TEST", "visible")

		got := dumpChildEnv(t, Config{
			EnvScrub: []string{"BEADS_*", "BD_TOKEN"},
		})
		for _, scrubbed := range []string{"BEADS_DB", "BEADS_DIR", "BD_TOKEN"} {
			if _, exists := got[scrubbed]; exists {
				t.Fatalf("scrubbed var %s leaked into child env", scrubbed)
			}
		}
		if got["KEEP_ME_TEST"] != "visible" {
			t.Fatalf("expected KEEP_ME_TEST=visible, got %q", got["KEEP_ME_TEST"])
		}
	})

	t.Run("env_allow_restricts_and_applies_scrub", func(t *testing.T) {
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TS_ALLOW_ONE", "1")
		t.Setenv("TS_ALLOW_SCRUB", "drop")
		t.Setenv("TS_OTHER", "nope")

		got := dumpChildEnv(t, Config{
			EnvAllow: []string{"GO_WANT_TASKSTORE_HELPER", "TS_ALLOW_*"},
			EnvScrub: []string{"TS_ALLOW_SCRUB"},
		})
		if got["TS_ALLOW_ONE"] != "1" {
			t.Fatalf("expected TS_ALLOW_ONE=1, got %v", got)
		}
		if _, exists := got["TS_ALLOW_SCRUB"]; exists {
			t.Fatalf("TS_ALLOW_SCRUB should have been scrubbed after EnvAllow: %v", got)
		}
		if _, exists := got["TS_OTHER"]; exists {
			t.Fatalf("TS_OTHER should not be inherited with EnvAllow: %v", got)
		}
	})

	t.Run("explicit_env_replaces_parent_and_empty_allow_never_leaks_parent", func(t *testing.T) {
		t.Setenv("TS_PARENT_SECRET", "do-not-leak")
		// Empty EnvAllow match must resolve to a non-nil empty slice (NOT nil).
		policy, err := newEnvPolicy(Config{EnvAllow: []string{"TS_NONEXISTENT_KEY_XYZ"}})
		if err != nil {
			t.Fatalf("newEnvPolicy: %v", err)
		}
		resolved := policy.resolve()
		if resolved == nil || len(resolved) != 0 {
			t.Fatalf("expected non-nil empty slice from unmatched EnvAllow, got %#v", resolved)
		}

		// Explicit Env replaces parent env completely while still applying EnvScrub.
		got := dumpChildEnv(t, Config{
			Env:      []string{"GO_WANT_TASKSTORE_HELPER=1", "ONLY_THIS=ok", "DROP_ME=x"},
			EnvScrub: []string{"DROP_ME"},
		})
		if got["ONLY_THIS"] != "ok" {
			t.Fatalf("expected ONLY_THIS=ok, got %v", got)
		}
		if _, exists := got["TS_PARENT_SECRET"]; exists {
			t.Fatalf("parent env leaked into explicit Config.Env: %v", got)
		}
		if _, exists := got["DROP_ME"]; exists {
			t.Fatalf("DROP_ME should have been scrubbed from Config.Env: %v", got)
		}

		// Empty non-nil Env ([]string{}) resolves to non-nil empty slice (never inherits parent).
		emptyPolicy, err := newEnvPolicy(Config{Env: []string{}})
		if err != nil {
			t.Fatalf("newEnvPolicy empty: %v", err)
		}
		if res := emptyPolicy.resolve(); res == nil || len(res) != 0 {
			t.Fatalf("expected non-nil empty slice for Config.Env: []string{}, got %#v", res)
		}
	})

	t.Run("binary_lookup_honors_configured_env_path", func(t *testing.T) {
		customBinDir := t.TempDir()
		fakeBin := filepath.Join(customBinDir, "my-custom-br")
		if err := os.WriteFile(fakeBin, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
			t.Fatalf("write fake binary: %v", err)
		}

		// Bare binary name found in Config.Env PATH even though not in host PATH.
		store, err := NewBRSQLite(Config{
			Path:   t.TempDir(),
			Binary: "my-custom-br",
			Env:    []string{"PATH=" + customBinDir},
		})
		if err != nil {
			t.Fatalf("NewBRSQLite with custom Config.Env PATH: %v", err)
		}
		if store.bin != fakeBin {
			t.Fatalf("resolved bin = %q, want %q", store.bin, fakeBin)
		}

		// Bare binary name rejected when PATH is scrubbed/empty in configured env.
		if _, err := NewBRSQLite(Config{
			Path:     t.TempDir(),
			Binary:   "my-custom-br",
			EnvScrub: []string{"PATH"},
		}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("bare binary with scrubbed PATH err = %v, want ErrInvalidConfig", err)
		}

		// Explicit absolute path still works even when PATH is empty.
		if _, err := NewBRSQLite(Config{
			Path:   t.TempDir(),
			Binary: fakeBin,
			Env:    []string{},
		}); err != nil {
			t.Fatalf("explicit absolute Binary with empty Env failed: %v", err)
		}
	})

	t.Run("revision_and_board_honor_env_scrub", func(t *testing.T) {
		dir := t.TempDir()
		beadsDir := filepath.Join(dir, ".beads")
		if err := os.MkdirAll(beadsDir, 0o700); err != nil {
			t.Fatalf("mkdir .beads: %v", err)
		}
		if err := os.WriteFile(filepath.Join(beadsDir, "beads.db"), []byte("SQLite format 3\x00"), 0o600); err != nil {
			t.Fatalf("write beads.db: %v", err)
		}
		nomsDir := filepath.Join(beadsDir, "embeddeddolt", "proj", ".dolt", "noms")
		if err := os.MkdirAll(nomsDir, 0o700); err != nil {
			t.Fatalf("mkdir noms: %v", err)
		}
		if err := os.WriteFile(filepath.Join(beadsDir, "metadata.json"), []byte(`{"dolt_mode":"embedded","dolt_database":"proj"}`), 0o600); err != nil {
			t.Fatalf("write metadata.json: %v", err)
		}
		if err := os.WriteFile(filepath.Join(nomsDir, "manifest"), []byte("5:__DOLT__:abc"), 0o600); err != nil {
			t.Fatalf("write manifest: %v", err)
		}

		// Poison ambient env vars that would otherwise break Revision() discovery.
		t.Setenv("BEADS_DB", "/nonexistent/poison.db")
		t.Setenv("BEADS_DIR", "/nonexistent/.beads")
		t.Setenv("BEADS_DOLT_SERVER_HOST", "remote.poison.example")
		t.Setenv("BEADS_DOLT_SHARED_SERVER", "1")
		t.Setenv("BOARD_URL", "https://ambient.example/api/board")
		t.Setenv("BOARD_TOKEN", "ambient-secret")

		brStore, err := NewBRSQLite(Config{
			Path:     dir,
			Binary:   os.Args[0],
			EnvScrub: []string{"BEADS_*"},
		})
		if err != nil {
			t.Fatalf("NewBRSQLite: %v", err)
		}
		if rev, err := brStore.Revision(ctx); err != nil || !strings.HasPrefix(rev, "br:v1:") {
			t.Fatalf("BRSQLite.Revision with EnvScrub = (%q, %v)", rev, err)
		}

		bdStore, err := NewBDDolt(Config{
			Adapter:  AdapterBDDolt,
			Path:     dir,
			Binary:   os.Args[0],
			EnvScrub: []string{"BEADS_*"},
		})
		if err != nil {
			t.Fatalf("NewBDDolt: %v", err)
		}
		if rev, err := bdStore.Revision(ctx); err != nil || !strings.HasPrefix(rev, "bd:v1:") {
			t.Fatalf("BDDolt.Revision with EnvScrub = (%q, %v)", rev, err)
		}

		// TK.Revision with scrubbed TICKETS_DIR ignores poisoned TICKETS_DIR and reads repo .tickets.
		ticketsDir := filepath.Join(dir, ".tickets")
		if err := os.MkdirAll(ticketsDir, 0o700); err != nil {
			t.Fatalf("mkdir .tickets: %v", err)
		}
		if err := os.WriteFile(filepath.Join(ticketsDir, "tk-1.md"), []byte("# One\n"), 0o600); err != nil {
			t.Fatalf("write tk-1.md: %v", err)
		}
		poisonTicketsDir := filepath.Join(t.TempDir(), "poison-tickets")
		if err := os.MkdirAll(poisonTicketsDir, 0o700); err != nil {
			t.Fatalf("mkdir poison tickets: %v", err)
		}
		t.Setenv("TICKETS_DIR", poisonTicketsDir)

		tkStore, err := NewTK(Config{
			Adapter:  AdapterTK,
			Path:     dir,
			Binary:   os.Args[0],
			EnvScrub: []string{"TICKETS_DIR"},
		})
		if err != nil {
			t.Fatalf("NewTK: %v", err)
		}
		tkUnscrubbed, err := NewTK(Config{
			Adapter: AdapterTK,
			Path:    dir,
			Binary:  os.Args[0],
		})
		if err != nil {
			t.Fatalf("NewTK unscrubbed: %v", err)
		}
		revScrubbed, err := tkStore.Revision(ctx)
		if err != nil {
			t.Fatalf("TK.Revision with EnvScrub: %v", err)
		}
		revPoisoned, err := tkUnscrubbed.Revision(ctx)
		if err != nil {
			t.Fatalf("TK.Revision unscrubbed: %v", err)
		}
		if revScrubbed == revPoisoned {
			t.Fatalf("TK.Revision with EnvScrub did not ignore poisoned TICKETS_DIR: both=%q", revScrubbed)
		}

		// Board with scrubbed BOARD_* must not pick up ambient BOARD_URL/BOARD_TOKEN
		// (and, with no VERCEL_ORG_ID in the environment, must not fall back to the
		// hosted Vercel Board mount).
		t.Setenv("VERCEL_ORG_ID", "")
		if _, err := NewBoard(Config{
			Adapter:  AdapterBoard,
			EnvScrub: []string{"BOARD_*"},
		}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("NewBoard with scrubbed BOARD_* err = %v, want ErrInvalidConfig", err)
		}
	})
}

func TestMaxOutputBytesConfigAndErrOutputLimit(t *testing.T) {
	ctx := context.Background()

	// ResolveConfig defaults MaxOutputBytes to DefaultMaxOutputBytes.
	if got := ResolveConfig(Config{}).MaxOutputBytes; got != DefaultMaxOutputBytes {
		t.Fatalf("default MaxOutputBytes = %d, want %d", got, DefaultMaxOutputBytes)
	}
	if got := ResolveConfig(Config{MaxOutputBytes: 32 << 20}).MaxOutputBytes; got != 32<<20 {
		t.Fatalf("custom MaxOutputBytes = %d, want %d", got, 32<<20)
	}

	// LoadConfig YAML round-trip for ReadOnly, EnvAllow, EnvScrub, MaxOutputBytes.
	cfgPath := filepath.Join(t.TempDir(), "taskstore.yaml")
	cfgYAML := `task_store:
  adapter: bd-dolt
  path: /workspace
  read_only: true
  env_allow:
    - PATH
    - HOME
  env_scrub:
    - BEADS_*
    - BD_*
  max_output_bytes: 33554432
`
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatalf("write config yaml: %v", err)
	}
	loaded, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if !loaded.ReadOnly || loaded.MaxOutputBytes != 33554432 ||
		!slices.Equal(loaded.EnvAllow, []string{"PATH", "HOME"}) ||
		!slices.Equal(loaded.EnvScrub, []string{"BEADS_*", "BD_*"}) {
		t.Fatalf("unexpected loaded config: %+v", loaded)
	}
	if loaded.Env != nil {
		t.Fatalf("omitted env should stay nil, got %#v", loaded.Env)
	}

	// Explicit empty env: [] in YAML must decode as non-nil empty slice.
	emptyEnvYAML := filepath.Join(t.TempDir(), "empty-env.yaml")
	if err := os.WriteFile(emptyEnvYAML, []byte("task_store:\n  adapter: br-sqlite\n  env: []\n"), 0o600); err != nil {
		t.Fatalf("write empty env yaml: %v", err)
	}
	loadedEmptyEnv, err := LoadConfig(emptyEnvYAML)
	if err != nil {
		t.Fatalf("LoadConfig empty env: %v", err)
	}
	if loadedEmptyEnv.Env == nil || len(loadedEmptyEnv.Env) != 0 {
		t.Fatalf("expected non-nil empty Env from yaml env: [], got %#v", loadedEmptyEnv.Env)
	}

	// Trigger ErrOutputLimit on br-sqlite, bd-dolt, and tk when stdout exceeds
	// Config.MaxOutputBytes, ensuring "not found" in stdout is never misclassified.
	for _, tc := range []struct {
		name    string
		adapter AdapterKind
		wantCat string
	}{
		{"br-sqlite", AdapterBRSQLite, "br_cli"},
		{"bd-dolt", AdapterBDDolt, "bd_cli"},
		{"tk", AdapterTK, "tk_cli"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clearTrackerEnv(t)
			isolateFakeTK(t)
			t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
			t.Setenv("TASKSTORE_FAKE_CLI_MODE", "big-stdout")

			smallStore, err := Open(Config{
				Adapter:        tc.adapter,
				Path:           t.TempDir(),
				Binary:         os.Args[0],
				MaxOutputBytes: 128,
				Timeout:        10 * time.Second,
			})
			if err != nil {
				t.Fatalf("Open small cap: %v", err)
			}
			_, err = smallStore.List(ctx, ListQuery{})
			if !errors.Is(err, ErrOutputLimit) {
				t.Fatalf("expected ErrOutputLimit, got %v", err)
			}
			if errors.Is(err, ErrNotFound) {
				t.Fatalf("output limit error misclassified as ErrNotFound: %v", err)
			}
			var aerr *AdapterError
			if !errors.As(err, &aerr) || aerr.Category != tc.wantCat {
				t.Fatalf("expected AdapterError(%q), got %v", tc.wantCat, err)
			}

			// Raising MaxOutputBytes above payload size succeeds for br/bd.
			if tc.adapter != AdapterTK {
				bigStore, err := Open(Config{
					Adapter:        tc.adapter,
					Path:           t.TempDir(),
					Binary:         os.Args[0],
					MaxOutputBytes: 64 * 1024,
					Timeout:        10 * time.Second,
				})
				if err != nil {
					t.Fatalf("Open big cap: %v", err)
				}
				tasks, err := bigStore.List(ctx, ListQuery{})
				if err != nil || len(tasks) != 1 || tasks[0].ID != "t-big" {
					t.Fatalf("List with higher MaxOutputBytes = (%+v, %v)", tasks, err)
				}
			}
		})
	}

	t.Run("command_stdout_overflow_matches_err_output_limit", func(t *testing.T) {
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		cmdStore, err := NewCommand(Config{
			Adapter:        AdapterCommand,
			Path:           t.TempDir(),
			Command:        []string{os.Args[0], execHelperFlag, "flood-stdout", "4096"},
			MaxOutputBytes: 256,
			Timeout:        10 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewCommand: %v", err)
		}
		_, err = cmdStore.List(ctx, ListQuery{})
		if !errors.Is(err, ErrOutputLimit) {
			t.Fatalf("Command overflow err = %v, want ErrOutputLimit", err)
		}
		if !strings.Contains(err.Error(), "stdout") {
			t.Fatalf("expected stdout stream name in error, got %v", err)
		}
		var aerr *AdapterError
		if !errors.As(err, &aerr) || aerr.Category != "tracker_request" {
			t.Fatalf("expected tracker_request AdapterError, got %v", err)
		}
	})

	t.Run("stderr_overflow_matches_err_output_limit_and_names_stderr", func(t *testing.T) {
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		_, _, _, err := runSubprocessWithOptions(ctx, subprocessOptions{
			dir:            t.TempDir(),
			maxOutputBytes: DefaultMaxOutputBytes,
			timeout:        10 * time.Second,
		}, os.Args[0], []string{execHelperFlag, "flood-stderr", "1500000"}, nil)
		if !errors.Is(err, ErrOutputLimit) {
			t.Fatalf("stderr overflow err = %v, want ErrOutputLimit", err)
		}
		if !strings.Contains(err.Error(), "stderr") {
			t.Fatalf("expected stderr stream name in error, got %v", err)
		}
	})
}
