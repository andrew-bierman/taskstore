package taskstore

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestResolveConfig(t *testing.T) {
	t.Run("defaults_applied_for_zero_value", func(t *testing.T) {
		resolved := ResolveConfig(Config{})
		if resolved.Adapter != AdapterBRSQLite {
			t.Fatalf("Adapter = %q, want %q", resolved.Adapter, AdapterBRSQLite)
		}
		if resolved.Path != "." {
			t.Fatalf("Path = %q, want %q", resolved.Path, ".")
		}
		if resolved.Timeout != DefaultTimeout {
			t.Fatalf("Timeout = %v, want %v", resolved.Timeout, DefaultTimeout)
		}
	})

	t.Run("trims_adapter_whitespace_and_blank_path", func(t *testing.T) {
		resolved := ResolveConfig(Config{
			Adapter: "  bd-dolt \t ",
			Path:    "   \t\n ",
			Timeout: -5 * time.Second,
		})
		if resolved.Adapter != AdapterBDDolt {
			t.Fatalf("Adapter = %q, want %q", resolved.Adapter, AdapterBDDolt)
		}
		if resolved.Path != "." {
			t.Fatalf("Path = %q, want %q", resolved.Path, ".")
		}
		if resolved.Timeout != DefaultTimeout {
			t.Fatalf("Timeout = %v, want %v", resolved.Timeout, DefaultTimeout)
		}
	})

	t.Run("whitespace_only_adapter_defaults_to_br_sqlite", func(t *testing.T) {
		resolved := ResolveConfig(Config{
			Adapter: "   ",
			Path:    "/workspace/tasks",
			Timeout: 12 * time.Second,
		})
		if resolved.Adapter != AdapterBRSQLite {
			t.Fatalf("Adapter = %q, want %q", resolved.Adapter, AdapterBRSQLite)
		}
		if resolved.Path != "/workspace/tasks" {
			t.Fatalf("Path = %q, want %q", resolved.Path, "/workspace/tasks")
		}
		if resolved.Timeout != 12*time.Second {
			t.Fatalf("Timeout = %v, want %v", resolved.Timeout, 12*time.Second)
		}
	})
}

func TestLoadConfigYAMLAndJSON(t *testing.T) {
	t.Run("yaml_defaults_to_br_sqlite", func(t *testing.T) {
		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "taskstore.yaml")
		content := "task_store:\n  path: " + dir + "\n  actor: test-worker\n"
		if err := os.WriteFile(cfgPath, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(cfgPath)
		if err != nil {
			t.Fatalf("LoadConfig failed: %v", err)
		}
		if cfg.Adapter != AdapterBRSQLite {
			t.Fatalf("Adapter = %q, want %q", cfg.Adapter, AdapterBRSQLite)
		}
		if cfg.Path != dir {
			t.Fatalf("Path = %q, want %q", cfg.Path, dir)
		}
		if cfg.Actor != "test-worker" {
			t.Fatalf("Actor = %q, want %q", cfg.Actor, "test-worker")
		}
		if cfg.Timeout != DefaultTimeout {
			t.Fatalf("Timeout = %v, want %v", cfg.Timeout, DefaultTimeout)
		}
	})

	t.Run("yaml_explicit_fields_and_duration", func(t *testing.T) {
		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "taskstore.yml")
		content := `task_store:
  adapter: "  command  "
  path: ""
  command:
    - /usr/bin/env
    - custom-adapter
  actor: worker-yaml
  timeout: 1m15s
`
		if err := os.WriteFile(cfgPath, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(cfgPath)
		if err != nil {
			t.Fatalf("LoadConfig YAML failed: %v", err)
		}
		if cfg.Adapter != AdapterCommand {
			t.Fatalf("Adapter = %q, want %q", cfg.Adapter, AdapterCommand)
		}
		if cfg.Path != "." {
			t.Fatalf("Path = %q, want %q", cfg.Path, ".")
		}
		if !slices.Equal(cfg.Command, []string{"/usr/bin/env", "custom-adapter"}) {
			t.Fatalf("Command = %v, want [/usr/bin/env custom-adapter]", cfg.Command)
		}
		if cfg.Actor != "worker-yaml" {
			t.Fatalf("Actor = %q, want %q", cfg.Actor, "worker-yaml")
		}
		if cfg.Timeout != 75*time.Second {
			t.Fatalf("Timeout = %v, want %v", cfg.Timeout, 75*time.Second)
		}
	})

	t.Run("json_explicit_fields_and_duration", func(t *testing.T) {
		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "taskstore.JSON")
		content := `{
  "task_store": {
    "adapter": " bd-dolt ",
    "path": "/repo/tasks",
    "binary": "/usr/local/bin/bd",
    "actor": "worker-json",
    "timeout": 45000000000
  }
}`
		if err := os.WriteFile(cfgPath, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(cfgPath)
		if err != nil {
			t.Fatalf("LoadConfig JSON failed: %v", err)
		}
		if cfg.Adapter != AdapterBDDolt {
			t.Fatalf("Adapter = %q, want %q", cfg.Adapter, AdapterBDDolt)
		}
		if cfg.Path != "/repo/tasks" {
			t.Fatalf("Path = %q, want %q", cfg.Path, "/repo/tasks")
		}
		if cfg.Binary != "/usr/local/bin/bd" {
			t.Fatalf("Binary = %q, want %q", cfg.Binary, "/usr/local/bin/bd")
		}
		if cfg.Actor != "worker-json" {
			t.Fatalf("Actor = %q, want %q", cfg.Actor, "worker-json")
		}
		if cfg.Timeout != 45*time.Second {
			t.Fatalf("Timeout = %v, want %v", cfg.Timeout, 45*time.Second)
		}
	})

	t.Run("json_defaults", func(t *testing.T) {
		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "empty.json")
		if err := os.WriteFile(cfgPath, []byte(`{"task_store":{}}`), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(cfgPath)
		if err != nil {
			t.Fatalf("LoadConfig empty JSON failed: %v", err)
		}
		if cfg.Adapter != AdapterBRSQLite || cfg.Path != "." || cfg.Timeout != DefaultTimeout {
			t.Fatalf("unexpected resolved JSON defaults: %+v", cfg)
		}
	})

	t.Run("missing_file_returns_invalid_config", func(t *testing.T) {
		_, err := LoadConfig(filepath.Join(t.TempDir(), "does-not-exist.yaml"))
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for missing file, got %v", err)
		}
	})

	t.Run("malformed_yaml_returns_invalid_config", func(t *testing.T) {
		cfgPath := filepath.Join(t.TempDir(), "bad.yaml")
		if err := os.WriteFile(cfgPath, []byte("task_store:\n  adapter: [unterminated\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := LoadConfig(cfgPath)
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for malformed YAML, got %v", err)
		}
	})

	t.Run("malformed_json_returns_invalid_config", func(t *testing.T) {
		cfgPath := filepath.Join(t.TempDir(), "bad.json")
		if err := os.WriteFile(cfgPath, []byte(`{"task_store": {not-json}}`), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := LoadConfig(cfgPath)
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for malformed JSON, got %v", err)
		}
	})
}

func TestOpenAdapters(t *testing.T) {
	dir := t.TempDir()
	missingBin := filepath.Join(dir, "definitely-missing-binary")

	t.Run("valid_br_sqlite_default", func(t *testing.T) {
		s, err := Open(Config{Path: dir, Binary: os.Args[0]})
		if err != nil {
			t.Fatalf("Open default br-sqlite: %v", err)
		}
		if _, ok := s.(*BRSQLite); !ok {
			t.Fatalf("expected *BRSQLite, got %T", s)
		}
	})

	t.Run("valid_br_sqlite_explicit", func(t *testing.T) {
		s, err := Open(Config{Adapter: AdapterBRSQLite, Path: dir, Binary: os.Args[0]})
		if err != nil {
			t.Fatalf("Open br-sqlite: %v", err)
		}
		if _, ok := s.(*BRSQLite); !ok {
			t.Fatalf("expected *BRSQLite, got %T", s)
		}
	})

	t.Run("valid_bd_dolt", func(t *testing.T) {
		s, err := Open(Config{Adapter: AdapterBDDolt, Path: dir, Binary: os.Args[0]})
		if err != nil {
			t.Fatalf("Open bd-dolt: %v", err)
		}
		if _, ok := s.(*BDDolt); !ok {
			t.Fatalf("expected *BDDolt, got %T", s)
		}
	})

	t.Run("valid_tk", func(t *testing.T) {
		s, err := Open(Config{Adapter: AdapterTK, Path: dir, Binary: os.Args[0]})
		if err != nil {
			t.Fatalf("Open tk: %v", err)
		}
		if _, ok := s.(*TK); !ok {
			t.Fatalf("expected *TK, got %T", s)
		}
	})

	t.Run("valid_command", func(t *testing.T) {
		s, err := Open(Config{Adapter: AdapterCommand, Path: dir, Command: []string{os.Args[0], "--flag"}})
		if err != nil {
			t.Fatalf("Open command: %v", err)
		}
		if _, ok := s.(*Command); !ok {
			t.Fatalf("expected *Command, got %T", s)
		}
	})

	missingCases := []struct {
		name string
		cfg  Config
	}{
		{name: "br_sqlite_missing_binary", cfg: Config{Adapter: AdapterBRSQLite, Path: dir, Binary: missingBin}},
		{name: "bd_dolt_missing_binary", cfg: Config{Adapter: AdapterBDDolt, Path: dir, Binary: missingBin}},
		{name: "tk_missing_binary", cfg: Config{Adapter: AdapterTK, Path: dir, Binary: missingBin}},
		{name: "command_missing_binary", cfg: Config{Adapter: AdapterCommand, Path: dir, Command: []string{missingBin}}},
		{name: "command_empty", cfg: Config{Adapter: AdapterCommand, Path: dir}},
		{name: "unknown_adapter", cfg: Config{Adapter: "nope", Path: dir}},
	}
	for _, tc := range missingCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Open(tc.cfg)
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Open(%s): expected ErrInvalidConfig, got %v", tc.name, err)
			}
		})
	}
}
