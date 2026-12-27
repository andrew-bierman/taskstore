package taskstore

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// YAML accepts duration strings such as "30s" for timeout, br_lock_timeout and
// board.lease, and the README documents them that way. A JSON config file has to
// accept the same spelling, along with the integer nanoseconds it always took.
func TestLoadConfigJSONDurationStrings(t *testing.T) {
	load := func(t *testing.T, body string) (Config, error) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "taskstore.json")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return LoadConfig(path)
	}

	t.Run("strings", func(t *testing.T) {
		cfg, err := load(t, `{"task_store": {
			"adapter": "board",
			"timeout": "45s",
			"br_lock_timeout": "2s",
			"board": {"url": "http://127.0.0.1:1", "lease": "5m"}
		}}`)
		if err != nil {
			t.Fatalf("LoadConfig: %v", err)
		}
		if cfg.Timeout != 45*time.Second {
			t.Fatalf("Timeout = %v, want 45s", cfg.Timeout)
		}
		if cfg.BRLockTimeout != 2*time.Second {
			t.Fatalf("BRLockTimeout = %v, want 2s", cfg.BRLockTimeout)
		}
		if cfg.Board == nil || cfg.Board.Lease != 5*time.Minute {
			t.Fatalf("Board = %+v, want Lease 5m", cfg.Board)
		}
	})

	t.Run("integers_still_work", func(t *testing.T) {
		cfg, err := load(t, `{"task_store": {"timeout": 45000000000, "board": {"lease": 300000000000}}}`)
		if err != nil {
			t.Fatalf("LoadConfig: %v", err)
		}
		if cfg.Timeout != 45*time.Second || cfg.Board == nil || cfg.Board.Lease != 5*time.Minute {
			t.Fatalf("got Timeout=%v Board=%+v", cfg.Timeout, cfg.Board)
		}
	})

	t.Run("bad_string_is_invalid_config", func(t *testing.T) {
		_, err := load(t, `{"task_store": {"timeout": "soon"}}`)
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("err = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("matches_yaml", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "taskstore.yaml")
		if err := os.WriteFile(path, []byte("task_store:\n  timeout: 45s\n  br_lock_timeout: 2s\n  board:\n    lease: 5m\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		fromYAML, err := LoadConfig(path)
		if err != nil {
			t.Fatal(err)
		}
		fromJSON, err := load(t, `{"task_store": {"timeout": "45s", "br_lock_timeout": "2s", "board": {"lease": "5m"}}}`)
		if err != nil {
			t.Fatal(err)
		}
		if fromYAML.Timeout != fromJSON.Timeout || fromYAML.BRLockTimeout != fromJSON.BRLockTimeout || fromYAML.Board.Lease != fromJSON.Board.Lease {
			t.Fatalf("yaml %+v != json %+v", fromYAML, fromJSON)
		}
	})
}
