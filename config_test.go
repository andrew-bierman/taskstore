package taskstore

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestConfigDefaultResolution(t *testing.T) {
	resolved := ResolveConfig(Config{Path: "/tmp/example"})
	if resolved.Adapter != AdapterBRSQLite {
		t.Fatalf("expected default adapter %q, got %q", AdapterBRSQLite, resolved.Adapter)
	}
	if resolved.Timeout != DefaultTimeout {
		t.Fatalf("expected default timeout %v, got %v", DefaultTimeout, resolved.Timeout)
	}
}

func TestLoadConfigYAMLDefaultsToBRSQLite(t *testing.T) {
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
		t.Fatalf("expected %q, got %q", AdapterBRSQLite, cfg.Adapter)
	}
	if cfg.Actor != "test-worker" {
		t.Fatalf("expected actor test-worker, got %q", cfg.Actor)
	}
	if cfg.Timeout != 30*time.Second {
		t.Fatalf("expected 30s timeout, got %v", cfg.Timeout)
	}
}

func TestOpenRejectsUnknownAdapter(t *testing.T) {
	_, err := Open(Config{Adapter: "nope", Path: t.TempDir()})
	if err == nil {
		t.Fatal("expected error for unknown adapter")
	}
}
