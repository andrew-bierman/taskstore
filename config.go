package taskstore

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// AdapterKind identifies a [TaskStore] backend implementation.
type AdapterKind string

const (
	// AdapterBRSQLite selects the beads_rust (br) SQLite CLI adapter.
	AdapterBRSQLite AdapterKind = "br-sqlite"
	// AdapterBDDolt selects the classic bd Dolt CLI adapter.
	AdapterBDDolt AdapterKind = "bd-dolt"
	// AdapterTK selects the wedow/ticket (tk) CLI adapter.
	AdapterTK AdapterKind = "tk"
	// AdapterCommand selects the external command adapter speaking taskstore command protocol v1 over stdio.
	AdapterCommand AdapterKind = "command"
	// AdapterBoard selects the @vercel/board (Boardwalk / Vercel Board / board-beads) adapter.
	AdapterBoard AdapterKind = "board"
)

// DefaultTimeout is applied to CLI, command subprocess, and HTTP requests when Config.Timeout <= 0.
const DefaultTimeout = 30 * time.Second

// Config selects and configures a [TaskStore] backend.
type Config struct {
	// Adapter selects the backend implementation; an empty value defaults to AdapterBRSQLite.
	Adapter AdapterKind `yaml:"adapter" json:"adapter"`
	// Path is the working directory containing the task repository or workspace; an empty value defaults to ".".
	Path string `yaml:"path" json:"path"`
	// Binary overrides the executable path or name for CLI adapters (br, bd, or tk).
	Binary string `yaml:"binary,omitempty" json:"binary,omitempty"`
	// Command specifies the executable and arguments for AdapterCommand.
	Command []string `yaml:"command,omitempty" json:"command,omitempty"`
	// Actor identifies the caller or worker for attribution, claims, releases, and heartbeats.
	Actor string `yaml:"actor,omitempty" json:"actor,omitempty"`
	// Timeout bounds each subprocess or HTTP invocation; values <= 0 default to DefaultTimeout.
	Timeout time.Duration `yaml:"timeout,omitempty" json:"timeout,omitempty"`
	// Board configures AdapterBoard (HTTP endpoint/credentials or direct BoardBackend injection).
	Board *BoardConfig `yaml:"board,omitempty" json:"board,omitempty"`
}

// FileConfig models a YAML or JSON document containing a top-level task_store block.
type FileConfig struct {
	// TaskStore holds the nested TaskStore configuration loaded from a config file.
	TaskStore Config `yaml:"task_store" json:"task_store"`
}

// ResolveConfig returns a copy of cfg with defaults applied: an unset Adapter
// resolves to [AdapterBRSQLite], a non-positive Timeout resolves to
// [DefaultTimeout], and a blank Path resolves to ".".
func ResolveConfig(cfg Config) Config {
	cfg.Adapter = AdapterKind(strings.TrimSpace(string(cfg.Adapter)))
	if cfg.Adapter == "" {
		cfg.Adapter = AdapterBRSQLite
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	if strings.TrimSpace(cfg.Path) == "" {
		cfg.Path = "."
	}
	return cfg
}

// LoadConfig reads a YAML or JSON config file containing a top-level task_store
// block and returns the resolved [Config]. Files ending in ".json" are decoded
// as JSON; all other extensions are decoded as YAML.
func LoadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("%w: read %s: %v", ErrInvalidConfig, path, err)
	}
	var fc FileConfig
	ext := strings.ToLower(filepath.Ext(path))
	if ext == ".json" {
		if err := json.Unmarshal(data, &fc); err != nil {
			return Config{}, fmt.Errorf("%w: parse json %s: %v", ErrInvalidConfig, path, err)
		}
	} else {
		if err := yaml.Unmarshal(data, &fc); err != nil {
			return Config{}, fmt.Errorf("%w: parse yaml %s: %v", ErrInvalidConfig, path, err)
		}
	}
	return ResolveConfig(fc.TaskStore), nil
}

// Open validates cfg (defaulting an empty adapter to [AdapterBRSQLite]) and
// returns the configured [TaskStore]. Unknown adapter kinds return an error
// matching [ErrInvalidConfig].
func Open(cfg Config) (TaskStore, error) {
	resolved := ResolveConfig(cfg)
	switch resolved.Adapter {
	case AdapterBRSQLite:
		return NewBRSQLite(resolved)
	case AdapterBDDolt:
		return NewBDDolt(resolved)
	case AdapterTK:
		return NewTK(resolved)
	case AdapterCommand:
		return NewCommand(resolved)
	case AdapterBoard:
		return NewBoard(resolved)
	default:
		return nil, fmt.Errorf("%w: unknown adapter %q", ErrInvalidConfig, resolved.Adapter)
	}
}
