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

// AdapterKind identifies a TaskStore backend implementation.
type AdapterKind string

const (
	AdapterBRSQLite AdapterKind = "br-sqlite"
	AdapterBDDolt   AdapterKind = "bd-dolt"
	AdapterTK       AdapterKind = "tk"
	AdapterCommand  AdapterKind = "command"
)

// DefaultTimeout is applied to CLI and adapter subprocess invocations when Timeout <= 0.
const DefaultTimeout = 30 * time.Second

// Config selects and configures a TaskStore backend.
type Config struct {
	Adapter AdapterKind   `yaml:"adapter" json:"adapter"`
	Path    string        `yaml:"path" json:"path"`
	Binary  string        `yaml:"binary,omitempty" json:"binary,omitempty"`
	Command []string      `yaml:"command,omitempty" json:"command,omitempty"`
	Actor   string        `yaml:"actor,omitempty" json:"actor,omitempty"`
	Timeout time.Duration `yaml:"timeout,omitempty" json:"timeout,omitempty"`
}

// FileConfig models a YAML/JSON document containing a top-level task_store block.
type FileConfig struct {
	TaskStore Config `yaml:"task_store" json:"task_store"`
}

// ResolveConfig applies defaults: an unset Adapter resolves to br-sqlite.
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

// LoadConfig reads a YAML or JSON config file containing a task_store block.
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

// Open validates cfg (defaulting an empty adapter to br-sqlite) and returns a TaskStore.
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
	default:
		return nil, fmt.Errorf("%w: unknown adapter %q", ErrInvalidConfig, resolved.Adapter)
	}
}
