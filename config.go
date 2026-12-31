package taskstore

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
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
	// AdapterOmnigent selects the Omnigent Factory HTTP tickets adapter.
	AdapterOmnigent AdapterKind = "omnigent"
	// AdapterGHProjects selects the GitHub Projects v2 adapter via gh GraphQL/REST.
	AdapterGHProjects AdapterKind = "gh-projects"
	// AdapterFiles selects the built-in one-JSON-file-per-task adapter.
	AdapterFiles AdapterKind = "files"
)

// DefaultTimeout is applied to CLI, command subprocess, and HTTP requests when Config.Timeout <= 0.
const DefaultTimeout = 30 * time.Second

// DefaultMaxOutputBytes is the default stdout byte limit for subprocess
// adapters (16 MiB) when Config.MaxOutputBytes <= 0.
const DefaultMaxOutputBytes = 16 << 20

// Config selects and configures a [TaskStore] backend.
type Config struct {
	// Adapter selects the backend implementation; an empty value defaults to AdapterBRSQLite.
	Adapter AdapterKind `yaml:"adapter" json:"adapter"`
	// Path is the working directory containing the task repository or workspace; an empty value defaults to ".".
	Path string `yaml:"path" json:"path"`
	// Binary overrides the executable path or name for CLI adapters (br, bd, tk, or gh).
	Binary string `yaml:"binary,omitempty" json:"binary,omitempty"`
	// Command specifies the executable and arguments for AdapterCommand.
	Command []string `yaml:"command,omitempty" json:"command,omitempty"`
	// CLIArgs supplies extra arguments for the CLI adapters (br, bd, tk); it is
	// ignored by every other adapter. Each element is passed
	// verbatim to the tracker CLI as one argv element, placed after the
	// subcommand and the adapter's own positional arguments and flags: for br
	// and bd invocations that the adapter terminates with `--json` they go
	// immediately before that trailing `--json` (bd may still append
	// `--actor <actor>` after it, exactly as before), and for every other bd
	// invocation and for tk they are appended at the very end of argv. The
	// adapters' minimal capability probes (`br --version`, `bd --version`,
	// `tk help`) are never given them.
	//
	// The caller owns the safety of these values: taskstore does not validate
	// them beyond rejecting elements containing a NUL byte and elements that
	// would duplicate a flag the adapter appends itself — `--json` (br and bd
	// JSON invocations always append it), `--actor` (br and bd append it
	// whenever [Config.Actor] is set; rejected unconditionally for simplicity),
	// and `--lock-timeout` in both the bare and `--lock-timeout=VALUE` forms
	// (br always appends `--lock-timeout` itself: 5 seconds by default,
	// configurable via [Config.BRLockTimeout]). `--readonly` and
	// `--no-auto-import` are accepted, in both the bare and `=` forms: the
	// adapters add them only when [Config.ReadOnly] is true, and CLIArgs is
	// rejected in that mode, so they can never collide with an adapter
	// argument. A non-empty CLIArgs is rejected with an error matching
	// [ErrInvalidConfig] when [Config.ReadOnly] is true, because arbitrary
	// extra flags could otherwise let a read-only invocation mutate the
	// workspace.
	CLIArgs []string `yaml:"cli_args,omitempty" json:"cli_args,omitempty"`
	// Actor identifies the caller or worker for attribution, claims, releases, and heartbeats.
	Actor string `yaml:"actor,omitempty" json:"actor,omitempty"`
	// Timeout bounds each subprocess or HTTP invocation; values <= 0 default to DefaultTimeout.
	Timeout time.Duration `yaml:"timeout,omitempty" json:"timeout,omitempty"`
	// ReadOnly blocks every mutating TaskStore method with [ErrReadOnly] before
	// invoking the backend, and enables read-only CLI flags where supported
	// (`--readonly` for bd-dolt, `--no-auto-import` for br-sqlite).
	ReadOnly bool `yaml:"read_only,omitempty" json:"read_only,omitempty"`
	// Env optionally replaces the subprocess environment (passed as cmd.Env)
	// when non-nil. An empty non-nil slice ([]string{}) starts subprocesses
	// with an empty environment. When nil, subprocesses inherit os.Environ()
	// filtered by EnvAllow and EnvScrub.
	Env []string `yaml:"env,omitempty" json:"env,omitempty"`
	// EnvAllow, when non-empty and Env is nil, restricts inherited environment
	// variables to exact names or trailing-"*" prefixes (for example, "PATH",
	// "HOME", "LC_*") before applying EnvScrub. Ignored when Env is non-nil.
	EnvAllow []string `yaml:"env_allow,omitempty" json:"env_allow,omitempty"`
	// EnvScrub removes matching environment variables (exact names or
	// trailing-"*" prefixes, for example "BEADS_*", "BD_*") from the subprocess
	// environment. Applied after EnvAllow, or to Env when Env is non-nil.
	EnvScrub []string `yaml:"env_scrub,omitempty" json:"env_scrub,omitempty"`
	// MaxOutputBytes caps captured subprocess stdout per call; values <= 0
	// default to [DefaultMaxOutputBytes] (16 MiB). Exceeding the cap fails the
	// call with an error matching [ErrOutputLimit].
	MaxOutputBytes int `yaml:"max_output_bytes,omitempty" json:"max_output_bytes,omitempty"`
	// MaxParentWalk bounds the upward search for the .beads directory that
	// [Revisioner] fingerprinting reads:
	//   - 0 (the default): repository-anchored. The repository root is the
	//     nearest directory from Path upward holding a .git entry (a directory,
	//     or a file for git worktrees); every directory from Path up to and
	//     including that root is searched and nothing above it. When no .git
	//     entry exists anywhere up to the filesystem root, only Path itself is
	//     searched, so an unrelated ancestor store is never fingerprinted.
	//   - > 0: search Path plus at most that many parent directories, still
	//     stopping after a directory that holds a .git entry.
	//   - < 0: unbounded walk to the filesystem root (the previous behaviour).
	//
	// A .beads/redirect target that resolves outside the searched directories
	// is rejected.
	//
	// BEADS_DIR and BEADS_DB name a store explicitly and are never bounded by
	// this field.
	MaxParentWalk int `yaml:"max_parent_walk,omitempty" json:"max_parent_walk,omitempty"`
	// Board configures AdapterBoard (HTTP endpoint/credentials or direct BoardBackend injection).
	Board *BoardConfig `yaml:"board,omitempty" json:"board,omitempty"`
	// Omnigent configures AdapterOmnigent (HTTP endpoint, project ID, and optional token).
	Omnigent *OmnigentConfig `yaml:"omnigent,omitempty" json:"omnigent,omitempty"`
	// GHProjects configures AdapterGHProjects (GitHub Projects v2 owner, project number, and optional repo).
	GHProjects *GHProjectsConfig `yaml:"gh_projects,omitempty" json:"gh_projects,omitempty"`
	// Files configures AdapterFiles (directory holding one JSON file per task).
	Files *FilesConfig `yaml:"files,omitempty" json:"files,omitempty"`
	// BRLockTimeout sets the SQLite busy/write-lock timeout the br-sqlite
	// adapter passes to br; every other adapter ignores it. Values <= 0 keep
	// the default of 5 seconds. The value is sent to br as
	// `--lock-timeout <milliseconds>`, truncated to whole milliseconds.
	// Positive values below 1ms cannot be expressed in br's whole-millisecond
	// granularity and are rejected with [ErrInvalidConfig] by [NewBRSQLite].
	// [Config.CLIArgs] cannot override it: `--lock-timeout` is an adapter-owned
	// flag in both the bare and `--lock-timeout=VALUE` forms.
	BRLockTimeout time.Duration `yaml:"br_lock_timeout,omitempty" json:"br_lock_timeout,omitempty"`
}

// FileConfig models a YAML or JSON document containing a top-level task_store block.
type FileConfig struct {
	// TaskStore holds the nested TaskStore configuration loaded from a config file.
	TaskStore Config `yaml:"task_store" json:"task_store"`
}

// ResolveConfig returns a copy of cfg with defaults applied: an unset Adapter
// resolves to [AdapterBRSQLite], a non-positive Timeout resolves to
// [DefaultTimeout], a non-positive MaxOutputBytes resolves to
// [DefaultMaxOutputBytes], and a blank Path resolves to ".".
func ResolveConfig(cfg Config) Config {
	cfg.Adapter = AdapterKind(strings.TrimSpace(string(cfg.Adapter)))
	if cfg.Adapter == "" {
		cfg.Adapter = AdapterBRSQLite
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	if cfg.MaxOutputBytes <= 0 {
		cfg.MaxOutputBytes = DefaultMaxOutputBytes
	}
	if strings.TrimSpace(cfg.Path) == "" {
		cfg.Path = "."
	}
	if cfg.Command != nil {
		cfg.Command = slices.Clone(cfg.Command)
	}
	if cfg.CLIArgs != nil {
		cfg.CLIArgs = slices.Clone(cfg.CLIArgs)
	}
	if cfg.Env != nil {
		cfg.Env = slices.Clone(cfg.Env)
	}
	if cfg.EnvAllow != nil {
		cfg.EnvAllow = slices.Clone(cfg.EnvAllow)
	}
	if cfg.EnvScrub != nil {
		cfg.EnvScrub = slices.Clone(cfg.EnvScrub)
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
		normalized, err := normalizeJSONDurations(data)
		if err != nil {
			return Config{}, fmt.Errorf("%w: parse json %s: %v", ErrInvalidConfig, path, err)
		}
		if err := json.Unmarshal(normalized, &fc); err != nil {
			return Config{}, fmt.Errorf("%w: parse json %s: %v", ErrInvalidConfig, path, err)
		}
	} else {
		if err := yaml.Unmarshal(data, &fc); err != nil {
			return Config{}, fmt.Errorf("%w: parse yaml %s: %v", ErrInvalidConfig, path, err)
		}
	}
	return ResolveConfig(fc.TaskStore), nil
}

// normalizeJSONDurations rewrites the duration strings of a JSON config
// ("timeout": "30s") to the integer nanoseconds encoding/json expects for a
// time.Duration, so a JSON file accepts the same spellings as a YAML one. Integer
// values pass through unchanged. Input that is not a JSON object with a
// task_store object is returned as is, leaving the usual decoder to report it.
func normalizeJSONDurations(data []byte) ([]byte, error) {
	var root map[string]json.RawMessage
	if err := json.Unmarshal(data, &root); err != nil || root == nil {
		return data, nil
	}
	rawStore, ok := root["task_store"]
	if !ok {
		return data, nil
	}
	var store map[string]json.RawMessage
	if err := json.Unmarshal(rawStore, &store); err != nil || store == nil {
		return data, nil
	}
	changed := false
	rewrite := func(obj map[string]json.RawMessage, key string) error {
		raw, ok := obj[key]
		if !ok {
			return nil
		}
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return nil // a number, null, or another type: the decoder decides
		}
		d, err := time.ParseDuration(strings.TrimSpace(s))
		if err != nil {
			return fmt.Errorf("invalid duration %q for %s", s, key)
		}
		obj[key] = json.RawMessage(strconv.FormatInt(int64(d), 10))
		changed = true
		return nil
	}
	for _, key := range []string{"timeout", "br_lock_timeout"} {
		if err := rewrite(store, key); err != nil {
			return nil, err
		}
	}
	if rawBoard, ok := store["board"]; ok {
		var board map[string]json.RawMessage
		if err := json.Unmarshal(rawBoard, &board); err == nil && board != nil {
			if err := rewrite(board, "lease"); err != nil {
				return nil, err
			}
			if changed {
				out, err := json.Marshal(board)
				if err != nil {
					return nil, err
				}
				store["board"] = out
			}
		}
	}
	if !changed {
		return data, nil
	}
	outStore, err := json.Marshal(store)
	if err != nil {
		return nil, err
	}
	root["task_store"] = outStore
	return json.Marshal(root)
}

// Open validates cfg (defaulting an empty adapter to [AdapterBRSQLite]) and
// returns the configured [TaskStore]. Unknown adapter kinds return an error
// matching [ErrInvalidConfig].
func Open(cfg Config) (TaskStore, error) {
	resolved := ResolveConfig(cfg)
	// Each constructor returns a concrete pointer; converting a nil one straight
	// to TaskStore would yield a non-nil interface alongside the error.
	switch resolved.Adapter {
	case AdapterBRSQLite:
		return openAdapter(NewBRSQLite(resolved))
	case AdapterBDDolt:
		return openAdapter(NewBDDolt(resolved))
	case AdapterTK:
		return openAdapter(NewTK(resolved))
	case AdapterCommand:
		return openAdapter(NewCommand(resolved))
	case AdapterBoard:
		return openAdapter(NewBoard(resolved))
	case AdapterOmnigent:
		return openAdapter(NewOmnigent(resolved))
	case AdapterGHProjects:
		return openAdapter(NewGHProjects(resolved))
	case AdapterFiles:
		return openAdapter(NewFiles(resolved))
	default:
		return nil, fmt.Errorf("%w: unknown adapter %q", ErrInvalidConfig, resolved.Adapter)
	}
}

// openAdapter returns a nil TaskStore, not one wrapping a nil pointer, on error.
func openAdapter[S TaskStore](store S, err error) (TaskStore, error) {
	if err != nil {
		return nil, err
	}
	return store, nil
}
