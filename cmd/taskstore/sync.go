package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	taskstore "github.com/andrew-bierman/taskstore"
	"gopkg.in/yaml.v3"
)

type syncHold struct {
	A string `yaml:"a"`
	B string `yaml:"b"`
}

// syncRelease hands labelled tasks to a worker: an owner task carrying Label
// gets that label on its mirror and no hold, and a claim by an assignee that
// starts with Claimant is not a double dispatch.
type syncRelease struct {
	Label    string `yaml:"label"`
	Claimant string `yaml:"claimant"`
}

type syncConfig struct {
	Owner        string           `yaml:"owner"`
	Hold         syncHold         `yaml:"hold"`
	Release      syncRelease      `yaml:"release"`
	TwoWay       bool             `yaml:"two_way"`
	Conflict     string           `yaml:"conflict"`
	Fields       []string         `yaml:"fields"`
	MaxCreates   *int             `yaml:"max_creates"`
	AdoptByTitle bool             `yaml:"adopt_by_title"`
	State        string           `yaml:"state"`
	A            taskstore.Config `yaml:"a"`
	B            taskstore.Config `yaml:"b"`
}

type syncFile struct {
	Sync syncConfig `yaml:"sync"`
}

func loadSyncConfig(path string) (*syncConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	var fc syncFile
	dec := yaml.NewDecoder(strings.NewReader(string(data)))
	dec.KnownFields(true)
	if err := dec.Decode(&fc); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	return &fc.Sync, nil
}

func validateSyncConfig(cfg *syncConfig) error {
	if cfg.Owner != "a" && cfg.Owner != "b" {
		return fmt.Errorf("sync.owner must be \"a\" or \"b\", got %q", cfg.Owner)
	}
	mirror := "b"
	if cfg.Owner == "b" {
		mirror = "a"
	}
	hold := cfg.Hold.A
	if mirror == "b" {
		hold = cfg.Hold.B
	}
	if strings.TrimSpace(hold) == "" {
		return fmt.Errorf("sync.hold.%s is required: the non-owner side's hold assignee", mirror)
	}
	if (cfg.Release.Label == "") != (cfg.Release.Claimant == "") {
		return fmt.Errorf("sync.release needs both label and claimant")
	}
	switch cfg.Conflict {
	case "", "skip", "owner", "mirror", "newer", "error":
	default:
		return fmt.Errorf("sync.conflict must be skip|owner|mirror|newer|error, got %q", cfg.Conflict)
	}
	for _, f := range cfg.Fields {
		switch f {
		case "title", "description", "status", "priority":
		default:
			return fmt.Errorf("sync.fields contains unknown field %q", f)
		}
	}
	if cfg.MaxCreates != nil && *cfg.MaxCreates < 1 {
		return fmt.Errorf("sync.max_creates must be at least 1")
	}
	if cfg.A.Adapter == "" || cfg.B.Adapter == "" {
		return fmt.Errorf("sync.a and sync.b must each name an adapter")
	}
	if err := validateExplicit(cfg.A, "a"); err != nil {
		return err
	}
	if err := validateExplicit(cfg.B, "b"); err != nil {
		return err
	}
	return nil
}

func validateExplicit(cfg taskstore.Config, side string) error {
	switch cfg.Adapter {
	case taskstore.AdapterOmnigent:
		if cfg.Omnigent == nil || strings.TrimSpace(cfg.Omnigent.ProjectID) == "" {
			return fmt.Errorf("sync.%s: omnigent project_id must be set explicitly in the config file (no environment fallback)", side)
		}
	case taskstore.AdapterBoard:
		if cfg.Board == nil || (strings.TrimSpace(cfg.Board.URL) == "" && strings.TrimSpace(cfg.Board.Name) == "") {
			return fmt.Errorf("sync.%s: board must name its url or name explicitly in the config file", side)
		}
	}
	return nil
}

func resolveSyncPaths(cfg *syncConfig, cfgPath string) {
	dir := filepath.Dir(cfgPath)
	resolveOne := func(c *taskstore.Config) {
		if c.Path != "" && !filepath.IsAbs(c.Path) {
			c.Path = filepath.Join(dir, c.Path)
		}
		if c.Files != nil && c.Files.Dir != "" && !filepath.IsAbs(c.Files.Dir) {
			c.Files.Dir = filepath.Join(dir, c.Files.Dir)
		}
	}
	resolveOne(&cfg.A)
	resolveOne(&cfg.B)
	if cfg.State != "" && !filepath.IsAbs(cfg.State) {
		cfg.State = filepath.Join(dir, cfg.State)
	}
}

type fpSide struct {
	Adapter   string `json:"adapter"`
	URL       string `json:"url,omitempty"`
	ProjectID string `json:"project_id,omitempty"`
	Path      string `json:"path,omitempty"`
	Name      string `json:"name,omitempty"`
	Team      string `json:"team,omitempty"`
	Channel   string `json:"channel,omitempty"`
	Dir       string `json:"dir,omitempty"`
}

func fingerprintSide(cfg taskstore.Config) fpSide {
	fp := fpSide{Adapter: string(cfg.Adapter), Path: cfg.Path}
	switch cfg.Adapter {
	case taskstore.AdapterOmnigent:
		if cfg.Omnigent != nil {
			fp.URL = cfg.Omnigent.URL
			fp.ProjectID = cfg.Omnigent.ProjectID
		}
	case taskstore.AdapterBoard:
		if cfg.Board != nil {
			fp.URL = cfg.Board.URL
			fp.Name = cfg.Board.Name
			fp.Team = cfg.Board.Team
			fp.Channel = cfg.Board.Channel
		}
	case taskstore.AdapterFiles:
		if cfg.Files != nil {
			fp.Dir = cfg.Files.Dir
		}
	}
	return fp
}

func syncFingerprint(cfg *syncConfig) string {
	raw, _ := json.Marshal(struct {
		Owner  string
		Stores [2]fpSide
	}{cfg.Owner, [2]fpSide{fingerprintSide(cfg.A), fingerprintSide(cfg.B)}})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

type syncStateFile struct {
	Version     int                  `json:"version"`
	Fingerprint string               `json:"fingerprint"`
	Links       []taskstore.SyncLink `json:"links,omitempty"`
}

func loadSyncState(path, fingerprint string) (taskstore.SyncState, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return taskstore.SyncState{}, nil
	}
	if err != nil {
		return taskstore.SyncState{}, fmt.Errorf("read state %s: %w", path, err)
	}
	var sf syncStateFile
	if err := json.Unmarshal(data, &sf); err != nil {
		return taskstore.SyncState{}, fmt.Errorf("corrupt state %s: %w", path, err)
	}
	if sf.Version != 1 {
		return taskstore.SyncState{}, fmt.Errorf("state %s has unsupported version %d", path, sf.Version)
	}
	if sf.Fingerprint != fingerprint {
		return taskstore.SyncState{}, fmt.Errorf("state %s fingerprint does not match the configured stores", path)
	}
	return taskstore.SyncState{Links: sf.Links}, nil
}

func writeSyncState(path, fingerprint string, state taskstore.SyncState) error {
	raw, err := json.MarshalIndent(syncStateFile{Version: 1, Fingerprint: fingerprint, Links: state.Links}, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".sync-state-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

func syncOptions(cfg *syncConfig, state taskstore.SyncState, apply bool, checkpoint func(taskstore.SyncState) error) (taskstore.SyncOptions, error) {
	owner := taskstore.SyncSideA
	if cfg.Owner == "b" {
		owner = taskstore.SyncSideB
	}
	mirror := taskstore.SyncSideB
	if owner == taskstore.SyncSideB {
		mirror = taskstore.SyncSideA
	}
	hold := cfg.Hold.A
	if mirror == taskstore.SyncSideB {
		hold = cfg.Hold.B
	}
	var fields []taskstore.SyncField
	for _, f := range cfg.Fields {
		fields = append(fields, taskstore.SyncField(f))
	}
	maxCreates := 20
	if cfg.MaxCreates != nil {
		maxCreates = *cfg.MaxCreates
	}
	opts := taskstore.SyncOptions{
		State:       state,
		Fields:      fields,
		MaxCreates:  maxCreates,
		DryRun:      !apply,
		ReportDrift: !cfg.TwoWay,
		Checkpoint:  checkpoint,
		PrepareCreate: func(target taskstore.SyncSide, in taskstore.CreateInput) taskstore.CreateInput {
			if target == mirror {
				in.Assignee = hold
			}
			return in
		},
		Select: func(side taskstore.SyncSide, task taskstore.Task) bool {
			return side == owner && task.Status != taskstore.StatusClosed
		},
	}
	if cfg.TwoWay {
		opts.Direction = taskstore.SyncBoth
		switch cfg.Conflict {
		case "", "skip":
			opts.Conflict = taskstore.SyncSkipConflicts
		case "owner":
			if owner == taskstore.SyncSideA {
				opts.Conflict = taskstore.SyncPreferA
			} else {
				opts.Conflict = taskstore.SyncPreferB
			}
		case "mirror":
			if owner == taskstore.SyncSideA {
				opts.Conflict = taskstore.SyncPreferB
			} else {
				opts.Conflict = taskstore.SyncPreferA
			}
		case "newer":
			opts.Conflict = taskstore.SyncPreferNewer
		case "error":
			opts.Conflict = taskstore.SyncFailOnConflict
		}
	} else {
		if cfg.Owner == "a" {
			opts.Direction = taskstore.SyncAToB
		} else {
			opts.Direction = taskstore.SyncBToA
		}
	}
	if cfg.AdoptByTitle {
		opts.Match = taskstore.SyncMatchTitle
	}
	return opts, nil
}
