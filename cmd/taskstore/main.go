package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] != "sync" {
		fmt.Fprintln(stderr, "usage: taskstore sync --config sync.yaml [--apply] [--watch] [--interval 60s] [--json]")
		return 2
	}
	fs := flag.NewFlagSet("sync", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var cfgPath string
	var apply, watch, jsonOut bool
	var interval time.Duration
	fs.StringVar(&cfgPath, "config", "", "sync config YAML file")
	fs.BoolVar(&apply, "apply", false, "write changes (default is dry run)")
	fs.BoolVar(&watch, "watch", false, "repeat every --interval")
	fs.DurationVar(&interval, "interval", 60*time.Second, "watch interval (minimum 10s)")
	fs.BoolVar(&jsonOut, "json", false, "emit JSON report")
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "sync: unexpected arguments: %v\n", fs.Args())
		return 2
	}
	if cfgPath == "" {
		fmt.Fprintln(stderr, "sync: --config is required")
		return 2
	}
	if interval < 10*time.Second {
		fmt.Fprintf(stderr, "sync: --interval %v is below the 10s minimum\n", interval)
		return 2
	}
	cfg, err := loadSyncConfig(cfgPath)
	if err != nil {
		fmt.Fprintf(stderr, "sync: %v\n", err)
		return 2
	}
	if err := validateSyncConfig(cfg); err != nil {
		fmt.Fprintf(stderr, "sync: %v\n", err)
		return 2
	}
	// Resolve relative paths against the config directory.
	resolveSyncPaths(cfg, cfgPath)

	fingerprint := syncFingerprint(cfg)
	statePath := cfg.State
	if statePath == "" {
		statePath = cfgPath + ".state.json"
	}
	if !filepath.IsAbs(statePath) {
		statePath = filepath.Join(filepath.Dir(cfgPath), statePath)
	}
	cfg.State = statePath

	unlock, err := acquireLock(statePath + ".lock")
	if err != nil {
		fmt.Fprintf(stderr, "sync: lock %s: %v\n", statePath+".lock", err)
		return 1
	}
	defer unlock()

	runCtx := ctx
	if watch {
		var stop context.CancelFunc
		runCtx, stop = signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
		defer stop()
	}

	for {
		// Reload every cycle: the previous one saved new links, and running
		// from a stale state would mirror the same tasks again.
		state, err := loadSyncState(statePath, fingerprint)
		if err != nil {
			fmt.Fprintf(stderr, "sync: %v\n", err)
			return 2
		}
		code, runErr := runOnce(runCtx, cfg, state, fingerprint, apply, jsonOut, stdout, stderr)
		if runErr != nil {
			fmt.Fprintf(stderr, "sync: %v\n", runErr)
		}
		if !watch {
			return code
		}
		if runCtx.Err() != nil {
			return 0
		}
		select {
		case <-runCtx.Done():
			return 0
		case <-time.After(interval):
		}
	}
}
