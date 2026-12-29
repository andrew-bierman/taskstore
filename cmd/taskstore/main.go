// Command taskstore is a scriptable front end over every taskstore adapter.
//
// It reads the same task_store YAML/JSON config the library does, runs one
// TaskStore method per invocation, prints the result as a table or as JSON, and
// maps every sentinel error to a stable exit code:
//
//	taskstore -config taskstore.yaml ready -json -limit 1
//	taskstore -adapter tk -path /path/to/repo -actor worker-1 claim T-1
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/andrew-bierman/taskstore"
)

// openFunc opens a store from a resolved config. Tests replace
// [taskstore.Open] so they never spawn a tracker.
type openFunc func(taskstore.Config) (taskstore.TaskStore, error)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr, taskstore.Open)
	stop()
	os.Exit(code)
}

// app carries the streams and output mode shared by every subcommand.
type app struct {
	stdin  io.Reader
	stdout io.Writer
	stderr io.Writer
	json   bool
}

// globalFlags holds the flags accepted before the subcommand.
type globalFlags struct {
	config   string
	adapter  string
	path     string
	actor    string
	timeout  time.Duration
	readOnly bool
}

// run executes one invocation and returns its exit code.
func run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, open openFunc) int {
	a := &app{stdin: stdin, stdout: stdout, stderr: stderr}
	if err := a.execute(ctx, args, open); err != nil {
		return a.fail(err)
	}
	return exitOK
}

func (a *app) execute(ctx context.Context, args []string, open openFunc) error {
	var opts globalFlags
	global := a.newFlagSet("taskstore")
	global.StringVar(&opts.config, "config", "", "YAML or JSON `file` with a task_store block")
	global.StringVar(&opts.adapter, "adapter", "", "adapter `kind`: br-sqlite (default), bd-dolt, tk, board, omnigent, gh-projects, or command")
	global.StringVar(&opts.path, "path", "", "`directory` holding the tracker (default \".\")")
	global.StringVar(&opts.actor, "actor", "", "actor `name` recorded on claims and comments")
	global.DurationVar(&opts.timeout, "timeout", 0, "limit for each tracker call (default 30s)")
	global.BoolVar(&opts.readOnly, "read-only", false, "refuse every mutating command")

	if err := global.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return a.printHelp(global)
		}
		return asUsageError(err)
	}
	rest := global.Args()
	if len(rest) == 0 {
		return usageErrorf("missing command")
	}
	name, rest := rest[0], rest[1:]
	if name == "help" {
		if len(rest) == 0 {
			return a.printHelp(global)
		}
		name, rest = rest[0], []string{"-h"}
	}
	cmd, ok := findCommand(name)
	if !ok {
		return usageErrorf("unknown command %q", name)
	}

	// Arguments are fully parsed before the store is opened, so a usage error
	// never reaches a tracker.
	fs := a.newFlagSet(cmd.name)
	act, err := cmd.parse(a, fs, rest)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return a.printCommandHelp(cmd, fs)
		}
		return asUsageError(err)
	}

	cfg, err := buildConfig(global, opts)
	if err != nil {
		return err
	}
	store, err := open(cfg)
	if err != nil {
		return err
	}
	return act(ctx, store)
}

// newFlagSet returns a silent flag set that accepts -json, so the flag works
// both before and after the subcommand. Errors and help are printed by app.
func (a *app) newFlagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.BoolVar(&a.json, "json", a.json, "print JSON on stdout and JSON errors on stderr")
	return fs
}

// buildConfig loads -config when it was passed and applies the global flags
// that were passed on top of it.
func buildConfig(global *flag.FlagSet, opts globalFlags) (taskstore.Config, error) {
	passed := passedFlags(global)
	// A blank value is almost always an unset shell variable. Resolving it to a
	// default could point the command at a different tracker.
	for _, name := range []string{"config", "adapter", "path", "actor"} {
		if passed[name] && strings.TrimSpace(global.Lookup(name).Value.String()) == "" {
			return taskstore.Config{}, usageErrorf("-%s must not be blank", name)
		}
	}
	if passed["timeout"] && opts.timeout <= 0 {
		return taskstore.Config{}, usageErrorf("-timeout must be positive")
	}

	var cfg taskstore.Config
	if passed["config"] {
		loaded, err := taskstore.LoadConfig(opts.config)
		if err != nil {
			return taskstore.Config{}, err
		}
		cfg = loaded
	}
	if passed["adapter"] {
		cfg.Adapter = taskstore.AdapterKind(opts.adapter)
	}
	if passed["path"] {
		cfg.Path = opts.path
	}
	if passed["actor"] {
		cfg.Actor = opts.actor
	}
	if passed["timeout"] {
		cfg.Timeout = opts.timeout
	}
	if passed["read-only"] {
		cfg.ReadOnly = opts.readOnly
	}
	return taskstore.ResolveConfig(cfg), nil
}

// passedFlags reports which flags of fs were set on the command line.
func passedFlags(fs *flag.FlagSet) map[string]bool {
	passed := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { passed[f.Name] = true })
	return passed
}

func (a *app) printHelp(global *flag.FlagSet) error {
	fmt.Fprint(a.stdout, "usage: taskstore [global flags] <command> [arguments]\n\nCommands:\n")
	rows := make([][]string, 0, len(commands))
	for _, cmd := range commands {
		rows = append(rows, []string{"  " + cmd.name, cmd.summary})
	}
	if err := writeRows(a.stdout, rows); err != nil {
		return err
	}
	fmt.Fprint(a.stdout, "\nGlobal flags:\n")
	global.SetOutput(a.stdout)
	global.PrintDefaults()
	_, err := fmt.Fprint(a.stdout, "\nRun 'taskstore help <command>' for the flags of one command.\n")
	return err
}

func (a *app) printCommandHelp(cmd command, fs *flag.FlagSet) error {
	fmt.Fprintf(a.stdout, "usage: taskstore [global flags] %s\n\n%s\n\nFlags:\n", cmd.synopsis, cmd.summary)
	fs.SetOutput(a.stdout)
	fs.PrintDefaults()
	return nil
}
