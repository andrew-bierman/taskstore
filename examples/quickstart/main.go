// Command quickstart walks through the whole taskstore lifecycle against the
// bundled pure-stdlib custom adapter, so it runs with no tracker binaries
// installed.
//
// Run it from the repository root:
//
//	go run ./examples/quickstart
//	go run ./examples/quickstart -adapter /path/to/your/adapter
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/andrew-bierman/taskstore"
)

// options configures one quickstart run.
type options struct {
	// adapter is a prebuilt taskstore command protocol v1 binary. When empty,
	// run builds the bundled ./examples/custom-adapter from the repository root.
	adapter string
	// workDir holds the adapter binary and its tasks.json state file. When
	// empty, run creates a temporary directory and removes it on exit.
	workDir string
}

func main() {
	adapter := flag.String("adapter", "", "path to a prebuilt command protocol v1 adapter binary (default: build ./examples/custom-adapter)")
	flag.Parse()

	if err := run(context.Background(), os.Stdout, options{adapter: *adapter}); err != nil {
		fmt.Fprintln(os.Stderr, "quickstart:", err)
		os.Exit(1)
	}
}

// run prints a walkthrough of the task lifecycle and returns an error if any
// step fails.
func run(ctx context.Context, out io.Writer, opts options) error {
	dir := opts.workDir
	if dir == "" {
		tmp, err := os.MkdirTemp("", "taskstore-quickstart-")
		if err != nil {
			return fmt.Errorf("create temp dir: %w", err)
		}
		defer os.RemoveAll(tmp)
		dir = tmp
	}

	adapter, err := resolveAdapter(ctx, dir, opts.adapter)
	if err != nil {
		return err
	}
	stateFile := filepath.Join(dir, "tasks.json")

	store, err := openStore(dir, adapter, stateFile, "quickstart")
	if err != nil {
		return err
	}

	fmt.Fprintln(out, "TaskStore quickstart: full lifecycle against the bundled custom adapter")

	caps, err := store.Capabilities(ctx)
	if err != nil {
		return fmt.Errorf("capabilities: %w", err)
	}
	fmt.Fprintf(out, "1. capabilities: adapter=%s atomic_claim=%v metadata=%v mutable_labels=%v\n",
		taskstore.AdapterCommand, caps.AtomicClaim, caps.Metadata, caps.MutableLabels)

	first, err := store.Create(ctx, taskstore.CreateInput{
		Title:  "Write the quickstart",
		Labels: []string{"demo"},
	})
	if err != nil {
		return fmt.Errorf("create first task: %w", err)
	}
	second, err := store.Create(ctx, taskstore.CreateInput{Title: "Read PROTOCOL.md"})
	if err != nil {
		return fmt.Errorf("create second task: %w", err)
	}
	fmt.Fprintf(out, "2. create: %s %q (labels %v) and %s %q\n",
		first.ID, first.Title, first.Labels, second.ID, second.Title)

	ready, err := store.Ready(ctx, taskstore.ListQuery{})
	if err != nil {
		return fmt.Errorf("ready: %w", err)
	}
	fmt.Fprintf(out, "3. ready: %d task(s) ready\n", len(ready))

	claimed, err := store.Claim(ctx, first.ID)
	if err != nil {
		return fmt.Errorf("claim %s: %w", first.ID, err)
	}
	fmt.Fprintf(out, "4. claim: %s is %s, assignee %q\n", claimed.ID, claimed.Status, claimed.Assignee)

	if caps.AtomicClaim {
		rival, err := openStore(dir, adapter, stateFile, "rival-worker")
		if err != nil {
			return err
		}
		if _, err := rival.Claim(ctx, first.ID); !errors.Is(err, taskstore.ErrLostRace) {
			return fmt.Errorf("second claim on %s: got %v, want ErrLostRace", first.ID, err)
		}
		fmt.Fprintln(out, "5. rival claim: rejected, errors.Is(err, taskstore.ErrLostRace) is true")
	} else {
		fmt.Fprintln(out, "5. rival claim: skipped, this adapter does not report atomic_claim")
	}

	if err := store.Heartbeat(ctx, first.ID); err != nil {
		return fmt.Errorf("heartbeat %s: %w", first.ID, err)
	}
	if err := store.AddComment(ctx, first.ID, "quickstart walked the whole lifecycle"); err != nil {
		return fmt.Errorf("add comment on %s: %w", first.ID, err)
	}
	fmt.Fprintf(out, "6. heartbeat and comment on %s: ok\n", first.ID)

	reason := "quickstart finished"
	if err := store.Close(ctx, first.ID, taskstore.CloseInput{Reason: reason}); err != nil {
		return fmt.Errorf("close %s: %w", first.ID, err)
	}
	fmt.Fprintf(out, "7. close: %s closed (reason %q)\n", first.ID, reason)

	tasks, err := store.List(ctx, taskstore.ListQuery{IncludeClosed: true})
	if err != nil {
		return fmt.Errorf("list: %w", err)
	}
	fmt.Fprintln(out, "8. list (including closed):")
	for _, t := range tasks {
		fmt.Fprintf(out, "   %s  %-11s  %s\n", t.ID, t.Status, t.Title)
	}
	return nil
}

// openStore opens the command adapter store backed by the adapter binary.
func openStore(dir, adapter, stateFile, actor string) (taskstore.TaskStore, error) {
	store, err := taskstore.Open(taskstore.Config{
		Adapter: taskstore.AdapterCommand,
		Path:    dir,
		Actor:   actor,
		Command: []string{adapter, "-file", stateFile},
	})
	if err != nil {
		return nil, fmt.Errorf("open store as %s: %w", actor, err)
	}
	return store, nil
}

// resolveAdapter returns the adapter binary to run, building the bundled
// example into dir when no prebuilt binary was supplied.
func resolveAdapter(ctx context.Context, dir, prebuilt string) (string, error) {
	if prebuilt != "" {
		abs, err := filepath.Abs(prebuilt)
		if err != nil {
			return "", fmt.Errorf("resolve adapter %q: %w", prebuilt, err)
		}
		return abs, nil
	}
	if _, err := os.Stat("go.mod"); err != nil {
		return "", errors.New("no go.mod in the current directory: run this example from the repository root (go run ./examples/quickstart)")
	}
	bin := filepath.Join(dir, "custom-adapter")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.CommandContext(ctx, "go", "build", "-o", bin, "./examples/custom-adapter")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("build ./examples/custom-adapter: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	return bin, nil
}
