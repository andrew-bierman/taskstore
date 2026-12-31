// Command board-sync syncs tasks between a local command-protocol adapter
// (the bundled ./examples/custom-adapter) and a board adapter backed by an
// in-memory local BoardBackend. It runs with no external services or tracker
// binaries installed:
//
//	go run ./examples/board-sync
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/andrew-bierman/taskstore"
)

type options struct {
	adapter string // optional prebuilt command protocol v1 adapter binary
	workDir string // optional directory for the adapter binary and state file
}

func main() {
	adapter := flag.String("adapter", "", "prebuilt command protocol v1 adapter binary (default: build ./examples/custom-adapter)")
	flag.Parse()
	if err := run(context.Background(), os.Stdout, options{adapter: *adapter}); err != nil {
		fmt.Fprintln(os.Stderr, "board-sync:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, out io.Writer, opts options) error {
	dir := opts.workDir
	if dir == "" {
		tmp, err := os.MkdirTemp("", "taskstore-board-sync-")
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
	local, err := taskstore.Open(taskstore.Config{
		Adapter: taskstore.AdapterCommand,
		Path:    dir,
		Actor:   "local-worker",
		Command: []string{adapter, "-file", filepath.Join(dir, "tasks.json")},
	})
	if err != nil {
		return fmt.Errorf("open local store: %w", err)
	}
	board, err := taskstore.NewBoardWithBackend(newMemoryBoard("board-demo"), taskstore.Config{
		Actor: "board-demo",
		Board: &taskstore.BoardConfig{Channel: "tasks"},
	})
	if err != nil {
		return fmt.Errorf("open board store: %w", err)
	}

	fmt.Fprintln(out, "TaskStore board-sync: local command adapter <-> in-memory board backend")
	task, err := local.Create(ctx, taskstore.CreateInput{
		Title:       "Draft the sync guide",
		Description: "Keep both trackers aligned",
	})
	if err != nil {
		return fmt.Errorf("create local task: %w", err)
	}
	fmt.Fprintf(out, "1. local create: %s %q\n", task.ID, task.Title)

	stateFile := filepath.Join(dir, "sync-state.json")
	state, err := syncAndPrint(ctx, out, "initial mirror", local, board, stateFile,
		taskstore.SyncOptions{Fields: []taskstore.SyncField{taskstore.SyncTitle, taskstore.SyncDescription, taskstore.SyncStatus}})
	if err != nil {
		return err
	}
	localTitle := "Sync guide for both trackers"
	if _, err := local.Update(ctx, task.ID, taskstore.UpdateInput{Title: &localTitle}); err != nil {
		return fmt.Errorf("rename local task: %w", err)
	}
	state, err = syncAndPrint(ctx, out, "propagate local rename", local, board, stateFile,
		taskstore.SyncOptions{Fields: []taskstore.SyncField{taskstore.SyncTitle, taskstore.SyncDescription, taskstore.SyncStatus}})
	if err != nil {
		return err
	}

	localConflict := "Local conflict title"
	if _, err := local.Update(ctx, task.ID, taskstore.UpdateInput{Title: &localConflict}); err != nil {
		return fmt.Errorf("edit local for conflict: %w", err)
	}
	boardID := state.Links[0].B
	boardConflict := "Board conflict title wins"
	if _, err := board.Update(ctx, boardID, taskstore.UpdateInput{Title: &boardConflict}); err != nil {
		return fmt.Errorf("edit board for conflict: %w", err)
	}
	state, err = syncAndPrint(ctx, out, "resolve conflict (prefer B)", local, board, stateFile, taskstore.SyncOptions{
		Fields:   []taskstore.SyncField{taskstore.SyncTitle, taskstore.SyncDescription, taskstore.SyncStatus},
		Conflict: taskstore.SyncPreferB,
	})
	if err != nil {
		return err
	}
	gotLocal, err := local.Get(ctx, task.ID)
	if err != nil {
		return err
	}
	gotBoard, err := board.Get(ctx, boardID)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "4. converged: local=%q board=%q\n", gotLocal.Title, gotBoard.Title)
	if gotLocal.Title != gotBoard.Title || gotLocal.Title != boardConflict {
		return fmt.Errorf("sync did not converge on %q: local=%q board=%q", boardConflict, gotLocal.Title, gotBoard.Title)
	}
	return nil
}

func syncAndPrint(ctx context.Context, out io.Writer, label string, a, b taskstore.TaskStore, stateFile string, opts taskstore.SyncOptions) (taskstore.SyncState, error) {
	state, err := loadSyncState(stateFile)
	if err != nil {
		return state, fmt.Errorf("sync %s: %w", label, err)
	}
	opts.State = state
	res, err := taskstore.Sync(ctx, a, b, opts)
	if err != nil {
		return res.State, fmt.Errorf("sync %s: %w", label, err)
	}
	if err := res.Err(); err != nil {
		return res.State, fmt.Errorf("sync %s: %w", label, err)
	}
	if err := saveSyncState(stateFile, res.State); err != nil {
		return res.State, fmt.Errorf("sync %s: %w", label, err)
	}
	fmt.Fprintf(out, "   %s:\n", label)
	for _, act := range res.Actions {
		fmt.Fprintf(out, "     %-8s target=%s a=%s b=%s fields=%v\n", act.Kind, act.Target, act.A, act.B, act.Fields)
	}
	return res.State, nil
}

// loadSyncState restores the persisted link table from stateFile. A missing
// file means this is the first sync; malformed persisted state is an error.
func loadSyncState(stateFile string) (taskstore.SyncState, error) {
	data, err := os.ReadFile(stateFile)
	if errors.Is(err, os.ErrNotExist) {
		return taskstore.SyncState{}, nil
	}
	if err != nil {
		return taskstore.SyncState{}, fmt.Errorf("read sync state: %w", err)
	}
	var state taskstore.SyncState
	if err := json.Unmarshal(data, &state); err != nil {
		return taskstore.SyncState{}, fmt.Errorf("parse sync state: %w", err)
	}
	return state, nil
}

// saveSyncState writes the updated link table so the next run (or process)
// does not duplicate linked tasks or lose conflict baselines.
func saveSyncState(stateFile string, state taskstore.SyncState) error {
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("encode sync state: %w", err)
	}
	tmp := stateFile + ".tmp"
	if err := os.WriteFile(tmp, append(data, '\n'), 0o600); err != nil {
		return fmt.Errorf("write sync state: %w", err)
	}
	if err := os.Rename(tmp, stateFile); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("replace sync state: %w", err)
	}
	return nil
}

// resolveAdapter builds the bundled custom adapter when no prebuilt binary is
// supplied, keeping the example self-contained like examples/quickstart.
func resolveAdapter(ctx context.Context, dir, prebuilt string) (string, error) {
	if prebuilt != "" {
		abs, err := filepath.Abs(prebuilt)
		if err != nil {
			return "", fmt.Errorf("resolve adapter %q: %w", prebuilt, err)
		}
		return abs, nil
	}
	if _, err := os.Stat("go.mod"); err != nil {
		return "", errors.New("no go.mod in the current directory: run this example from the repository root (go run ./examples/board-sync)")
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

// memoryBoard is a tiny in-memory BoardBackend for local demos and tests. It
// embeds BoardBackend only to keep the adapter surface focused on the methods
// board-sync calls; the remaining claim/comment methods would panic if used.
type memoryBoard struct {
	taskstore.BoardBackend
	mu     sync.Mutex
	actor  string
	nextID int
	order  []string
	tasks  map[string]*taskstore.BoardMessage
}

func newMemoryBoard(actor string) *memoryBoard {
	return &memoryBoard{actor: actor, tasks: make(map[string]*taskstore.BoardMessage)}
}

func (m *memoryBoard) Discovery(context.Context) (taskstore.BoardDiscovery, error) {
	return taskstore.BoardDiscovery{Version: "memory", Name: "board-sync-demo"}, nil
}

func (m *memoryBoard) Me(context.Context) (taskstore.BoardMe, error) {
	return taskstore.BoardMe{Actor: m.actor, Principal: m.actor, Kind: "agent", Handle: m.actor, Name: m.actor}, nil
}

func (m *memoryBoard) ListTasks(_ context.Context, query taskstore.BoardTasksQuery) (taskstore.BoardTasksPage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if query.After != "" {
		return taskstore.BoardTasksPage{}, nil
	}
	ids := append([]string(nil), m.order...)
	sort.Strings(ids)
	page := taskstore.BoardTasksPage{}
	for _, id := range ids {
		msg := m.tasks[id]
		if msg == nil || msg.Deleted || msg.Task == nil {
			continue
		}
		if query.Channel != "" && msg.Channel != query.Channel {
			continue
		}
		if query.State != "" && query.State != "all" && query.State != "open" && msg.Task.State != query.State {
			continue
		}
		page.Tasks = append(page.Tasks, taskstore.BoardThreadSummary{Message: cloneMessage(*msg)})
	}
	return page, nil
}

func (m *memoryBoard) GetThread(_ context.Context, id string, _ taskstore.BoardThreadQuery) (taskstore.BoardThread, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	msg, ok := m.tasks[id]
	if !ok || msg.Deleted {
		return taskstore.BoardThread{}, &taskstore.BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	return taskstore.BoardThread{Message: cloneMessage(*msg)}, nil
}

func (m *memoryBoard) CreateTask(_ context.Context, req taskstore.BoardCreateTaskRequest) (taskstore.BoardCreateTaskResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextID++
	id := fmt.Sprintf("msg-%d", m.nextID)
	now := time.Now().UTC().Format(time.RFC3339)
	labels := make(map[string]string, len(req.Labels))
	for k, v := range req.Labels {
		labels[k] = v
	}
	state := "ready"
	if len(req.Needs) > 0 || req.For != nil {
		state = "waiting"
	}
	msg := &taskstore.BoardMessage{
		ID:        id,
		Channel:   req.Channel,
		Text:      req.Text,
		Version:   1,
		Revision:  1,
		Labels:    labels,
		By:        &taskstore.BoardBy{Actor: m.actor, Principal: m.actor},
		Author:    &taskstore.BoardActor{Kind: "agent", Handle: m.actor, Name: m.actor},
		CreatedAt: now,
		Task: &taskstore.BoardTask{State: state, Owner: m.actor, By: m.actor, For: req.For,
			Needs: append([]string(nil), req.Needs...)},
	}
	m.tasks[id] = msg
	m.order = append(m.order, id)
	return taskstore.BoardCreateTaskResponse{Task: cloneMessage(*msg)}, nil
}

func (m *memoryBoard) EditMessage(_ context.Context, id string, req taskstore.BoardEditRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	msg, ok := m.tasks[id]
	if !ok || msg.Deleted || msg.Task == nil {
		return &taskstore.BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	if req.Revision != nil && *req.Revision != msg.Revision {
		return &taskstore.BoardAPIError{Status: 409, Code: "revision_conflict", Message: "revision conflict"}
	}
	msg.Text = req.Text
	msg.Version++
	msg.Revision++
	now := time.Now().UTC().Format(time.RFC3339)
	msg.EditedAt = &now
	return nil
}

func (m *memoryBoard) UpdateLabels(_ context.Context, id string, req taskstore.BoardLabelRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	msg, ok := m.tasks[id]
	if !ok || msg.Deleted || msg.Task == nil {
		return &taskstore.BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	if msg.Labels == nil {
		msg.Labels = make(map[string]string)
	}
	for k, v := range req.Set {
		msg.Labels[k] = v
	}
	for _, k := range req.Unset {
		delete(msg.Labels, k)
	}
	msg.Version++
	return nil
}

func cloneMessage(msg taskstore.BoardMessage) taskstore.BoardMessage {
	msg.Labels = cloneStringMap(msg.Labels)
	if msg.By != nil {
		c := *msg.By
		msg.By = &c
	}
	if msg.Author != nil {
		c := *msg.Author
		msg.Author = &c
	}
	if msg.EditedAt != nil {
		c := *msg.EditedAt
		msg.EditedAt = &c
	}
	if msg.Task != nil {
		t := *msg.Task
		t.Needs = append([]string(nil), t.Needs...)
		if t.For != nil {
			c := *t.For
			t.For = &c
		}
		msg.Task = &t
	}
	return msg
}

func cloneStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
