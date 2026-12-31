package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/andrew-bierman/taskstore"
)

func TestRevisionCapabilitiesAndEmptyStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.json")

	res, rpcErr := callHandle(t, path, "capabilities", "worker-1", map[string]any{})
	if rpcErr != nil {
		t.Fatalf("capabilities error: %+v", rpcErr)
	}
	caps, ok := res.(capabilities)
	if !ok {
		t.Fatalf("expected capabilities, got %T", res)
	}
	if !caps.Revision {
		t.Fatalf("capabilities.Revision = false, want true")
	}

	rev1, rpcErr := callHandle(t, path, "revision", "worker-1", map[string]any{})
	if rpcErr != nil {
		t.Fatalf("revision on empty store error: %+v", rpcErr)
	}
	token1, ok := rev1.(string)
	if !ok || token1 == "" {
		t.Fatalf("revision = %#v, want non-empty string", rev1)
	}

	emptySum := sha256.Sum256(nil)
	want := "sha256:" + hex.EncodeToString(emptySum[:])
	if token1 != want {
		t.Fatalf("empty store revision = %q, want %q", token1, want)
	}

	// Read-only dispatchable on missing store must not change revision.
	if _, rpcErr := callHandle(t, path, "dispatchable", "worker-1", map[string]any{}); rpcErr != nil {
		t.Fatalf("dispatchable error: %+v", rpcErr)
	}
	rev2, rpcErr := callHandle(t, path, "revision", "worker-1", map[string]any{})
	if rpcErr != nil {
		t.Fatalf("second revision error: %+v", rpcErr)
	}
	if rev2 != token1 {
		t.Fatalf("revision changed across read-only empty store: %q -> %q", token1, rev2)
	}
}

func TestRevisionStabilityAndMutationAdvancement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")

	getRev := func() string {
		t.Helper()
		res, rpcErr := callHandle(t, path, "revision", "worker-1", map[string]any{})
		if rpcErr != nil {
			t.Fatalf("revision error: %+v", rpcErr)
		}
		tok, ok := res.(string)
		if !ok || tok == "" || !strings.HasPrefix(tok, "sha256:") {
			t.Fatalf("revision = %#v, want sha256:... string", res)
		}
		return tok
	}

	prev := getRev()

	res, rpcErr := callHandle(t, path, "create_task", "worker-1", map[string]any{
		"title": "Revision test task",
	})
	if rpcErr != nil {
		t.Fatalf("create_task error: %+v", rpcErr)
	}
	id := res.(issue).ID

	afterCreate := getRev()
	if afterCreate == prev {
		t.Fatalf("revision did not advance after create_task: %q", afterCreate)
	}

	// Reads must leave revision unchanged.
	if _, rpcErr := callHandle(t, path, "dispatchable", "worker-1", map[string]any{}); rpcErr != nil {
		t.Fatalf("dispatchable error: %+v", rpcErr)
	}
	if _, rpcErr := callHandle(t, path, "get_metadata", "worker-1", map[string]any{"id": id, "key": "k"}); rpcErr != nil {
		t.Fatalf("get_metadata error: %+v", rpcErr)
	}
	if got := getRev(); got != afterCreate {
		t.Fatalf("revision changed on read: %q -> %q", afterCreate, got)
	}

	// Mutations must advance revision.
	steps := []struct {
		name   string
		method string
		params map[string]any
	}{
		{"put_metadata", "put_metadata", map[string]any{"id": id, "key": "k", "value": "v"}},
		{"rename_task", "rename_task", map[string]any{"id": id, "title": "Renamed", "if_status": "open", "if_assignee": ""}},
		{"move_task", "move_task", map[string]any{"id": id, "label": "ops", "if_status": "open", "if_assignee": ""}},
		{"claim", "claim", map[string]any{"id": id}},
		{"close", "close", map[string]any{"id": id, "if_assignee": "worker-1", "reason": "done"}},
	}

	prev = afterCreate
	for _, step := range steps {
		if _, rpcErr := callHandle(t, path, step.method, "worker-1", step.params); rpcErr != nil {
			t.Fatalf("%s error: %+v", step.name, rpcErr)
		}
		cur := getRev()
		if cur == prev {
			t.Fatalf("revision did not advance after %s: %q", step.name, cur)
		}
		prev = cur
	}
}

func TestCommandRevisionIntegration(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "custom-adapter")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	build := exec.Command("go", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build custom-adapter: %v\n%s", err, out)
	}

	stateFile := filepath.Join(dir, "tasks.json")
	store, err := taskstore.Open(taskstore.Config{
		Adapter: taskstore.AdapterCommand,
		Path:    dir,
		Actor:   "worker-1",
		Command: []string{bin, "-file", stateFile},
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	ctx := context.Background()
	caps, err := store.Capabilities(ctx)
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	if !caps.Revision {
		t.Fatalf("Capabilities.Revision = false, want true")
	}

	revStore, ok := store.(taskstore.Revisioner)
	if !ok {
		t.Fatalf("%T does not implement taskstore.Revisioner", store)
	}

	rev0, err := revStore.Revision(ctx)
	if err != nil {
		t.Fatalf("Revision(empty): %v", err)
	}
	if rev0 == "" {
		t.Fatal("Revision(empty) returned empty string")
	}

	if _, err := store.List(ctx, taskstore.ListQuery{}); err != nil {
		t.Fatalf("List: %v", err)
	}
	revAfterList, err := revStore.Revision(ctx)
	if err != nil {
		t.Fatalf("Revision(after List): %v", err)
	}
	if revAfterList != rev0 {
		t.Fatalf("Revision changed on read-only List: %q -> %q", rev0, revAfterList)
	}

	created, err := store.Create(ctx, taskstore.CreateInput{Title: "Command revision probe"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	revAfterCreate, err := revStore.Revision(ctx)
	if err != nil {
		t.Fatalf("Revision(after Create): %v", err)
	}
	if revAfterCreate == rev0 {
		t.Fatalf("Revision did not advance after Create: %q", revAfterCreate)
	}

	if err := store.Close(ctx, created.ID, taskstore.CloseInput{Reason: "done"}); err != nil {
		t.Fatalf("Close: %v", err)
	}
	revAfterClose, err := revStore.Revision(ctx)
	if err != nil {
		t.Fatalf("Revision(after Close): %v", err)
	}
	if revAfterClose == revAfterCreate {
		t.Fatalf("Revision did not advance after Close: %q", revAfterClose)
	}
}
