package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestAuditRevisionChangesOnEveryMutation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	res, rpcErr := callHandle(t, path, "create_task", "w", map[string]any{"title": "Rev"})
	if rpcErr != nil {
		t.Fatalf("create_task: %+v", rpcErr)
	}
	id := res.(issue).ID
	last := res.(issue).Revision
	for _, step := range []struct {
		method string
		params map[string]any
	}{
		{"claim", map[string]any{"id": id}},
		{"heartbeat", map[string]any{"id": id}},
		{"rename_task", map[string]any{"id": id, "title": "New", "if_assignee": "w"}},
		{"move_task", map[string]any{"id": id, "label": "x", "if_assignee": "w"}},
		{"put_metadata", map[string]any{"id": id, "key": "k", "value": "v"}},
		{"comment", map[string]any{"id": id, "body": "hi"}},
		{"release", map[string]any{"id": id}},
		{"defer", map[string]any{"id": id, "until": "2030-01-01T00:00:00Z"}},
		{"close", map[string]any{"id": id}},
	} {
		if _, rpcErr := callHandle(t, path, step.method, "w", step.params); rpcErr != nil {
			t.Fatalf("%s: %+v", step.method, rpcErr)
		}
		state, err := loadState(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := state.Tasks[0].Revision; got == last {
			t.Errorf("Revision still %q after %s", got, step.method)
		} else {
			last = got
		}
	}
}

// Writers killed at arbitrary points must leave a readable state file that
// holds every acknowledged task, and must not leave the lock held.
func TestAuditKilledWritersKeepAcknowledgedTasks(t *testing.T) {
	bin := buildCustomAdapterBinary(t)
	path := filepath.Join(t.TempDir(), "state.json")
	acked := map[string]bool{}
	killed := 0
	rng := rand.New(rand.NewSource(1))
	// The first run is left alone and sets the kill window, so kills land
	// throughout a write however slow the machine is.
	var window time.Duration
	for i := range 60 {
		payload, err := json.Marshal(request{Version: protocolVersion, Method: "create_task", Actor: "w",
			Params: mustMarshalParams(t, map[string]any{"title": fmt.Sprintf("t%d", i)})})
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(bin, "-file", path)
		cmd.Stdin = bytes.NewReader(payload)
		var out bytes.Buffer
		cmd.Stdout = &out
		start := time.Now()
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			if err := cmd.Wait(); err != nil {
				t.Fatalf("first create: %v", err)
			}
			window = 2 * time.Since(start)
		} else {
			timer := time.AfterFunc(time.Duration(rng.Int63n(int64(window))), func() { _ = cmd.Process.Kill() })
			if cmd.Wait() != nil {
				killed++
			}
			timer.Stop()
		}
		var resp struct {
			Result issue `json:"result"`
		}
		if json.Unmarshal(out.Bytes(), &resp) == nil && resp.Result.ID != "" {
			acked[resp.Result.ID] = true
		}
	}
	raw, rpcErr := runAdapterRPC(t, bin, path, request{Version: protocolVersion, Method: "dispatchable",
		Params: mustMarshalParams(t, map[string]any{"query": query{}})})
	if rpcErr != nil {
		t.Fatalf("dispatchable after kills: %+v", rpcErr)
	}
	var tasks []issue
	if err := json.Unmarshal(raw, &tasks); err != nil {
		t.Fatal(err)
	}
	have := map[string]bool{}
	for _, task := range tasks {
		if have[task.ID] {
			t.Errorf("duplicate ID %s", task.ID)
		}
		have[task.ID] = true
	}
	for id := range acked {
		if !have[id] {
			t.Errorf("acknowledged task %s was lost", id)
		}
	}
	t.Logf("%d of 60 creates acknowledged, %d killed, %d stored", len(acked), killed, len(tasks))
	if len(acked) == 0 {
		t.Error("no create was acknowledged, so nothing was tested")
	}
}

// create_task rejects a blank title and trims the rest, so rename_task must
// not be a way to store one.
func TestAuditRenameTaskRejectsBlankAndTrimsTitle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	res, rpcErr := callHandle(t, path, "create_task", "w", map[string]any{"title": "Original"})
	if rpcErr != nil {
		t.Fatalf("create_task: %+v", rpcErr)
	}
	id := res.(issue).ID

	if _, rpcErr := callHandle(t, path, "rename_task", "w", map[string]any{"id": id, "title": "  \t"}); rpcErr == nil || rpcErr.Code != "invalid_params" {
		t.Fatalf("rename_task to a blank title = %+v, want invalid_params", rpcErr)
	}
	if _, rpcErr := callHandle(t, path, "rename_task", "w", map[string]any{"id": id, "title": "  Renamed  "}); rpcErr != nil {
		t.Fatalf("rename_task: %+v", rpcErr)
	}
	state, err := loadState(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := state.Tasks[0].Title; got != "Renamed" {
		t.Fatalf("title = %q, want %q", got, "Renamed")
	}
	if got := state.Tasks[0].Revision; got != "2" {
		t.Fatalf("revision = %q, want 2: the rejected rename must not touch the task", got)
	}
}
