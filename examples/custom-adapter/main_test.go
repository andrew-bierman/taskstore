package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/andrew-bierman/taskstore"
)

func mustMarshalParams(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal params: %v", err)
	}
	return b
}

func callHandle(t *testing.T, path, method, actor string, params any) (any, *rpcError) {
	t.Helper()
	return handle(path, request{
		Version: protocolVersion,
		Method:  method,
		Actor:   actor,
		Params:  mustMarshalParams(t, params),
	})
}

func TestHandleAllMethods(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")

	// 1. capabilities
	res, rpcErr := callHandle(t, path, "capabilities", "worker-1", map[string]any{})
	if rpcErr != nil {
		t.Fatalf("capabilities error: %+v", rpcErr)
	}
	caps, ok := res.(capabilities)
	if !ok {
		t.Fatalf("expected capabilities, got %T", res)
	}
	if !caps.RenameTask || !caps.MoveTask || !caps.Metadata || !caps.MutableLabels {
		t.Fatalf("unexpected capabilities: %+v", caps)
	}
	if caps.AtomicClaim != atomicClaimSupported {
		t.Fatalf("AtomicClaim=%v, want %v", caps.AtomicClaim, atomicClaimSupported)
	}

	// 2. create_task
	res, rpcErr = callHandle(t, path, "create_task", "worker-1", map[string]any{
		"title":  "Initial title",
		"labels": []string{"backend", "backend", " ops "},
	})
	if rpcErr != nil {
		t.Fatalf("create_task error: %+v", rpcErr)
	}
	created, ok := res.(issue)
	if !ok || created.ID != "task-1" || created.Status != "open" {
		t.Fatalf("unexpected created task: %+v", res)
	}
	if !slices.Equal(created.Labels, []string{"backend", "ops"}) {
		t.Fatalf("unexpected normalized labels: %v", created.Labels)
	}

	// 3. rename_task
	if _, rpcErr := callHandle(t, path, "rename_task", "worker-1", map[string]any{
		"id":          created.ID,
		"title":       "Renamed title",
		"if_status":   "open",
		"if_assignee": "",
	}); rpcErr != nil {
		t.Fatalf("rename_task error: %+v", rpcErr)
	}

	// 4. move_task (add + remove)
	if _, rpcErr := callHandle(t, path, "move_task", "worker-1", map[string]any{
		"id":            created.ID,
		"label":         "urgent",
		"remove_labels": []string{"ops"},
		"if_status":     "open",
		"if_assignee":   "",
	}); rpcErr != nil {
		t.Fatalf("move_task error: %+v", rpcErr)
	}

	// 5. put_metadata & 6. get_metadata
	if _, rpcErr := callHandle(t, path, "put_metadata", "worker-1", map[string]any{
		"id":    created.ID,
		"key":   "lane",
		"value": "ci",
	}); rpcErr != nil {
		t.Fatalf("put_metadata error: %+v", rpcErr)
	}
	metaVal, rpcErr := callHandle(t, path, "get_metadata", "worker-1", map[string]any{
		"id":  created.ID,
		"key": "lane",
	})
	if rpcErr != nil || metaVal != "ci" {
		t.Fatalf("get_metadata = (%v, %+v), want ci", metaVal, rpcErr)
	}
	unsetVal, rpcErr := callHandle(t, path, "get_metadata", "worker-1", map[string]any{
		"id":  created.ID,
		"key": "missing",
	})
	if rpcErr != nil || unsetVal != "" {
		t.Fatalf("get_metadata unset = (%v, %+v), want empty string", unsetVal, rpcErr)
	}

	// 7. dispatchable
	res, rpcErr = callHandle(t, path, "dispatchable", "worker-1", map[string]any{
		"query": query{
			Statuses: []string{"open"},
			Labels:   []string{"backend", "urgent"},
			Metadata: map[string]string{"lane": "ci"},
		},
	})
	if rpcErr != nil {
		t.Fatalf("dispatchable error: %+v", rpcErr)
	}
	list := res.([]issue)
	if len(list) != 1 || list[0].Title != "Renamed title" {
		t.Fatalf("unexpected dispatchable result: %+v", list)
	}

	// 8. claim
	res, rpcErr = callHandle(t, path, "claim", "worker-1", map[string]any{"id": created.ID})
	if rpcErr != nil {
		t.Fatalf("claim error: %+v", rpcErr)
	}
	claimed := res.(issue)
	if claimed.Status != "in_progress" || claimed.Assignee != "worker-1" {
		t.Fatalf("unexpected claimed task: %+v", claimed)
	}

	// 9. heartbeat
	if _, rpcErr := callHandle(t, path, "heartbeat", "worker-1", map[string]any{"id": created.ID}); rpcErr != nil {
		t.Fatalf("heartbeat error: %+v", rpcErr)
	}

	// 10. comment
	if _, rpcErr := callHandle(t, path, "comment", "worker-1", map[string]any{
		"id":   created.ID,
		"body": "all green",
	}); rpcErr != nil {
		t.Fatalf("comment error: %+v", rpcErr)
	}

	// 11. release
	if _, rpcErr := callHandle(t, path, "release", "worker-1", map[string]any{"id": created.ID}); rpcErr != nil {
		t.Fatalf("release error: %+v", rpcErr)
	}

	// 12. defer
	if _, rpcErr := callHandle(t, path, "defer", "worker-1", map[string]any{
		"id":     created.ID,
		"until":  "2027-01-01T00:00:00Z",
		"reason": "waiting",
	}); rpcErr != nil {
		t.Fatalf("defer error: %+v", rpcErr)
	}

	// 13. close
	if _, rpcErr := callHandle(t, path, "close", "worker-1", map[string]any{
		"id":          created.ID,
		"if_assignee": "",
		"reason":      "done",
	}); rpcErr != nil {
		t.Fatalf("close error: %+v", rpcErr)
	}

	// Verify closed task hidden unless IncludeClosed is true.
	res, rpcErr = callHandle(t, path, "dispatchable", "worker-1", map[string]any{
		"query": query{IncludeClosed: false},
	})
	if rpcErr != nil || len(res.([]issue)) != 0 {
		t.Fatalf("expected closed task hidden, got %+v, err=%+v", res, rpcErr)
	}
	res, rpcErr = callHandle(t, path, "dispatchable", "worker-1", map[string]any{
		"query": query{IncludeClosed: true},
	})
	if rpcErr != nil || len(res.([]issue)) != 1 || res.([]issue)[0].Status != "closed" {
		t.Fatalf("expected closed task included, got %+v, err=%+v", res, rpcErr)
	}
}

func TestOwnershipEmptyActorAndClosedTaskGuards(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")

	res, rpcErr := callHandle(t, path, "create_task", "worker-a", map[string]any{"title": "Owned task"})
	if rpcErr != nil {
		t.Fatalf("create_task: %+v", rpcErr)
	}
	id := res.(issue).ID

	// Cannot release or heartbeat an open task.
	if _, err := callHandle(t, path, "release", "worker-a", map[string]any{"id": id}); err == nil || err.Code != "not_owner" {
		t.Fatalf("release open task: got %+v, want not_owner", err)
	}
	if _, err := callHandle(t, path, "heartbeat", "worker-a", map[string]any{"id": id}); err == nil || err.Code != "not_owner" {
		t.Fatalf("heartbeat open task: got %+v, want not_owner", err)
	}

	// Claim by worker-a.
	if _, err := callHandle(t, path, "claim", "worker-a", map[string]any{"id": id}); err != nil {
		t.Fatalf("claim by worker-a: %+v", err)
	}

	// Empty actor must not claim, release, or heartbeat a task owned by worker-a.
	if _, err := callHandle(t, path, "claim", "", map[string]any{"id": id}); err == nil || err.Code != "lost_race" {
		t.Fatalf("empty actor claim on worker-a task: got %+v, want lost_race", err)
	}
	if _, err := callHandle(t, path, "release", "", map[string]any{"id": id}); err == nil || err.Code != "not_owner" {
		t.Fatalf("empty actor release on worker-a task: got %+v, want not_owner", err)
	}
	if _, err := callHandle(t, path, "heartbeat", "", map[string]any{"id": id}); err == nil || err.Code != "not_owner" {
		t.Fatalf("empty actor heartbeat on worker-a task: got %+v, want not_owner", err)
	}

	// Another named actor must also be rejected.
	if _, err := callHandle(t, path, "claim", "worker-b", map[string]any{"id": id}); err == nil || err.Code != "lost_race" {
		t.Fatalf("worker-b claim: got %+v, want lost_race", err)
	}
	if _, err := callHandle(t, path, "release", "worker-b", map[string]any{"id": id}); err == nil || err.Code != "not_owner" {
		t.Fatalf("worker-b release: got %+v, want not_owner", err)
	}
	if _, err := callHandle(t, path, "heartbeat", "worker-b", map[string]any{"id": id}); err == nil || err.Code != "not_owner" {
		t.Fatalf("worker-b heartbeat: got %+v, want not_owner", err)
	}

	// Guarded close with wrong if_assignee fails with lost_race.
	if _, err := callHandle(t, path, "close", "worker-b", map[string]any{
		"id":          id,
		"if_assignee": "worker-b",
	}); err == nil || err.Code != "lost_race" {
		t.Fatalf("close wrong if_assignee: got %+v, want lost_race", err)
	}

	// Close with matching if_assignee succeeds.
	if _, err := callHandle(t, path, "close", "worker-a", map[string]any{
		"id":          id,
		"if_assignee": "worker-a",
		"reason":      "finished",
	}); err != nil {
		t.Fatalf("close matching if_assignee: %+v", err)
	}

	// Closed task must reject release (not_owner), heartbeat (not_owner), and claim (lost_race).
	if _, err := callHandle(t, path, "release", "worker-a", map[string]any{"id": id}); err == nil || err.Code != "not_owner" {
		t.Fatalf("release closed task: got %+v, want not_owner", err)
	}
	if _, err := callHandle(t, path, "heartbeat", "worker-a", map[string]any{"id": id}); err == nil || err.Code != "not_owner" {
		t.Fatalf("heartbeat closed task: got %+v, want not_owner", err)
	}
	if _, err := callHandle(t, path, "claim", "worker-a", map[string]any{"id": id}); err == nil || err.Code != "lost_race" {
		t.Fatalf("claim closed task: got %+v, want lost_race", err)
	}

	// Task claimed with empty actor must reject re-claim by empty or named actor.
	res2, rpcErr := callHandle(t, path, "create_task", "", map[string]any{"title": "Anonymous claim"})
	if rpcErr != nil {
		t.Fatalf("create_task 2: %+v", rpcErr)
	}
	id2 := res2.(issue).ID
	if _, err := callHandle(t, path, "claim", "", map[string]any{"id": id2}); err != nil {
		t.Fatalf("anonymous initial claim: %+v", err)
	}
	if _, err := callHandle(t, path, "claim", "", map[string]any{"id": id2}); err == nil || err.Code != "lost_race" {
		t.Fatalf("anonymous second claim: got %+v, want lost_race", err)
	}
	if _, err := callHandle(t, path, "claim", "worker-a", map[string]any{"id": id2}); err == nil || err.Code != "lost_race" {
		t.Fatalf("named claim on anonymously claimed task: got %+v, want lost_race", err)
	}
	if _, err := callHandle(t, path, "heartbeat", "", map[string]any{"id": id2}); err != nil {
		t.Fatalf("anonymous heartbeat: %+v", err)
	}
	if _, err := callHandle(t, path, "release", "", map[string]any{"id": id2}); err != nil {
		t.Fatalf("anonymous release: %+v", err)
	}
}

func TestHandleErrorCodes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")

	if _, err := callHandle(t, path, "unknown_rpc", "w1", map[string]any{}); err == nil || err.Code != "unsupported" {
		t.Fatalf("unknown method: got %+v, want unsupported", err)
	}
	if _, err := callHandle(t, path, "create_task", "w1", map[string]any{"title": "   "}); err == nil || err.Code != "invalid_params" {
		t.Fatalf("blank title: got %+v, want invalid_params", err)
	}
	if _, err := handle(path, request{Version: 1, Method: "claim", Actor: "w1", Params: json.RawMessage(`{invalid`)}); err == nil || err.Code != "invalid_params" {
		t.Fatalf("malformed params: got %+v, want invalid_params", err)
	}
	for _, method := range []string{"rename_task", "defer", "claim", "release", "heartbeat", "close", "move_task", "comment", "get_metadata", "put_metadata"} {
		if _, err := callHandle(t, path, method, "w1", map[string]any{"id": "task-missing"}); err == nil || err.Code != "not_found" {
			t.Fatalf("%s missing id: got %+v, want not_found", method, err)
		}
	}
}

func TestCreateTaskPersistsOptionalFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")

	res, rpcErr := callHandle(t, path, "create_task", "worker-1", map[string]any{
		"title":       "Full ticket",
		"description": "Needs a second look",
		"type":        "bug",
		"priority":    2,
		"assignee":    "worker-1",
		"labels":      []string{"triage"},
	})
	if rpcErr != nil {
		t.Fatalf("create_task error: %+v", rpcErr)
	}
	created, ok := res.(issue)
	if !ok {
		t.Fatalf("expected issue, got %T", res)
	}
	if created.Description != "Needs a second look" || created.Type != "bug" || created.Priority != 2 || created.Assignee != "worker-1" {
		t.Fatalf("create_task dropped optional fields: %+v", created)
	}

	// The optional fields must round-trip through the JSON state file and the
	// dispatchable output.
	res, rpcErr = callHandle(t, path, "dispatchable", "worker-1", map[string]any{
		"query": query{IDs: []string{created.ID}, Unlimited: true},
	})
	if rpcErr != nil {
		t.Fatalf("dispatchable error: %+v", rpcErr)
	}
	list, ok := res.([]issue)
	if !ok || len(list) != 1 {
		t.Fatalf("unexpected dispatchable result: %+v", res)
	}
	if list[0].Description != "Needs a second look" || list[0].Type != "bug" || list[0].Priority != 2 || list[0].Assignee != "worker-1" {
		t.Fatalf("dispatchable lost optional fields: %+v", list[0])
	}

	// Omitting the optional params must keep working and leave them empty.
	res, rpcErr = callHandle(t, path, "create_task", "worker-1", map[string]any{"title": "Plain ticket"})
	if rpcErr != nil {
		t.Fatalf("plain create_task error: %+v", rpcErr)
	}
	plain := res.(issue)
	if plain.Description != "" || plain.Type != "" || plain.Priority != 0 || plain.Assignee != "" {
		t.Fatalf("plain create_task = %+v, want empty optional fields", plain)
	}

	// Guards derived from the task's current state must accept a claimed task
	// and reject a stale expectation.
	if _, err := callHandle(t, path, "claim", "worker-1", map[string]any{"id": created.ID}); err != nil {
		t.Fatalf("claim: %+v", err)
	}
	if _, err := callHandle(t, path, "rename_task", "worker-1", map[string]any{
		"id":          created.ID,
		"title":       "Renamed while claimed",
		"if_status":   "in_progress",
		"if_assignee": "worker-1",
	}); err != nil {
		t.Fatalf("rename_task with current-state guards: %+v", err)
	}
	if _, err := callHandle(t, path, "move_task", "worker-1", map[string]any{
		"id":            created.ID,
		"label":         "urgent",
		"remove_labels": []string{},
		"if_status":     "in_progress",
		"if_assignee":   "worker-1",
	}); err != nil {
		t.Fatalf("move_task with current-state guards: %+v", err)
	}
	if _, err := callHandle(t, path, "rename_task", "worker-2", map[string]any{
		"id":          created.ID,
		"title":       "Stale rename",
		"if_status":   "open",
		"if_assignee": "",
	}); err == nil || err.Code != "lost_race" {
		t.Fatalf("rename_task with stale guards: got %+v, want lost_race", err)
	}
}

func TestMatchesQueryAndCheckGuards(t *testing.T) {
	openTask := issue{
		ID:       "task-1",
		Status:   "open",
		Assignee: "",
		Labels:   []string{"api", "p1"},
		Metadata: map[string]string{"env": "prod"},
	}
	closedTask := issue{ID: "task-2", Status: "closed"}
	assignedOpen := issue{ID: "task-3", Status: "open", Assignee: "alice"}

	if !matchesQuery(openTask, query{
		IDs:      []string{"task-1"},
		Statuses: []string{"open"},
		Labels:   []string{"api"},
		Metadata: map[string]string{"env": "prod"},
	}) {
		t.Fatal("expected openTask to match query")
	}
	if matchesQuery(openTask, query{Labels: []string{"api", "missing"}}) {
		t.Fatal("expected label mismatch to fail")
	}
	if matchesQuery(openTask, query{Metadata: map[string]string{"env": "staging"}}) {
		t.Fatal("expected metadata mismatch to fail")
	}
	if matchesQuery(closedTask, query{}) {
		t.Fatal("expected closed task to be excluded by default")
	}
	if !matchesQuery(closedTask, query{IncludeClosed: true}) {
		t.Fatal("expected closed task to match when IncludeClosed=true")
	}

	if err := checkGuards(&openTask, "open", ""); err != nil {
		t.Fatalf("expected open unassigned guard to pass: %+v", err)
	}
	if err := checkGuards(&openTask, "in_progress", ""); err == nil || err.Code != "lost_race" {
		t.Fatalf("expected status mismatch lost_race, got %+v", err)
	}
	if err := checkGuards(&assignedOpen, "open", ""); err == nil || err.Code != "lost_race" {
		t.Fatalf("expected assigned task to fail empty if_assignee guard, got %+v", err)
	}
	if err := checkGuards(&assignedOpen, "open", "alice"); err != nil {
		t.Fatalf("expected matching assignee guard to pass: %+v", err)
	}
	claimed := issue{ID: "task-4", Status: "in_progress", Assignee: "alice"}
	if err := checkGuards(&claimed, "in_progress", "alice"); err != nil {
		t.Fatalf("expected guards derived from a claimed task's current state to pass: %+v", err)
	}
	if err := checkGuards(&claimed, "open", ""); err == nil || err.Code != "lost_race" {
		t.Fatalf("expected stale open/unassigned guard to fail, got %+v", err)
	}
}

func buildCustomAdapterBinary(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "custom-adapter")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", bin, ".")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("build custom-adapter binary: %v\n%s", err, string(out))
	}
	return bin
}

func runAdapterRPC(t *testing.T, bin, statePath string, req request) (json.RawMessage, *rpcError) {
	t.Helper()
	payload, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	cmd := exec.Command(bin, "-file", statePath)
	cmd.Stdin = bytes.NewReader(append(payload, '\n'))
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("run %s (%s): %v (stderr=%s)", bin, req.Method, err, stderr.String())
	}
	var env struct {
		Version int             `json:"version"`
		Result  json.RawMessage `json:"result"`
		Error   *rpcError       `json:"error"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &env); err != nil {
		t.Fatalf("decode response %q: %v", stdout.String(), err)
	}
	if env.Version != protocolVersion {
		t.Fatalf("unexpected protocol version %d", env.Version)
	}
	return env.Result, env.Error
}

func TestConcurrentSubprocessLocking(t *testing.T) {
	if !atomicClaimSupported {
		t.Skip("sidecar file locking is only implemented on Unix")
	}

	bin := buildCustomAdapterBinary(t)
	statePath := filepath.Join(t.TempDir(), "concurrent.json")

	const n = 12
	var wg sync.WaitGroup
	ids := make(chan string, n)
	errs := make(chan error, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			raw, rpcErr := runAdapterRPC(t, bin, statePath, request{
				Version: protocolVersion,
				Method:  "create_task",
				Actor:   fmt.Sprintf("creator-%d", idx),
				Params:  mustMarshalParams(t, map[string]any{"title": fmt.Sprintf("Task %d", idx)}),
			})
			if rpcErr != nil {
				errs <- fmt.Errorf("create %d: %+v", idx, rpcErr)
				return
			}
			var created issue
			if err := json.Unmarshal(raw, &created); err != nil {
				errs <- err
				return
			}
			ids <- created.ID
		}(i)
	}
	wg.Wait()
	close(ids)
	close(errs)

	for err := range errs {
		t.Fatalf("concurrent create failed: %v", err)
	}

	seen := map[string]bool{}
	for id := range ids {
		if seen[id] {
			t.Fatalf("duplicate task ID created under concurrency: %s", id)
		}
		seen[id] = true
	}
	if len(seen) != n {
		t.Fatalf("created %d unique IDs, want %d", len(seen), n)
	}

	// Verify all N tasks persisted to disk without lost updates.
	rawList, rpcErr := runAdapterRPC(t, bin, statePath, request{
		Version: protocolVersion,
		Method:  "dispatchable",
		Actor:   "checker",
		Params:  mustMarshalParams(t, map[string]any{"query": query{Unlimited: true}}),
	})
	if rpcErr != nil {
		t.Fatalf("dispatchable after concurrent creates: %+v", rpcErr)
	}
	var persisted []issue
	if err := json.Unmarshal(rawList, &persisted); err != nil {
		t.Fatalf("decode persisted tasks: %v", err)
	}
	if len(persisted) != n {
		t.Fatalf("persisted %d tasks, want %d", len(persisted), n)
	}

	// Verify concurrent claims on one task yield exactly one winner.
	targetID := persisted[0].ID
	const claimers = 8
	var claimWG sync.WaitGroup
	results := make(chan string, claimers)
	for i := 0; i < claimers; i++ {
		claimWG.Add(1)
		go func(idx int) {
			defer claimWG.Done()
			_, rpcErr := runAdapterRPC(t, bin, statePath, request{
				Version: protocolVersion,
				Method:  "claim",
				Actor:   fmt.Sprintf("worker-%d", idx),
				Params:  mustMarshalParams(t, map[string]any{"id": targetID}),
			})
			if rpcErr == nil {
				results <- "won"
				return
			}
			results <- rpcErr.Code
		}(i)
	}
	claimWG.Wait()
	close(results)

	wins, losses := 0, 0
	for r := range results {
		switch r {
		case "won":
			wins++
		case "lost_race":
			losses++
		default:
			t.Fatalf("unexpected claim outcome: %s", r)
		}
	}
	if wins != 1 || losses != claimers-1 {
		t.Fatalf("concurrent claim results: wins=%d losses=%d, want wins=1 losses=%d", wins, losses, claimers-1)
	}
}

func TestEndToEndWithTaskStoreCommandAdapter(t *testing.T) {
	bin := buildCustomAdapterBinary(t)
	dir := t.TempDir()
	stateFile := filepath.Join(dir, "tasks.json")

	openAs := func(actor string) taskstore.TaskStore {
		t.Helper()
		s, err := taskstore.Open(taskstore.Config{
			Adapter: taskstore.AdapterCommand,
			Path:    dir,
			Actor:   actor,
			Command: []string{bin, "-file", stateFile},
			Timeout: 10 * time.Second,
		})
		if err != nil {
			t.Fatalf("Open(%s): %v", actor, err)
		}
		return s
	}

	storeA := openAs("worker-a")
	storeB := openAs("worker-b")
	ctx := context.Background()

	caps, err := storeA.Capabilities(ctx)
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	if !caps.RenameTask || !caps.MoveTask || caps.AtomicClaim != atomicClaimSupported {
		t.Fatalf("unexpected capabilities: %+v", caps)
	}

	created, err := storeA.Create(ctx, taskstore.CreateInput{
		Title:    "Integrate custom adapter",
		Labels:   []string{"integration"},
		Metadata: map[string]string{"source": "e2e"},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	val, err := storeA.GetMetadata(ctx, created.ID, "source")
	if err != nil || val != "e2e" {
		t.Fatalf("GetMetadata = (%q, %v), want e2e", val, err)
	}

	newTitle := "Integrate custom adapter v1"
	updated, err := storeA.Update(ctx, created.ID, taskstore.UpdateInput{Title: &newTitle})
	if err != nil || updated.Title != newTitle {
		t.Fatalf("Update title = (%+v, %v)", updated, err)
	}

	if err := storeA.AddLabel(ctx, created.ID, "ready"); err != nil {
		t.Fatalf("AddLabel: %v", err)
	}
	if err := storeA.RemoveLabel(ctx, created.ID, "integration"); err != nil {
		t.Fatalf("RemoveLabel: %v", err)
	}

	ready, err := storeA.Ready(ctx, taskstore.ListQuery{Labels: []string{"ready"}})
	if err != nil || len(ready) != 1 || ready[0].ID != created.ID {
		t.Fatalf("Ready = (%+v, %v)", ready, err)
	}

	claimed, err := storeA.Claim(ctx, created.ID)
	if err != nil || claimed.Status != taskstore.StatusInProgress || claimed.Assignee != "worker-a" {
		t.Fatalf("Claim = (%+v, %v)", claimed, err)
	}
	if _, err := storeB.Claim(ctx, created.ID); !errors.Is(err, taskstore.ErrLostRace) {
		t.Fatalf("second Claim err = %v, want ErrLostRace", err)
	}
	if err := storeB.Heartbeat(ctx, created.ID); !errors.Is(err, taskstore.ErrNotOwner) {
		t.Fatalf("non-owner Heartbeat err = %v, want ErrNotOwner", err)
	}
	if err := storeA.Heartbeat(ctx, created.ID); err != nil {
		t.Fatalf("owner Heartbeat: %v", err)
	}
	if err := storeA.AddComment(ctx, created.ID, "working on it"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}
	if err := storeA.SetMetadata(ctx, created.ID, "step", "done"); err != nil {
		t.Fatalf("SetMetadata: %v", err)
	}

	if err := storeB.Close(ctx, created.ID, taskstore.CloseInput{IfAssignee: "worker-b"}); !errors.Is(err, taskstore.ErrLostRace) {
		t.Fatalf("wrong IfAssignee Close err = %v, want ErrLostRace", err)
	}
	if err := storeA.Close(ctx, created.ID, taskstore.CloseInput{Reason: "verified", IfAssignee: "worker-a"}); err != nil {
		t.Fatalf("Close: %v", err)
	}

	got, err := storeA.Get(ctx, created.ID)
	if err != nil || got.Status != taskstore.StatusClosed {
		t.Fatalf("Get after close = (%+v, %v)", got, err)
	}

	if err := storeA.AddDependency(ctx, created.ID, "task-0"); !errors.Is(err, taskstore.ErrUnsupported) {
		t.Fatalf("AddDependency err = %v, want ErrUnsupported", err)
	}
	if _, err := storeA.Comments(ctx, created.ID); !errors.Is(err, taskstore.ErrUnsupported) {
		t.Fatalf("Comments err = %v, want ErrUnsupported", err)
	}

	// Create forwards the optional protocol v1 params and round-trips them.
	priority := 2
	full, err := storeA.Create(ctx, taskstore.CreateInput{
		Title:       "Triage ticket",
		Description: "Needs a second look",
		Type:        "bug",
		Priority:    &priority,
		Assignee:    "worker-b",
	})
	if err != nil {
		t.Fatalf("Create with optional fields: %v", err)
	}
	if full.Description != "Needs a second look" || full.Type != "bug" || full.Priority != 2 || full.Assignee != "worker-b" {
		t.Fatalf("Create dropped optional fields: %+v", full)
	}
	fullGot, err := storeA.Get(ctx, full.ID)
	if err != nil {
		t.Fatalf("Get full task: %v", err)
	}
	if fullGot.Description != "Needs a second look" || fullGot.Type != "bug" || fullGot.Priority != 2 || fullGot.Assignee != "worker-b" {
		t.Fatalf("Get lost optional fields: %+v", fullGot)
	}

	// Guarded mutations follow the task's current state, so a claimed task can
	// be renamed and relabelled.
	triage, err := storeA.Create(ctx, taskstore.CreateInput{Title: "Claimed ticket", Labels: []string{"triage"}})
	if err != nil {
		t.Fatalf("Create triage: %v", err)
	}
	if _, err := storeA.Claim(ctx, triage.ID); err != nil {
		t.Fatalf("Claim triage: %v", err)
	}
	claimedTitle := "Renamed while claimed"
	renamed, err := storeA.Update(ctx, triage.ID, taskstore.UpdateInput{Title: &claimedTitle})
	if err != nil || renamed.Title != claimedTitle {
		t.Fatalf("Update(Title) on claimed task = (%+v, %v)", renamed, err)
	}
	if err := storeA.AddLabel(ctx, triage.ID, "urgent"); err != nil {
		t.Fatalf("AddLabel on claimed task: %v", err)
	}
	if err := storeA.RemoveLabel(ctx, triage.ID, "triage"); err != nil {
		t.Fatalf("RemoveLabel on claimed task: %v", err)
	}
}
