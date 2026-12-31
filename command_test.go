package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const commandHelperFlag = "--taskstore-command-helper"

func TestMain(m *testing.M) {
	if os.Getenv("GO_WANT_TASKSTORE_HELPER") == "1" {
		if len(os.Args) > 1 && os.Args[1] == commandHelperFlag {
			os.Exit(runCommandHelper(os.Args[2:]))
		}
		if len(os.Args) > 1 && os.Args[1] == execHelperFlag {
			os.Exit(runExecHelper(os.Args[2:]))
		}
		if mode := os.Getenv("TASKSTORE_CONTRACT_CLI_MODE"); mode != "" {
			os.Exit(runContractFakeCLI(mode, os.Args[1:]))
		}
		if mode := os.Getenv("TASKSTORE_FAKE_CLI_MODE"); mode != "" {
			os.Exit(runFakeCLI(mode, os.Args[1:]))
		}
		if len(os.Args) > 1 && os.Args[1] == filesHelperFlag {
			os.Exit(runFilesHelper(os.Args[2:]))
		}
	}
	if !strings.Contains(os.Getenv("GORACE"), "atexit_sleep_ms") {
		val := strings.TrimSpace(os.Getenv("GORACE"))
		if val != "" {
			val += " "
		}
		_ = os.Setenv("GORACE", val+"atexit_sleep_ms=0")
	}
	os.Exit(m.Run())
}

type helperComment struct {
	Actor string `json:"actor"`
	Body  string `json:"body"`
}

type helperBlocker struct {
	ID    string `json:"ID"`
	Title string `json:"Title"`
}

type helperIssue struct {
	ID          string            `json:"ID"`
	Title       string            `json:"Title"`
	Description string            `json:"Description"`
	Status      string            `json:"Status"`
	State       string            `json:"State"`
	Type        string            `json:"Type"`
	Priority    int               `json:"Priority"`
	Assignee    string            `json:"Assignee"`
	Labels      []string          `json:"Labels"`
	Metadata    map[string]string `json:"Metadata"`
	Revision    string            `json:"Revision"`
	CreatedAt   string            `json:"CreatedAt"`
	UpdatedAt   string            `json:"UpdatedAt"`
	BlockedBy   []helperBlocker   `json:"BlockedBy"`
	DeferUntil  string            `json:"defer_until,omitempty"`
	CloseReason string            `json:"close_reason,omitempty"`
	Comments    []helperComment   `json:"comments,omitempty"`
}

type helperState struct {
	NextID   int                     `json:"next_id"`
	Revision int                     `json:"revision"`
	Issues   map[string]*helperIssue `json:"issues"`
	Calls    []string                `json:"calls"`
}

type helperRequest struct {
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

const helperRequestLogSuffix = ".requests"

// appendHelperRequestLog records every request the stateful helper receives,
// including requests that fail before any state is saved.
func appendHelperRequestLog(statePath string, req helperRequest) {
	line, err := json.Marshal(req)
	if err != nil {
		return
	}
	f, err := os.OpenFile(statePath+helperRequestLogSuffix, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = f.Write(append(line, '\n'))
}

func readHelperRequestLog(t *testing.T, statePath string) []helperRequest {
	t.Helper()
	data, err := os.ReadFile(statePath + helperRequestLogSuffix)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("read helper request log: %v", err)
	}
	var out []helperRequest
	for _, line := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var req helperRequest
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			t.Fatalf("decode helper request log line %q: %v", line, err)
		}
		out = append(out, req)
	}
	return out
}

func helperRequestMethods(reqs []helperRequest) []string {
	methods := make([]string, 0, len(reqs))
	for _, req := range reqs {
		methods = append(methods, req.Method)
	}
	return methods
}

func lastHelperRequestParams(t *testing.T, statePath, method string) json.RawMessage {
	t.Helper()
	reqs := readHelperRequestLog(t, statePath)
	for i := len(reqs) - 1; i >= 0; i-- {
		if reqs[i].Method == method {
			return reqs[i].Params
		}
	}
	t.Fatalf("no %s request recorded for %s", method, statePath)
	return nil
}

func loadHelperState(path string) (*helperState, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return &helperState{Issues: map[string]*helperIssue{}}, nil
	}
	if err != nil {
		return nil, err
	}
	var st helperState
	if err := json.Unmarshal(data, &st); err != nil {
		return nil, err
	}
	if st.Issues == nil {
		st.Issues = map[string]*helperIssue{}
	}
	return &st, nil
}

func saveHelperState(path string, st *helperState) error {
	data, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func writeHelperJSON(v any) int {
	enc := json.NewEncoder(os.Stdout)
	if err := enc.Encode(v); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func writeHelperError(code, msg string) int {
	return writeHelperJSON(map[string]any{
		"version": commandProtocolVersion,
		"error": map[string]string{
			"code":    code,
			"message": msg,
		},
	})
}

func writeHelperResult(result any) int {
	return writeHelperJSON(map[string]any{
		"version": commandProtocolVersion,
		"result":  result,
	})
}

func runCommandHelper(args []string) int {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "missing helper mode")
		return 2
	}
	mode := args[0]

	switch mode {
	case "bad-version":
		return writeHelperJSON(map[string]any{
			"version": 99,
			"result":  map[string]any{},
		})
	case "bad-json":
		fmt.Fprint(os.Stdout, "{not-valid-json")
		return 0
	case "exit-fail":
		fmt.Fprint(os.Stderr, "simulated helper failure")
		return 1
	case "sleep":
		if len(args) > 1 && args[1] != "" {
			_ = os.WriteFile(args[1], []byte("ready"), 0o600)
		}
		time.Sleep(30 * time.Second)
		return 0
	case "capture-dispatchable":
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, "missing capture path")
			return 2
		}
		rawReq, err := io.ReadAll(os.Stdin)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		if err := os.WriteFile(args[1], rawReq, 0o600); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		return writeHelperResult([]helperIssue{})
	case "error":
		code := ""
		msg := "forced error"
		if len(args) > 1 {
			code = args[1]
		}
		if len(args) > 2 {
			msg = args[2]
		}
		return writeHelperError(code, msg)
	case "caps-overclaim":
		return writeHelperResult(map[string]bool{
			"rename_task":      true,
			"move_task":        false,
			"delete_task":      false,
			"atomic_claim":     true,
			"cross_host_claim": false,
			"metadata":         false,
			"mutable_labels":   true,
			"dependencies":     true,
			"list_comments":    true,
			"bulk_comments":    true,
		})
	case "caps-legacy-v1":
		return writeHelperResult(map[string]bool{
			"rename_task":      true,
			"move_task":        true,
			"delete_task":      true,
			"atomic_claim":     true,
			"cross_host_claim": false,
		})
	case "revision-raw":
		raw := `""`
		if len(args) > 1 {
			raw = args[1]
		}
		fmt.Fprintf(os.Stdout, `{"version":%d,"result":%s}`+"\n", commandProtocolVersion, raw)
		return 0
	case "state":
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, "missing state file")
			return 2
		}
		return runStatefulHelper(args[1], false)
	case "state-race":
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, "missing state file")
			return 2
		}
		return runStatefulHelper(args[1], true)
	default:
		fmt.Fprintf(os.Stderr, "unknown helper mode %q\n", mode)
		return 2
	}
}

// runStatefulHelper serves one protocol v1 request against a JSON state file.
// When interfere is true, guarded writes (rename_task, move_task) observe a
// concurrent state change that landed after taskstore's guard read, so the
// guards derived from that read no longer match.
func runStatefulHelper(statePath string, interfere bool) int {
	rawReq, err := io.ReadAll(os.Stdin)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	var req struct {
		Version int             `json:"version"`
		Method  string          `json:"method"`
		Actor   string          `json:"actor"`
		Params  json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(rawReq, &req); err != nil {
		return writeHelperError("invalid_request", err.Error())
	}
	if req.Version != commandProtocolVersion {
		return writeHelperError("unsupported_version", fmt.Sprintf("got %d", req.Version))
	}
	appendHelperRequestLog(statePath, helperRequest{Method: req.Method, Params: req.Params})

	unlock, err := lockTestStateFile(statePath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer unlock()

	st, err := loadHelperState(statePath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	st.Calls = append(st.Calls, req.Method)
	now := time.Now().UTC().Format(time.RFC3339)

	save := func() int {
		if err := saveHelperState(statePath, st); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		return 0
	}

	switch req.Method {
	case "capabilities":
		if code := save(); code != 0 {
			return code
		}
		return writeHelperResult(map[string]bool{
			"rename_task":      true,
			"move_task":        true,
			"delete_task":      true,
			"atomic_claim":     true,
			"cross_host_claim": true,
			"metadata":         true,
			"mutable_labels":   true,
			"dependencies":     false,
			"list_comments":    false,
			"revision":         true,
		})

	case "revision":
		if code := save(); code != 0 {
			return code
		}
		return writeHelperResult(fmt.Sprintf("rev-%d", st.Revision))

	case "create_task":
		var p struct {
			Title       string   `json:"title"`
			Description string   `json:"description"`
			Type        string   `json:"type"`
			Priority    *int     `json:"priority"`
			Assignee    string   `json:"assignee"`
			Labels      []string `json:"labels"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return writeHelperError("invalid_params", err.Error())
		}
		st.NextID++
		st.Revision++
		id := fmt.Sprintf("ts-%d", st.NextID)
		issue := &helperIssue{
			ID:          id,
			Title:       p.Title,
			Description: p.Description,
			Type:        p.Type,
			Status:      "open",
			State:       "open",
			Assignee:    p.Assignee,
			Labels:      p.Labels,
			Metadata:    map[string]string{},
			Revision:    "1",
			CreatedAt:   now,
			UpdatedAt:   now,
		}
		if p.Priority != nil {
			issue.Priority = *p.Priority
		}
		st.Issues[id] = issue
		if code := save(); code != 0 {
			return code
		}
		return writeHelperResult(issue)

	case "dispatchable":
		var p struct {
			Query rpcQuery `json:"query"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return writeHelperError("invalid_params", err.Error())
		}
		ids := make([]string, 0, len(st.Issues))
		for id := range st.Issues {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		out := make([]*helperIssue, 0, len(ids))
		for _, id := range ids {
			iss := st.Issues[id]
			if !p.Query.IncludeClosed && iss.Status == "closed" {
				continue
			}
			if len(p.Query.IDs) > 0 && !slices.Contains(p.Query.IDs, iss.ID) {
				continue
			}
			if len(p.Query.Statuses) > 0 && !slices.Contains(p.Query.Statuses, iss.Status) {
				continue
			}
			out = append(out, iss)
		}
		if code := save(); code != 0 {
			return code
		}
		return writeHelperResult(out)

	case "rename_task":
		var p struct {
			ID         string `json:"id"`
			Title      string `json:"title"`
			IfStatus   string `json:"if_status"`
			IfAssignee string `json:"if_assignee"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return writeHelperError("invalid_params", err.Error())
		}
		iss, ok := st.Issues[p.ID]
		if !ok {
			return writeHelperError("not_found", p.ID)
		}
		if interfere {
			iss.Status = "in_progress"
			iss.State = "in_progress"
			iss.Assignee = "racer"
		}
		if p.IfStatus != "" && iss.Status != p.IfStatus {
			return writeHelperError("lost_race", fmt.Sprintf("status is %s", iss.Status))
		}
		if iss.Assignee != p.IfAssignee {
			return writeHelperError("lost_race", fmt.Sprintf("assignee is %q", iss.Assignee))
		}
		iss.Title = p.Title
		iss.UpdatedAt = now
		st.Revision++
		if code := save(); code != 0 {
			return code
		}
		return writeHelperResult(map[string]any{"ok": true})

	case "defer":
		var p struct {
			ID     string `json:"id"`
			Until  string `json:"until"`
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return writeHelperError("invalid_params", err.Error())
		}
		iss, ok := st.Issues[p.ID]
		if !ok {
			return writeHelperError("not_found", p.ID)
		}
		iss.Status = "deferred"
		iss.State = "deferred"
		iss.DeferUntil = p.Until
		iss.UpdatedAt = now
		st.Revision++
		if code := save(); code != 0 {
			return code
		}
		return writeHelperResult(map[string]any{"ok": true})

	case "claim":
		var p struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return writeHelperError("invalid_params", err.Error())
		}
		iss, ok := st.Issues[p.ID]
		if !ok {
			return writeHelperError("not_found", p.ID)
		}
		if iss.Status == "closed" || (iss.Assignee != "" && iss.Assignee != req.Actor) {
			return writeHelperError("lost_race", fmt.Sprintf("held by %q", iss.Assignee))
		}
		iss.Status = "in_progress"
		iss.State = "in_progress"
		iss.Assignee = req.Actor
		iss.UpdatedAt = now
		st.Revision++
		if code := save(); code != 0 {
			return code
		}
		return writeHelperResult(iss)

	case "release":
		var p struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return writeHelperError("invalid_params", err.Error())
		}
		iss, ok := st.Issues[p.ID]
		if !ok {
			return writeHelperError("not_found", p.ID)
		}
		if iss.Status != "in_progress" || (req.Actor != "" && iss.Assignee != req.Actor) {
			return writeHelperError("not_owner", fmt.Sprintf("owned by %q", iss.Assignee))
		}
		iss.Status = "open"
		iss.State = "open"
		iss.Assignee = ""
		iss.UpdatedAt = now
		st.Revision++
		if code := save(); code != 0 {
			return code
		}
		return writeHelperResult(map[string]any{"ok": true})

	case "heartbeat":
		var p struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return writeHelperError("invalid_params", err.Error())
		}
		iss, ok := st.Issues[p.ID]
		if !ok {
			return writeHelperError("not_found", p.ID)
		}
		if iss.Status != "in_progress" || (req.Actor != "" && iss.Assignee != req.Actor) {
			return writeHelperError("not_owner", fmt.Sprintf("owned by %q", iss.Assignee))
		}
		iss.UpdatedAt = now
		if code := save(); code != 0 {
			return code
		}
		return writeHelperResult(map[string]any{"ok": true})

	case "close":
		var p struct {
			ID         string `json:"id"`
			IfAssignee string `json:"if_assignee"`
			Reason     string `json:"reason"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return writeHelperError("invalid_params", err.Error())
		}
		iss, ok := st.Issues[p.ID]
		if !ok {
			return writeHelperError("not_found", p.ID)
		}
		if p.IfAssignee != "" && iss.Assignee != p.IfAssignee {
			return writeHelperError("lost_race", fmt.Sprintf("assignee %q != %q", iss.Assignee, p.IfAssignee))
		}
		iss.Status = "closed"
		iss.State = "closed"
		iss.CloseReason = p.Reason
		iss.UpdatedAt = now
		st.Revision++
		if code := save(); code != 0 {
			return code
		}
		return writeHelperResult(map[string]any{"ok": true})

	case "move_task":
		var p struct {
			ID           string   `json:"id"`
			Label        string   `json:"label"`
			RemoveLabels []string `json:"remove_labels"`
			IfStatus     string   `json:"if_status"`
			IfAssignee   string   `json:"if_assignee"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return writeHelperError("invalid_params", err.Error())
		}
		iss, ok := st.Issues[p.ID]
		if !ok {
			return writeHelperError("not_found", p.ID)
		}
		if interfere {
			iss.Status = "in_progress"
			iss.State = "in_progress"
			iss.Assignee = "racer"
		}
		if p.IfStatus != "" && iss.Status != p.IfStatus {
			return writeHelperError("lost_race", fmt.Sprintf("status is %s", iss.Status))
		}
		if iss.Assignee != p.IfAssignee {
			return writeHelperError("lost_race", fmt.Sprintf("assignee is %q", iss.Assignee))
		}
		labels := make([]string, 0, len(iss.Labels)+1)
		for _, l := range iss.Labels {
			if !slices.Contains(p.RemoveLabels, l) {
				labels = append(labels, l)
			}
		}
		if p.Label != "" && !slices.Contains(labels, p.Label) {
			labels = append(labels, p.Label)
		}
		iss.Labels = labels
		iss.UpdatedAt = now
		st.Revision++
		if code := save(); code != 0 {
			return code
		}
		return writeHelperResult(map[string]any{"ok": true})

	case "comment":
		var p struct {
			ID   string `json:"id"`
			Body string `json:"body"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return writeHelperError("invalid_params", err.Error())
		}
		iss, ok := st.Issues[p.ID]
		if !ok {
			return writeHelperError("not_found", p.ID)
		}
		iss.Comments = append(iss.Comments, helperComment{Actor: req.Actor, Body: p.Body})
		iss.UpdatedAt = now
		st.Revision++
		if code := save(); code != 0 {
			return code
		}
		return writeHelperResult(map[string]any{"ok": true})

	case "get_metadata":
		var p struct {
			ID  string `json:"id"`
			Key string `json:"key"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return writeHelperError("invalid_params", err.Error())
		}
		iss, ok := st.Issues[p.ID]
		if !ok {
			return writeHelperError("not_found", p.ID)
		}
		if code := save(); code != 0 {
			return code
		}
		return writeHelperResult(iss.Metadata[p.Key])

	case "put_metadata":
		var p struct {
			ID    string `json:"id"`
			Key   string `json:"key"`
			Value string `json:"value"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return writeHelperError("invalid_params", err.Error())
		}
		iss, ok := st.Issues[p.ID]
		if !ok {
			return writeHelperError("not_found", p.ID)
		}
		if iss.Metadata == nil {
			iss.Metadata = map[string]string{}
		}
		iss.Metadata[p.Key] = p.Value
		iss.UpdatedAt = now
		st.Revision++
		if code := save(); code != 0 {
			return code
		}
		return writeHelperResult(map[string]any{"ok": true})

	default:
		return writeHelperError("unsupported", fmt.Sprintf("unknown method %q", req.Method))
	}
}

func newTestCommandStore(t *testing.T, actor string, helperArgs ...string) *Command {
	t.Helper()
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	argv := append([]string{os.Args[0], commandHelperFlag}, helperArgs...)
	store, err := NewCommand(Config{
		Adapter: AdapterCommand,
		Path:    t.TempDir(),
		Command: argv,
		Actor:   actor,
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewCommand: %v", err)
	}
	return store
}

func TestCommandValidation(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name string
		cmd  []string
	}{
		{name: "empty command", cmd: nil},
		{name: "blank executable", cmd: []string{"   "}},
		{name: "nul in executable", cmd: []string{"foo\x00bar"}},
		{name: "nul in arg", cmd: []string{os.Args[0], "arg\x00bad"}},
		{name: "missing executable", cmd: []string{filepath.Join(dir, "does-not-exist-binary")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewCommand(Config{
				Adapter: AdapterCommand,
				Path:    dir,
				Command: tc.cmd,
			})
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("expected ErrInvalidConfig, got %v", err)
			}
		})
	}
}

func TestCommandProtocolV1Lifecycle(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "state.json")
	workerA := newTestCommandStore(t, "worker-a", "state", statePath)
	workerB := newTestCommandStore(t, "worker-b", "state", statePath)
	ctx := context.Background()

	// Capabilities
	caps, err := workerA.Capabilities(ctx)
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	wantCaps := Capabilities{
		RenameTask:     true,
		MoveTask:       true,
		DeleteTask:     true,
		AtomicClaim:    true,
		CrossHostClaim: true,
		Metadata:       true,
		MutableLabels:  true,
		Dependencies:   false,
		ListComments:   false,
		Revision:       true,
	}
	if caps != wantCaps {
		t.Fatalf("unexpected capabilities: got %+v, want %+v", caps, wantCaps)
	}

	// Create validation
	if _, err := workerA.Create(ctx, CreateInput{Title: "   "}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig on blank title, got %v", err)
	}

	// Create with labels and metadata
	created, err := workerA.Create(ctx, CreateInput{
		Title:    "Initial title",
		Labels:   []string{"core", "v1"},
		Metadata: map[string]string{"env": "test"},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if created.ID == "" || created.Title != "Initial title" || created.Status != StatusOpen {
		t.Fatalf("unexpected created task: %+v", created)
	}
	if created.Metadata["env"] != "test" {
		t.Fatalf("expected created.Metadata[env]=%q, got %+v", "test", created.Metadata)
	}

	// GetMetadata / SetMetadata
	val, err := workerA.GetMetadata(ctx, created.ID, "env")
	if err != nil || val != "test" {
		t.Fatalf("GetMetadata(env) = %q, %v", val, err)
	}
	if err := workerA.SetMetadata(ctx, created.ID, "owner_team", "infra"); err != nil {
		t.Fatalf("SetMetadata: %v", err)
	}
	val, err = workerA.GetMetadata(ctx, created.ID, "owner_team")
	if err != nil || val != "infra" {
		t.Fatalf("GetMetadata(owner_team) = %q, %v", val, err)
	}

	// List & Ready
	listed, err := workerA.List(ctx, ListQuery{Labels: []string{"core"}, Metadata: map[string]string{"env": "test"}})
	if err != nil || len(listed) != 1 || listed[0].ID != created.ID {
		t.Fatalf("List = %+v, %v", listed, err)
	}
	ready, err := workerA.Ready(ctx, ListQuery{})
	if err != nil || len(ready) != 1 || ready[0].ID != created.ID {
		t.Fatalf("Ready = %+v, %v", ready, err)
	}

	// Get existing & missing
	got, err := workerA.Get(ctx, created.ID)
	if err != nil || got.ID != created.ID {
		t.Fatalf("Get = %+v, %v", got, err)
	}
	if _, err := workerA.Get(ctx, "ts-missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	// AddLabel & RemoveLabel
	if err := workerA.AddLabel(ctx, created.ID, "urgent"); err != nil {
		t.Fatalf("AddLabel: %v", err)
	}
	if err := workerA.RemoveLabel(ctx, created.ID, "v1"); err != nil {
		t.Fatalf("RemoveLabel: %v", err)
	}
	got, err = workerA.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("Get after label mutations: %v", err)
	}
	if !slices.Contains(got.Labels, "urgent") || slices.Contains(got.Labels, "v1") {
		t.Fatalf("unexpected labels: %v", got.Labels)
	}

	// Update title
	newTitle := "Renamed title"
	updated, err := workerA.Update(ctx, created.ID, UpdateInput{Title: &newTitle})
	if err != nil || updated.Title != newTitle {
		t.Fatalf("Update title = %+v, %v", updated, err)
	}

	// Guarded mutations carry the task's current state on the wire. This task
	// is open and unassigned, so the guards must read open / "".
	for _, method := range []string{"rename_task", "move_task"} {
		params := lastHelperRequestParams(t, statePath, method)
		var guards struct {
			IfStatus   string `json:"if_status"`
			IfAssignee string `json:"if_assignee"`
		}
		if err := json.Unmarshal(params, &guards); err != nil {
			t.Fatalf("decode %s params: %v", method, err)
		}
		if guards.IfStatus != "open" || guards.IfAssignee != "" {
			t.Fatalf("%s guards = (%q, %q), want (\"open\", \"\")", method, guards.IfStatus, guards.IfAssignee)
		}
	}

	// No-op update must not call rename_task or defer, only Get (dispatchable).
	stBefore, err := loadHelperState(statePath)
	if err != nil {
		t.Fatalf("loadHelperState: %v", err)
	}
	callsBefore := len(stBefore.Calls)
	noop, err := workerA.Update(ctx, created.ID, UpdateInput{})
	if err != nil || noop.Title != newTitle {
		t.Fatalf("no-op Update = %+v, %v", noop, err)
	}
	stAfter, err := loadHelperState(statePath)
	if err != nil {
		t.Fatalf("loadHelperState: %v", err)
	}
	for _, method := range stAfter.Calls[callsBefore:] {
		if method == "rename_task" || method == "defer" {
			t.Fatalf("no-op Update unexpectedly called %q", method)
		}
	}

	// Update unsupported fields
	desc := "desc"
	st := StatusBlocked
	prio := 2
	assignee := "worker-b"
	for _, tc := range []struct {
		name  string
		input UpdateInput
	}{
		{name: "description", input: UpdateInput{Description: &desc}},
		{name: "status", input: UpdateInput{Status: &st}},
		{name: "priority", input: UpdateInput{Priority: &prio}},
		{name: "assignee", input: UpdateInput{Assignee: &assignee}},
		{name: "clear_defer", input: UpdateInput{ClearDefer: true}},
	} {
		t.Run("unsupported_update_"+tc.name, func(t *testing.T) {
			if _, err := workerA.Update(ctx, created.ID, tc.input); !errors.Is(err, ErrUnsupported) {
				t.Fatalf("expected ErrUnsupported for %s, got %v", tc.name, err)
			}
		})
	}

	// Update defer on a second task
	deferTask, err := workerA.Create(ctx, CreateInput{Title: "Defer me"})
	if err != nil {
		t.Fatalf("Create defer task: %v", err)
	}
	until := time.Now().UTC().Add(2 * time.Hour).Truncate(time.Second)
	deferred, err := workerA.Update(ctx, deferTask.ID, UpdateInput{DeferUntil: &until})
	if err != nil || deferred.Status != StatusDeferred {
		t.Fatalf("Update defer = %+v, %v", deferred, err)
	}

	// Seed a dependency directly in helper state and verify Dependencies + unsupported add/remove
	helperSt, err := loadHelperState(statePath)
	if err != nil {
		t.Fatalf("loadHelperState: %v", err)
	}
	helperSt.Issues[created.ID].BlockedBy = []helperBlocker{{ID: deferTask.ID, Title: deferTask.Title}}
	if err := saveHelperState(statePath, helperSt); err != nil {
		t.Fatalf("saveHelperState: %v", err)
	}
	deps, err := workerA.Dependencies(ctx, created.ID)
	if err != nil || len(deps) != 1 || deps[0].ID != deferTask.ID {
		t.Fatalf("Dependencies = %+v, %v", deps, err)
	}
	if err := workerA.AddDependency(ctx, created.ID, deferTask.ID); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported from AddDependency, got %v", err)
	}
	if err := workerA.RemoveDependency(ctx, created.ID, deferTask.ID); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported from RemoveDependency, got %v", err)
	}

	// Claim & LostRace
	claimed, err := workerA.Claim(ctx, created.ID)
	if err != nil || claimed.Status != StatusInProgress || claimed.Assignee != "worker-a" {
		t.Fatalf("Claim = %+v, %v", claimed, err)
	}
	if _, err := workerB.Claim(ctx, created.ID); !errors.Is(err, ErrLostRace) {
		t.Fatalf("expected ErrLostRace for workerB, got %v", err)
	}

	// Heartbeat (owner succeeds, non-owner fails)
	if err := workerA.Heartbeat(ctx, created.ID); err != nil {
		t.Fatalf("Heartbeat owner: %v", err)
	}
	if err := workerB.Heartbeat(ctx, created.ID); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("expected ErrNotOwner on workerB Heartbeat, got %v", err)
	}

	// Release (non-owner fails, owner succeeds)
	if err := workerB.Release(ctx, created.ID); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("expected ErrNotOwner on workerB Release, got %v", err)
	}
	if err := workerA.Release(ctx, created.ID); err != nil {
		t.Fatalf("Release owner: %v", err)
	}
	got, err = workerA.Get(ctx, created.ID)
	if err != nil || got.Status != StatusOpen || got.Assignee != "" {
		t.Fatalf("expected open unassigned after Release, got %+v, %v", got, err)
	}

	// Re-claim, AddComment, Comments ErrUnsupported, Close with IfAssignee
	if _, err := workerA.Claim(ctx, created.ID); err != nil {
		t.Fatalf("re-Claim: %v", err)
	}
	if err := workerA.AddComment(ctx, created.ID, "progress update"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}
	if _, err := workerA.Comments(ctx, created.ID); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported from Comments, got %v", err)
	}
	if err := workerA.Close(ctx, created.ID, CloseInput{IfAssignee: "worker-b", Reason: "wrong"}); !errors.Is(err, ErrLostRace) {
		t.Fatalf("expected ErrLostRace on mismatched IfAssignee, got %v", err)
	}
	if err := workerA.Close(ctx, created.ID, CloseInput{IfAssignee: "worker-a", Reason: "done"}); err != nil {
		t.Fatalf("Close: %v", err)
	}
	got, err = workerA.Get(ctx, created.ID)
	if err != nil || got.Status != StatusClosed {
		t.Fatalf("expected closed task, got %+v, %v", got, err)
	}

	// List with StatusClosed in Statuses returns closed tasks without IncludeClosed.
	closedList, err := workerA.List(ctx, ListQuery{Statuses: []Status{StatusClosed}})
	if err != nil || len(closedList) != 1 || closedList[0].ID != created.ID {
		t.Fatalf("List(StatusClosed) = %+v, %v", closedList, err)
	}
}

func TestCommandCapabilitiesClampingAndLegacyDefaults(t *testing.T) {
	ctx := context.Background()

	t.Run("clamps_unsupported_v1_and_requires_move_task", func(t *testing.T) {
		store := newTestCommandStore(t, "actor", "caps-overclaim")
		caps, err := store.Capabilities(ctx)
		if err != nil {
			t.Fatalf("Capabilities: %v", err)
		}
		want := Capabilities{
			RenameTask:     true,
			MoveTask:       false,
			DeleteTask:     false,
			AtomicClaim:    true,
			CrossHostClaim: false,
			Metadata:       false,
			MutableLabels:  false,
			Dependencies:   false,
			ListComments:   false,
		}
		if caps != want {
			t.Fatalf("Capabilities = %+v, want %+v", caps, want)
		}
	})

	t.Run("defaults_omitted_fields_for_legacy_v1", func(t *testing.T) {
		store := newTestCommandStore(t, "actor", "caps-legacy-v1")
		caps, err := store.Capabilities(ctx)
		if err != nil {
			t.Fatalf("Capabilities: %v", err)
		}
		want := Capabilities{
			RenameTask:     true,
			MoveTask:       true,
			DeleteTask:     true,
			AtomicClaim:    true,
			CrossHostClaim: false,
			Metadata:       true,
			MutableLabels:  true,
			Dependencies:   false,
			ListComments:   false,
		}
		if caps != want {
			t.Fatalf("Capabilities = %+v, want %+v", caps, want)
		}
	})
}

func TestCommandErrorMappingAndProtocolFailures(t *testing.T) {
	ctx := context.Background()

	sentinelCases := []struct {
		code string
		want error
	}{
		{code: "not_found", want: ErrNotFound},
		{code: "lost_race", want: ErrLostRace},
		{code: "not_owner", want: ErrNotOwner},
		{code: "frozen", want: ErrFrozen},
		{code: "unsupported", want: ErrUnsupported},
	}
	for _, tc := range sentinelCases {
		t.Run("code_"+tc.code, func(t *testing.T) {
			store := newTestCommandStore(t, "actor", "error", tc.code, "detail message")
			_, err := store.Capabilities(ctx)
			if !errors.Is(err, tc.want) {
				t.Fatalf("code %q: expected %v, got %v", tc.code, tc.want, err)
			}
		})
	}

	t.Run("custom_error_code", func(t *testing.T) {
		store := newTestCommandStore(t, "actor", "error", "rate_limited", "slow down")
		_, err := store.Capabilities(ctx)
		var aerr *AdapterError
		if !errors.As(err, &aerr) || aerr.Category != "rate_limited" {
			t.Fatalf("expected AdapterError(rate_limited), got %v", err)
		}
	})

	t.Run("empty_error_code", func(t *testing.T) {
		store := newTestCommandStore(t, "actor", "error", "", "unknown failure")
		_, err := store.Capabilities(ctx)
		var aerr *AdapterError
		if !errors.As(err, &aerr) || aerr.Category != "tracker_response" {
			t.Fatalf("expected AdapterError(tracker_response), got %v", err)
		}
	})

	t.Run("protocol_version_mismatch", func(t *testing.T) {
		store := newTestCommandStore(t, "actor", "bad-version")
		_, err := store.Capabilities(ctx)
		var aerr *AdapterError
		if !errors.As(err, &aerr) || aerr.Category != "tracker_response" || !strings.Contains(err.Error(), "protocol version") {
			t.Fatalf("expected protocol version AdapterError, got %v", err)
		}
	})

	t.Run("malformed_json", func(t *testing.T) {
		store := newTestCommandStore(t, "actor", "bad-json")
		_, err := store.Capabilities(ctx)
		var aerr *AdapterError
		if !errors.As(err, &aerr) || aerr.Category != "tracker_response" {
			t.Fatalf("expected tracker_response AdapterError, got %v", err)
		}
	})

	t.Run("subprocess_exit_failure", func(t *testing.T) {
		store := newTestCommandStore(t, "actor", "exit-fail")
		_, err := store.Capabilities(ctx)
		var aerr *AdapterError
		if !errors.As(err, &aerr) || aerr.Category != "tracker_request" {
			t.Fatalf("expected tracker_request AdapterError, got %v", err)
		}
	})
}

func TestCommandGuardsFollowCurrentTaskState(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "state.json")
	worker := newTestCommandStore(t, "worker-a", "state", statePath)
	ctx := context.Background()

	created, err := worker.Create(ctx, CreateInput{Title: "Claimed ticket", Labels: []string{"triage"}})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	claimed, err := worker.Claim(ctx, created.ID)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if claimed.Status != StatusInProgress || claimed.Assignee != "worker-a" {
		t.Fatalf("Claim = %+v, want in_progress owned by worker-a", claimed)
	}

	// Renaming and relabelling a claimed task must succeed: the guards are
	// derived from the task's current state, not a hardcoded open/unassigned
	// dispatch-pool invariant.
	newTitle := "Renamed while claimed"
	updated, err := worker.Update(ctx, created.ID, UpdateInput{Title: &newTitle})
	if err != nil {
		t.Fatalf("Update(Title) on claimed task: %v", err)
	}
	if updated.Title != newTitle || updated.Status != StatusInProgress || updated.Assignee != "worker-a" {
		t.Fatalf("Update(Title) = %+v, want title %q still in_progress owned by worker-a", updated, newTitle)
	}
	if err := worker.AddLabel(ctx, created.ID, "urgent"); err != nil {
		t.Fatalf("AddLabel on claimed task: %v", err)
	}
	if err := worker.RemoveLabel(ctx, created.ID, "triage"); err != nil {
		t.Fatalf("RemoveLabel on claimed task: %v", err)
	}
	got, err := worker.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("Get after label mutations: %v", err)
	}
	if !slices.Contains(got.Labels, "urgent") || slices.Contains(got.Labels, "triage") {
		t.Fatalf("labels = %v, want urgent added and triage removed", got.Labels)
	}

	for _, method := range []string{"rename_task", "move_task"} {
		params := lastHelperRequestParams(t, statePath, method)
		var guards struct {
			IfStatus   string `json:"if_status"`
			IfAssignee string `json:"if_assignee"`
		}
		if err := json.Unmarshal(params, &guards); err != nil {
			t.Fatalf("decode %s params: %v", method, err)
		}
		if guards.IfStatus != "in_progress" || guards.IfAssignee != "worker-a" {
			t.Fatalf("%s guards = (%q, %q), want (\"in_progress\", \"worker-a\")", method, guards.IfStatus, guards.IfAssignee)
		}
	}
}

func TestCommandGuardedMutationLosesRaceOnStateChange(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "state.json")
	worker := newTestCommandStore(t, "worker-a", "state-race", statePath)
	ctx := context.Background()

	created, err := worker.Create(ctx, CreateInput{Title: "Contested ticket", Labels: []string{"triage"}})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	newTitle := "Renamed after the race"
	if _, err := worker.Update(ctx, created.ID, UpdateInput{Title: &newTitle}); !errors.Is(err, ErrLostRace) {
		t.Fatalf("Update(Title) err = %v, want ErrLostRace", err)
	}
	if err := worker.AddLabel(ctx, created.ID, "urgent"); !errors.Is(err, ErrLostRace) {
		t.Fatalf("AddLabel err = %v, want ErrLostRace", err)
	}
	if err := worker.RemoveLabel(ctx, created.ID, "triage"); !errors.Is(err, ErrLostRace) {
		t.Fatalf("RemoveLabel err = %v, want ErrLostRace", err)
	}

	got, err := worker.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Title != "Contested ticket" || slices.Contains(got.Labels, "urgent") || !slices.Contains(got.Labels, "triage") {
		t.Fatalf("guarded mutations were applied despite lost_race: %+v", got)
	}

	// Each guarded write must be preceded by the guard read, otherwise the
	// lost_race above would only reflect hardcoded guards.
	methods := helperRequestMethods(readHelperRequestLog(t, statePath))
	for _, method := range []string{"rename_task", "move_task"} {
		idx := slices.Index(methods, method)
		if idx < 1 || methods[idx-1] != "dispatchable" {
			t.Fatalf("request log %v: %s was not preceded by a guard read", methods, method)
		}
	}
}

func TestCommandGuardReadErrorSkipsMutation(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "state.json")
	worker := newTestCommandStore(t, "worker-a", "state", statePath)
	ctx := context.Background()

	if _, err := worker.Create(ctx, CreateInput{Title: "Existing ticket"}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	title := "Renamed"
	if _, err := worker.Update(ctx, "ts-missing", UpdateInput{Title: &title}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Update(missing) err = %v, want ErrNotFound", err)
	}
	if err := worker.AddLabel(ctx, "ts-missing", "urgent"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("AddLabel(missing) err = %v, want ErrNotFound", err)
	}
	if err := worker.RemoveLabel(ctx, "ts-missing", "urgent"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("RemoveLabel(missing) err = %v, want ErrNotFound", err)
	}

	for _, req := range readHelperRequestLog(t, statePath) {
		if req.Method == "rename_task" || req.Method == "move_task" {
			t.Fatalf("guard read failure still sent %s: %s", req.Method, req.Params)
		}
	}
}

func TestCommandUpdateReadsOnlyWhenGuarding(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "state.json")
	worker := newTestCommandStore(t, "worker-a", "state", statePath)
	ctx := context.Background()

	created, err := worker.Create(ctx, CreateInput{Title: "Defer ticket"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	// A defer-only Update performs no guarded mutation, so it must not add a
	// guard read: the only dispatchable call is the trailing Get.
	before := len(readHelperRequestLog(t, statePath))
	until := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
	deferred, err := worker.Update(ctx, created.ID, UpdateInput{DeferUntil: &until})
	if err != nil || deferred.Status != StatusDeferred {
		t.Fatalf("Update(DeferUntil) = %+v, %v", deferred, err)
	}
	if got, want := helperRequestMethods(readHelperRequestLog(t, statePath)[before:]), []string{"defer", "dispatchable"}; !slices.Equal(got, want) {
		t.Fatalf("defer-only Update calls = %v, want %v", got, want)
	}

	// A title Update reads once for the guards, writes, then reads the result.
	before = len(readHelperRequestLog(t, statePath))
	newTitle := "Renamed ticket"
	if _, err := worker.Update(ctx, created.ID, UpdateInput{Title: &newTitle}); err != nil {
		t.Fatalf("Update(Title): %v", err)
	}
	if got, want := helperRequestMethods(readHelperRequestLog(t, statePath)[before:]), []string{"dispatchable", "rename_task", "dispatchable"}; !slices.Equal(got, want) {
		t.Fatalf("title Update calls = %v, want %v", got, want)
	}
}

func TestCommandCreateForwardsOptionalFields(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "state.json")
	worker := newTestCommandStore(t, "worker-a", "state", statePath)
	ctx := context.Background()

	priority := 2
	created, err := worker.Create(ctx, CreateInput{
		Title:       "Triage ticket",
		Description: "Needs a second look",
		Type:        "bug",
		Priority:    &priority,
		Assignee:    "worker-b",
		Labels:      []string{"triage"},
		Metadata:    map[string]string{"env": "test"},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if created.Description != "Needs a second look" || created.Type != "bug" || created.Priority != 2 || created.Assignee != "worker-b" {
		t.Fatalf("Create dropped optional fields: %+v", created)
	}
	if created.Metadata["env"] != "test" {
		t.Fatalf("Create metadata = %+v, want env=test", created.Metadata)
	}

	got, err := worker.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Description != "Needs a second look" || got.Type != "bug" || got.Priority != 2 || got.Assignee != "worker-b" {
		t.Fatalf("Get lost optional fields: %+v", got)
	}

	params := lastHelperRequestParams(t, statePath, "create_task")
	var wire map[string]any
	if err := json.Unmarshal(params, &wire); err != nil {
		t.Fatalf("decode create_task params: %v", err)
	}
	if wire["description"] != "Needs a second look" || wire["type"] != "bug" || wire["assignee"] != "worker-b" {
		t.Fatalf("create_task params = %s, want description/type/assignee", params)
	}
	if wire["priority"] != float64(2) {
		t.Fatalf("create_task priority = %v, want 2", wire["priority"])
	}

	// Omitting the optional fields must keep working and must not send them.
	plain, err := worker.Create(ctx, CreateInput{Title: "Plain ticket"})
	if err != nil {
		t.Fatalf("Create plain: %v", err)
	}
	if plain.Description != "" || plain.Type != "" || plain.Priority != 0 || plain.Assignee != "" {
		t.Fatalf("plain Create = %+v, want empty optional fields", plain)
	}
	plainParams := lastHelperRequestParams(t, statePath, "create_task")
	var plainWire map[string]any
	if err := json.Unmarshal(plainParams, &plainWire); err != nil {
		t.Fatalf("decode plain create_task params: %v", err)
	}
	for _, key := range []string{"description", "type", "priority", "assignee"} {
		if _, ok := plainWire[key]; ok {
			t.Fatalf("plain create_task params unexpectedly sent %q: %s", key, plainParams)
		}
	}
}

func TestE2ECommandExternal(t *testing.T) {
	adapterBin := strings.TrimSpace(os.Getenv("TASKSTORE_COMMAND_E2E_BIN"))
	if adapterBin == "" {
		t.Skip("TASKSTORE_COMMAND_E2E_BIN not set")
	}
	dir := t.TempDir()

	store, err := Open(Config{
		Adapter: AdapterCommand,
		Path:    dir,
		Command: []string{adapterBin},
		Actor:   "taskstore@e2e",
		Timeout: 15 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open command adapter: %v", err)
	}

	ctx := context.Background()
	if _, err := store.Capabilities(ctx); err != nil {
		t.Fatalf("Capabilities: %v", err)
	}

	created, err := store.Create(ctx, CreateInput{
		Title:  "Protocol v1 task",
		Labels: []string{"taskstore", "e2e"},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	if err := store.SetMetadata(ctx, created.ID, "k1", "v1"); err != nil {
		t.Fatalf("SetMetadata: %v", err)
	}
	val, err := store.GetMetadata(ctx, created.ID, "k1")
	if err != nil || val != "v1" {
		t.Fatalf("GetMetadata got %q, err=%v", val, err)
	}

	claimed, err := store.Claim(ctx, created.ID)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if claimed.Status != StatusInProgress || claimed.Assignee != "taskstore@e2e" {
		t.Fatalf("unexpected claimed issue: %+v", claimed)
	}

	other, err := Open(Config{
		Adapter: AdapterCommand,
		Path:    dir,
		Command: []string{adapterBin},
		Actor:   "taskstore@other",
		Timeout: 15 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open second actor: %v", err)
	}
	if _, err := other.Claim(ctx, created.ID); !errors.Is(err, ErrLostRace) {
		t.Fatalf("expected ErrLostRace for second actor, got %v", err)
	}

	if err := store.Heartbeat(ctx, created.ID); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if err := store.AddComment(ctx, created.ID, "protocol v1 comment"); err != nil {
		t.Fatalf("AddComment: %v", err)
	}
	if err := store.Close(ctx, created.ID, CloseInput{IfAssignee: "taskstore@e2e", Reason: "done"}); err != nil {
		t.Fatalf("Close: %v", err)
	}

	got, err := store.Get(ctx, created.ID)
	if err != nil || got.Status != StatusClosed {
		t.Fatalf("expected closed issue, got %+v, err=%v", got, err)
	}
}
