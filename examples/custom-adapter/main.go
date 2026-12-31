// Command custom-adapter is a minimal, pure-stdlib reference implementation of
// taskstore command protocol v1 backed by a local JSON file.
//
// Build it and point taskstore's command adapter at the resulting binary:
//
//	go build -o ./custom-adapter ./examples/custom-adapter
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

const protocolVersion = 1

type request struct {
	Version int             `json:"version"`
	Method  string          `json:"method"`
	Actor   string          `json:"actor"`
	Params  json.RawMessage `json:"params"`
}

type okResponse struct {
	Version int `json:"version"`
	Result  any `json:"result"`
}

type errResponse struct {
	Version int       `json:"version"`
	Error   *rpcError `json:"error"`
}

type rpcError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type capabilities struct {
	RenameTask     bool `json:"rename_task"`
	MoveTask       bool `json:"move_task"`
	DeleteTask     bool `json:"delete_task"`
	AtomicClaim    bool `json:"atomic_claim"`
	CrossHostClaim bool `json:"cross_host_claim"`
	Metadata       bool `json:"metadata"`
	MutableLabels  bool `json:"mutable_labels"`
	Dependencies   bool `json:"dependencies"`
	ListComments   bool `json:"list_comments"`
	Revision       bool `json:"revision"`
}

type blocker struct {
	ID    string `json:"ID"`
	Title string `json:"Title"`
}

type issue struct {
	ID          string            `json:"ID"`
	Title       string            `json:"Title"`
	Description string            `json:"Description,omitempty"`
	Status      string            `json:"Status"`
	State       string            `json:"State,omitempty"`
	Type        string            `json:"Type,omitempty"`
	Priority    int               `json:"Priority"`
	Assignee    string            `json:"Assignee,omitempty"`
	Labels      []string          `json:"Labels,omitempty"`
	Metadata    map[string]string `json:"Metadata,omitempty"`
	Revision    string            `json:"Revision,omitempty"`
	CreatedAt   string            `json:"CreatedAt,omitempty"`
	UpdatedAt   string            `json:"UpdatedAt,omitempty"`
	BlockedBy   []blocker         `json:"BlockedBy,omitempty"`
}

type query struct {
	Statuses      []string          `json:"Statuses,omitempty"`
	IDs           []string          `json:"IDs,omitempty"`
	Metadata      map[string]string `json:"Metadata,omitempty"`
	Labels        []string          `json:"Labels,omitempty"`
	Unlimited     bool              `json:"Unlimited,omitempty"`
	IncludeClosed bool              `json:"IncludeClosed,omitempty"`
}

type storedComment struct {
	Author    string `json:"author,omitempty"`
	Body      string `json:"body"`
	CreatedAt string `json:"created_at"`
}

type storeState struct {
	NextID   int                        `json:"next_id"`
	Tasks    []issue                    `json:"tasks"`
	Comments map[string][]storedComment `json:"comments,omitempty"`
}

func main() {
	filePath := flag.String("file", ".taskstore-custom.json", "path to JSON state file")
	flag.Parse()

	var req request
	if err := json.NewDecoder(os.Stdin).Decode(&req); err != nil {
		writeError("tracker_request", fmt.Sprintf("decode request: %v", err))
		return
	}
	if req.Version != protocolVersion {
		writeError("unsupported", fmt.Sprintf("unsupported protocol version %d", req.Version))
		return
	}

	result, rpcErr := handle(*filePath, req)
	if rpcErr != nil {
		writeJSON(errResponse{Version: protocolVersion, Error: rpcErr})
		return
	}
	writeJSON(okResponse{Version: protocolVersion, Result: result})
}

func handle(path string, req request) (any, *rpcError) {
	if req.Method == "capabilities" {
		return capabilities{
			RenameTask:     true,
			MoveTask:       true,
			DeleteTask:     false,
			AtomicClaim:    atomicClaimSupported,
			CrossHostClaim: false,
			Metadata:       true,
			MutableLabels:  true,
			Dependencies:   false,
			ListComments:   false,
			Revision:       true,
		}, nil
	}

	unlock, err := lockStateFile(path)
	if err != nil {
		return nil, &rpcError{Code: "storage_error", Message: fmt.Sprintf("lock state: %v", err)}
	}
	defer unlock()

	if req.Method == "revision" {
		rev, err := computeRevision(path)
		if err != nil {
			return nil, &rpcError{Code: "storage_error", Message: fmt.Sprintf("compute revision: %v", err)}
		}
		return rev, nil
	}

	state, err := loadState(path)
	if err != nil {
		return nil, &rpcError{Code: "storage_error", Message: err.Error()}
	}

	now := time.Now().UTC().Format(time.RFC3339)

	switch req.Method {
	case "dispatchable":
		var p struct {
			Query query `json:"query"`
		}
		if err := decodeParams(req.Params, &p); err != nil {
			return nil, err
		}
		matches := make([]issue, 0, len(state.Tasks))
		for _, t := range state.Tasks {
			if matchesQuery(t, p.Query) {
				matches = append(matches, t)
			}
		}
		return matches, nil

	case "create_task":
		var p struct {
			Title       string   `json:"title"`
			Description string   `json:"description"`
			Type        string   `json:"type"`
			Priority    *int     `json:"priority"`
			Assignee    string   `json:"assignee"`
			Labels      []string `json:"labels"`
		}
		if err := decodeParams(req.Params, &p); err != nil {
			return nil, err
		}
		title := strings.TrimSpace(p.Title)
		if title == "" {
			return nil, &rpcError{Code: "invalid_params", Message: "title is required"}
		}
		state.NextID++
		created := issue{
			ID:          fmt.Sprintf("task-%d", state.NextID),
			Title:       title,
			Description: p.Description,
			Type:        p.Type,
			Status:      "open",
			State:       "open",
			Assignee:    p.Assignee,
			Labels:      dedupeStrings(p.Labels),
			Metadata:    map[string]string{},
			Revision:    "1",
			CreatedAt:   now,
			UpdatedAt:   now,
		}
		if p.Priority != nil {
			created.Priority = *p.Priority
		}
		state.Tasks = append(state.Tasks, created)
		if err := saveState(path, state); err != nil {
			return nil, &rpcError{Code: "storage_error", Message: err.Error()}
		}
		return created, nil

	case "rename_task":
		var p struct {
			ID         string `json:"id"`
			Title      string `json:"title"`
			IfStatus   string `json:"if_status"`
			IfAssignee string `json:"if_assignee"`
		}
		if err := decodeParams(req.Params, &p); err != nil {
			return nil, err
		}
		t, rpcErr := findTask(state, p.ID)
		if rpcErr != nil {
			return nil, rpcErr
		}
		title := strings.TrimSpace(p.Title)
		if title == "" {
			return nil, &rpcError{Code: "invalid_params", Message: "title is required"}
		}
		if err := checkGuards(t, p.IfStatus, p.IfAssignee); err != nil {
			return nil, err
		}
		t.Title = title
		touch(t, now)
		if err := saveState(path, state); err != nil {
			return nil, &rpcError{Code: "storage_error", Message: err.Error()}
		}
		return map[string]any{}, nil

	case "defer":
		var p struct {
			ID     string `json:"id"`
			Until  string `json:"until"`
			Reason string `json:"reason"`
		}
		if err := decodeParams(req.Params, &p); err != nil {
			return nil, err
		}
		t, rpcErr := findTask(state, p.ID)
		if rpcErr != nil {
			return nil, rpcErr
		}
		t.Status = "deferred"
		t.State = "deferred"
		if t.Metadata == nil {
			t.Metadata = map[string]string{}
		}
		if p.Until != "" {
			t.Metadata["defer_until"] = p.Until
		}
		touch(t, now)
		if err := saveState(path, state); err != nil {
			return nil, &rpcError{Code: "storage_error", Message: err.Error()}
		}
		return map[string]any{}, nil

	case "claim":
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(req.Params, &p); err != nil {
			return nil, err
		}
		t, rpcErr := findTask(state, p.ID)
		if rpcErr != nil {
			return nil, rpcErr
		}
		if t.Status == "closed" || (t.Assignee != "" && t.Assignee != req.Actor) || (t.Status == "in_progress" && (req.Actor == "" || t.Assignee != req.Actor)) {
			return nil, &rpcError{Code: "lost_race", Message: fmt.Sprintf("task %s is %s (assignee %q)", t.ID, t.Status, t.Assignee)}
		}
		t.Status = "in_progress"
		t.State = "in_progress"
		t.Assignee = req.Actor
		touch(t, now)
		if err := saveState(path, state); err != nil {
			return nil, &rpcError{Code: "storage_error", Message: err.Error()}
		}
		return *t, nil

	case "release":
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(req.Params, &p); err != nil {
			return nil, err
		}
		t, rpcErr := findTask(state, p.ID)
		if rpcErr != nil {
			return nil, rpcErr
		}
		if t.Status != "in_progress" || (t.Assignee != "" && t.Assignee != req.Actor) {
			return nil, &rpcError{Code: "not_owner", Message: fmt.Sprintf("task %s is %s (assignee %q)", t.ID, t.Status, t.Assignee)}
		}
		t.Status = "open"
		t.State = "open"
		t.Assignee = ""
		touch(t, now)
		if err := saveState(path, state); err != nil {
			return nil, &rpcError{Code: "storage_error", Message: err.Error()}
		}
		return map[string]any{}, nil

	case "heartbeat":
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(req.Params, &p); err != nil {
			return nil, err
		}
		t, rpcErr := findTask(state, p.ID)
		if rpcErr != nil {
			return nil, rpcErr
		}
		if t.Status != "in_progress" || (t.Assignee != "" && t.Assignee != req.Actor) {
			return nil, &rpcError{Code: "not_owner", Message: fmt.Sprintf("task %s is %s (assignee %q)", t.ID, t.Status, t.Assignee)}
		}
		touch(t, now)
		if err := saveState(path, state); err != nil {
			return nil, &rpcError{Code: "storage_error", Message: err.Error()}
		}
		return map[string]any{}, nil

	case "close":
		var p struct {
			ID         string `json:"id"`
			IfAssignee string `json:"if_assignee"`
			Reason     string `json:"reason"`
		}
		if err := decodeParams(req.Params, &p); err != nil {
			return nil, err
		}
		t, rpcErr := findTask(state, p.ID)
		if rpcErr != nil {
			return nil, rpcErr
		}
		if p.IfAssignee != "" && t.Assignee != p.IfAssignee {
			return nil, &rpcError{Code: "lost_race", Message: fmt.Sprintf("assignee %q != %q", t.Assignee, p.IfAssignee)}
		}
		t.Status = "closed"
		t.State = "closed"
		if p.Reason != "" {
			if t.Metadata == nil {
				t.Metadata = map[string]string{}
			}
			t.Metadata["close_reason"] = p.Reason
		}
		touch(t, now)
		if err := saveState(path, state); err != nil {
			return nil, &rpcError{Code: "storage_error", Message: err.Error()}
		}
		return map[string]any{}, nil

	case "move_task":
		var p struct {
			ID           string   `json:"id"`
			Label        string   `json:"label"`
			RemoveLabels []string `json:"remove_labels"`
			IfStatus     string   `json:"if_status"`
			IfAssignee   string   `json:"if_assignee"`
		}
		if err := decodeParams(req.Params, &p); err != nil {
			return nil, err
		}
		t, rpcErr := findTask(state, p.ID)
		if rpcErr != nil {
			return nil, rpcErr
		}
		if err := checkGuards(t, p.IfStatus, p.IfAssignee); err != nil {
			return nil, err
		}
		next := make([]string, 0, len(t.Labels)+1)
		for _, existing := range t.Labels {
			if !slices.Contains(p.RemoveLabels, existing) {
				next = append(next, existing)
			}
		}
		if add := strings.TrimSpace(p.Label); add != "" && !slices.Contains(next, add) {
			next = append(next, add)
		}
		t.Labels = next
		touch(t, now)
		if err := saveState(path, state); err != nil {
			return nil, &rpcError{Code: "storage_error", Message: err.Error()}
		}
		return map[string]any{}, nil

	case "comment":
		var p struct {
			ID   string `json:"id"`
			Body string `json:"body"`
		}
		if err := decodeParams(req.Params, &p); err != nil {
			return nil, err
		}
		t, rpcErr := findTask(state, p.ID)
		if rpcErr != nil {
			return nil, rpcErr
		}
		if state.Comments == nil {
			state.Comments = map[string][]storedComment{}
		}
		state.Comments[t.ID] = append(state.Comments[t.ID], storedComment{
			Author:    req.Actor,
			Body:      p.Body,
			CreatedAt: now,
		})
		touch(t, now)
		if err := saveState(path, state); err != nil {
			return nil, &rpcError{Code: "storage_error", Message: err.Error()}
		}
		return map[string]any{}, nil

	case "get_metadata":
		var p struct {
			ID  string `json:"id"`
			Key string `json:"key"`
		}
		if err := decodeParams(req.Params, &p); err != nil {
			return nil, err
		}
		t, rpcErr := findTask(state, p.ID)
		if rpcErr != nil {
			return nil, rpcErr
		}
		if t.Metadata == nil {
			return "", nil
		}
		return t.Metadata[p.Key], nil

	case "put_metadata":
		var p struct {
			ID    string `json:"id"`
			Key   string `json:"key"`
			Value string `json:"value"`
		}
		if err := decodeParams(req.Params, &p); err != nil {
			return nil, err
		}
		t, rpcErr := findTask(state, p.ID)
		if rpcErr != nil {
			return nil, rpcErr
		}
		if t.Metadata == nil {
			t.Metadata = map[string]string{}
		}
		t.Metadata[p.Key] = p.Value
		touch(t, now)
		if err := saveState(path, state); err != nil {
			return nil, &rpcError{Code: "storage_error", Message: err.Error()}
		}
		return map[string]any{}, nil

	default:
		return nil, &rpcError{Code: "unsupported", Message: fmt.Sprintf("unknown method %q", req.Method)}
	}
}

// touch records a mutation: it stamps UpdatedAt and bumps the revision token so
// callers comparing Issue.Revision see the change.
func touch(t *issue, now string) {
	t.UpdatedAt = now
	rev, _ := strconv.Atoi(t.Revision)
	t.Revision = strconv.Itoa(rev + 1)
}

func computeRevision(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

func decodeParams(raw json.RawMessage, dst any) *rpcError {
	if len(raw) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return &rpcError{Code: "invalid_params", Message: fmt.Sprintf("decode params: %v", err)}
	}
	return nil
}

func findTask(state *storeState, id string) (*issue, *rpcError) {
	for i := range state.Tasks {
		if state.Tasks[i].ID == id {
			return &state.Tasks[i], nil
		}
	}
	return nil, &rpcError{Code: "not_found", Message: fmt.Sprintf("task %s not found", id)}
}

// checkGuards verifies that the caller's expected state still matches the
// task's current state. taskstore derives the guards from a prior read, so a
// mismatch means the task changed between that read and this write.
func checkGuards(t *issue, ifStatus, ifAssignee string) *rpcError {
	if ifStatus != "" && t.Status != ifStatus {
		return &rpcError{Code: "lost_race", Message: fmt.Sprintf("status %q != %q", t.Status, ifStatus)}
	}
	if t.Assignee != ifAssignee {
		return &rpcError{Code: "lost_race", Message: fmt.Sprintf("assignee %q != %q", t.Assignee, ifAssignee)}
	}
	return nil
}

func matchesQuery(t issue, q query) bool {
	if !q.IncludeClosed && t.Status == "closed" {
		return false
	}
	if len(q.IDs) > 0 && !slices.Contains(q.IDs, t.ID) {
		return false
	}
	if len(q.Statuses) > 0 && !slices.Contains(q.Statuses, t.Status) {
		return false
	}
	for _, want := range q.Labels {
		if !slices.Contains(t.Labels, want) {
			return false
		}
	}
	for k, v := range q.Metadata {
		if t.Metadata == nil || t.Metadata[k] != v {
			return false
		}
	}
	return true
}

func dedupeStrings(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	out := make([]string, 0, len(items))
	for _, s := range items {
		s = strings.TrimSpace(s)
		if s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}

func loadState(path string) (*storeState, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &storeState{Comments: map[string][]storedComment{}}, nil
		}
		return nil, err
	}
	var state storeState
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, err
	}
	if state.Comments == nil {
		state.Comments = map[string][]storedComment{}
	}
	return &state, nil
}

func saveState(path string, state *storeState) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".taskstore-custom-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(append(data, '\n')); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

func writeError(code, msg string) {
	writeJSON(errResponse{
		Version: protocolVersion,
		Error:   &rpcError{Code: code, Message: msg},
	})
}

func writeJSON(resp any) {
	if err := json.NewEncoder(os.Stdout).Encode(resp); err != nil {
		fmt.Fprintf(os.Stderr, "encode response: %v\n", err)
		os.Exit(1)
	}
}
