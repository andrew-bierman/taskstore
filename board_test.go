package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// memBoardBackend is an in-memory @vercel/board (0.87.1) BoardBackend used for
// direct-injection and HTTP contract tests.
type memBoardBackend struct {
	mu          sync.Mutex
	nextID      int
	tasks       map[string]*memBoardThread
	order       []string
	maxPageSize int
}

type memBoardThread struct {
	root        BoardMessage
	replies     []BoardMessage
	claimToken  string
	claimActor  string
	claimEpoch  int
	claimUntil  time.Time
	taskVersion int
}

func newMemBoardBackend() *memBoardBackend {
	return &memBoardBackend{
		tasks:       make(map[string]*memBoardThread),
		maxPageSize: boardPageLimit,
	}
}

type memBoardActorBackend struct {
	shared *memBoardBackend
	actor  string
}

var _ BoardBackend = (*memBoardActorBackend)(nil)

func (m *memBoardBackend) forActor(actor string) BoardBackend {
	return &memBoardActorBackend{shared: m, actor: actor}
}

func (m *memBoardBackend) expireClaim(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if th, ok := m.tasks[id]; ok && th.root.Task != nil && th.root.Task.Claim != nil {
		past := time.Now().UTC().Add(-time.Minute)
		th.claimUntil = past
		th.root.Task.Claim.Until = past.Format(time.RFC3339Nano)
	}
}

func (m *memBoardBackend) markFailed(id, reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if th, ok := m.tasks[id]; ok && th.root.Task != nil {
		th.claimToken = ""
		th.claimActor = ""
		th.claimUntil = time.Time{}
		th.root.Task.Claim = nil
		th.root.Task.State = "failed"
		th.root.Task.Reason = &reason
		th.root.Labels["board.task"] = "failed"
	}
}

func (m *memBoardBackend) isClaimExpiredLocked(th *memBoardThread) bool {
	return th.root.Task != nil && th.root.Task.State == "claimed" && !th.claimUntil.IsZero() && !th.claimUntil.After(time.Now().UTC())
}

func (a *memBoardActorBackend) callerPrincipal() string {
	return "local:user:tester"
}

func (a *memBoardActorBackend) callerActor() string {
	if a.actor == "" {
		return a.callerPrincipal()
	}
	return a.callerPrincipal() + "+" + strings.ToLower(a.actor)
}

func (a *memBoardActorBackend) validateOwnActor(target string) error {
	p := a.callerPrincipal()
	if target == p {
		return nil
	}
	if strings.HasPrefix(target, p+"+") && len(target) > len(p)+1 {
		return nil
	}
	return &BoardAPIError{Status: 400, Code: "invalid_request", Message: "for must name an actor of the caller's principal"}
}

func (a *memBoardActorBackend) Discovery(ctx context.Context) (BoardDiscovery, error) {
	return BoardDiscovery{
		Version:  "0.87.1",
		URL:      "http://in-memory/api/board",
		Audience: "http://in-memory/api/board",
		Name:     "test-board",
	}, nil
}

func (a *memBoardActorBackend) Me(ctx context.Context) (BoardMe, error) {
	var profile *string
	if a.actor != "" {
		p := strings.ToLower(a.actor)
		profile = &p
	}
	return BoardMe{
		Actor:     a.callerActor(),
		Principal: a.callerPrincipal(),
		Kind:      "person",
		Handle:    "tester",
		Name:      "Tester",
		Profile:   profile,
	}, nil
}

func (a *memBoardActorBackend) ListTasks(ctx context.Context, query BoardTasksQuery) (BoardTasksPage, error) {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()

	limit := query.Limit
	if limit <= 0 || limit > a.shared.maxPageSize {
		limit = a.shared.maxPageSize
	}
	startIdx := 0
	if query.After != "" {
		found := false
		for i, id := range a.shared.order {
			if id == query.After {
				startIdx = i + 1
				found = true
				break
			}
		}
		if !found {
			return BoardTasksPage{}, &BoardAPIError{Status: 400, Code: "invalid_cursor", Message: "unknown cursor"}
		}
	}

	var out []BoardThreadSummary
	for i := startIdx; i < len(a.shared.order); i++ {
		th := a.shared.tasks[a.shared.order[i]]
		if th == nil || th.root.Task == nil || th.root.Deleted {
			continue
		}
		if query.Channel != "" && th.root.Channel != query.Channel {
			continue
		}
		state := th.root.Task.State
		if a.shared.isClaimExpiredLocked(th) {
			state = "ready"
		}
		switch query.State {
		case "", "open":
			if state == "completed" || state == "failed" || state == "canceled" {
				continue
			}
		case "all":
		default:
			if state != query.State {
				continue
			}
		}
		out = append(out, BoardThreadSummary{
			Message: cloneBoardMessage(th.root),
			Replies: len(th.replies),
		})
		if len(out) >= limit {
			break
		}
	}
	return BoardTasksPage{Tasks: out, Cursor: strconv.Itoa(a.shared.nextID)}, nil
}

func (a *memBoardActorBackend) GetThread(ctx context.Context, id string, query BoardThreadQuery) (BoardThread, error) {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()

	th, ok := a.shared.tasks[id]
	if !ok {
		// Mirror @vercel/board GET /messages/:replyID resolving up to the thread root.
		for _, candidate := range a.shared.tasks {
			for _, r := range candidate.replies {
				if r.ID == id {
					th = candidate
					ok = true
					break
				}
			}
			if ok {
				break
			}
		}
	}
	if !ok {
		return BoardThread{}, &BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	replies := th.replies
	if query.After != "" {
		if query.After != th.root.ID {
			idx := -1
			for i, r := range replies {
				if r.ID == query.After {
					idx = i + 1
					break
				}
			}
			if idx == -1 {
				return BoardThread{}, &BoardAPIError{Status: 400, Code: "invalid_request", Message: "after not in thread"}
			}
			replies = replies[idx:]
		}
	}
	limit := query.Limit
	if limit > a.shared.maxPageSize {
		limit = a.shared.maxPageSize
	}
	if limit > 0 && len(replies) > limit {
		if query.After == "" {
			replies = replies[len(replies)-limit:]
		} else {
			replies = replies[:limit]
		}
	}
	outReplies := make([]BoardMessage, 0, len(replies))
	for _, r := range replies {
		outReplies = append(outReplies, cloneBoardMessage(r))
	}
	return BoardThread{
		Message: cloneBoardMessage(th.root),
		Replies: outReplies,
		Cursor:  strconv.Itoa(a.shared.nextID),
	}, nil
}

func (a *memBoardActorBackend) CreateTask(ctx context.Context, req BoardCreateTaskRequest) (BoardCreateTaskResponse, error) {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()

	var forCopy *string
	if req.For != nil {
		if err := a.validateOwnActor(*req.For); err != nil {
			return BoardCreateTaskResponse{}, err
		}
		v := *req.For
		forCopy = &v
	}

	a.shared.nextID++
	id := strconv.Itoa(a.shared.nextID)
	now := time.Now().UTC().Format(time.RFC3339Nano)
	labels := make(map[string]string, len(req.Labels)+1)
	for k, v := range req.Labels {
		labels[k] = v
	}
	state := "ready"
	if len(req.Needs) > 0 && a.shared.hasOpenNeedsLocked(req.Needs) {
		state = "waiting"
	}
	labels["board.task"] = state

	actor := a.callerActor()
	msg := BoardMessage{
		ID:        id,
		Channel:   req.Channel,
		Text:      req.Text,
		Version:   1,
		Revision:  1,
		Labels:    labels,
		By:        &BoardBy{Actor: actor, Principal: a.callerPrincipal()},
		CreatedAt: now,
		Task: &BoardTask{
			State: state,
			Owner: a.callerPrincipal(),
			By:    actor,
			For:   forCopy,
			Needs: append([]string{}, req.Needs...),
		},
	}
	a.shared.tasks[id] = &memBoardThread{root: msg, taskVersion: 1}
	a.shared.order = append(a.shared.order, id)
	return BoardCreateTaskResponse{Task: cloneBoardMessage(msg)}, nil
}

func (a *memBoardActorBackend) EditMessage(ctx context.Context, id string, req BoardEditRequest) error {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()

	th, ok := a.shared.tasks[id]
	if !ok {
		return &BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	if req.Revision != nil && *req.Revision != th.root.Revision {
		return &BoardAPIError{Status: 409, Code: "revision_conflict", Message: "message edited concurrently"}
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	th.root.Text = req.Text
	th.root.Revision++
	th.root.Version++
	th.root.EditedAt = &now
	return nil
}

func (a *memBoardActorBackend) UpdateLabels(ctx context.Context, id string, req BoardLabelRequest) error {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()

	th, ok := a.shared.tasks[id]
	if !ok {
		return &BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	if th.root.Labels == nil {
		th.root.Labels = make(map[string]string)
	}
	for k, v := range req.Set {
		if strings.HasPrefix(k, "board.") {
			return &BoardAPIError{Status: 400, Code: "reserved_label", Message: "reserved label"}
		}
		th.root.Labels[k] = v
	}
	for _, k := range req.Unset {
		delete(th.root.Labels, k)
	}
	th.root.Version++
	return nil
}

func (a *memBoardActorBackend) PostReply(ctx context.Context, id string, req BoardReplyRequest) (BoardMessage, error) {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()

	th, ok := a.shared.tasks[id]
	if !ok {
		return BoardMessage{}, &BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	a.shared.nextID++
	rid := strconv.Itoa(a.shared.nextID)
	re := id
	actor := a.callerActor()
	reply := BoardMessage{
		ID:        rid,
		Channel:   th.root.Channel,
		Text:      req.Text,
		Re:        &re,
		Version:   1,
		Revision:  1,
		By:        &BoardBy{Actor: actor, Principal: a.callerPrincipal()},
		CreatedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	th.replies = append(th.replies, reply)
	return cloneBoardMessage(reply), nil
}

func (a *memBoardActorBackend) ClaimTask(ctx context.Context, id string, req BoardClaimRequest) (BoardClaimResponse, error) {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()

	if req.Lease != 0 && (req.Lease < 30 || req.Lease > 3600) {
		return BoardClaimResponse{}, &BoardAPIError{Status: 400, Code: "invalid_request", Message: "lease must be between 30 and 3600 seconds"}
	}
	th, ok := a.shared.tasks[id]
	if !ok {
		return BoardClaimResponse{}, &BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	bt := th.root.Task
	if a.shared.isClaimExpiredLocked(th) {
		th.claimToken = ""
		th.claimActor = ""
		th.claimUntil = time.Time{}
		bt.Claim = nil
		bt.State = "ready"
		th.root.Labels["board.task"] = "ready"
	}
	switch bt.State {
	case "claimed":
		return BoardClaimResponse{}, &BoardAPIError{Status: 409, Code: "task_claimed", Message: "task already claimed"}
	case "waiting":
		return BoardClaimResponse{}, &BoardAPIError{Status: 409, Code: "task_waiting", Message: "task waiting on needs"}
	case "blocked":
		return BoardClaimResponse{}, &BoardAPIError{Status: 409, Code: "task_blocked", Message: "task blocked"}
	case "completed", "failed", "canceled":
		return BoardClaimResponse{}, &BoardAPIError{Status: 409, Code: "task_finished", Message: "task finished"}
	}
	actor := a.callerActor()
	if bt.For != nil && *bt.For != "" && *bt.For != actor {
		return BoardClaimResponse{}, &BoardAPIError{Status: 409, Code: "task_assigned", Message: "task assigned to another actor"}
	}

	lease := req.Lease
	if lease <= 0 {
		lease = 300
	}
	th.claimEpoch++
	token := req.Token
	if token == "" {
		token = fmt.Sprintf("tok-%s-%d", id, th.claimEpoch)
	}
	until := time.Now().UTC().Add(time.Duration(lease) * time.Second)
	untilStr := until.Format(time.RFC3339Nano)
	th.claimToken = token
	th.claimActor = actor
	th.claimUntil = until

	bt.State = "claimed"
	bt.Epoch = th.claimEpoch
	bt.Claim = &BoardTaskClaim{Actor: actor, Until: untilStr}
	th.root.Labels["board.task"] = "claimed"
	th.root.Version++

	return BoardClaimResponse{
		Task:  cloneBoardMessage(th.root),
		Claim: BoardClaim{Epoch: th.claimEpoch, Token: token, Until: untilStr},
	}, nil
}

func (a *memBoardActorBackend) RenewTask(ctx context.Context, id string, req BoardRenewRequest) (BoardRenewResponse, error) {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()

	if req.Lease != 0 && (req.Lease < 30 || req.Lease > 3600) {
		return BoardRenewResponse{}, &BoardAPIError{Status: 400, Code: "invalid_request", Message: "lease must be between 30 and 3600 seconds"}
	}
	th, ok := a.shared.tasks[id]
	if !ok {
		return BoardRenewResponse{}, &BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	if th.root.Task.State != "claimed" || a.shared.isClaimExpiredLocked(th) || th.claimEpoch != req.Epoch || th.claimToken != req.Token {
		return BoardRenewResponse{}, &BoardAPIError{Status: 409, Code: "claim_lost", Message: "claim lost"}
	}
	lease := req.Lease
	if lease <= 0 {
		lease = 300
	}
	until := time.Now().UTC().Add(time.Duration(lease) * time.Second)
	untilStr := until.Format(time.RFC3339Nano)
	th.claimUntil = until
	th.root.Task.Claim.Until = untilStr
	return BoardRenewResponse{Task: cloneBoardMessage(th.root), Until: untilStr}, nil
}

func (a *memBoardActorBackend) ReleaseTask(ctx context.Context, id string, req BoardReleaseRequest) (BoardMessage, error) {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()

	th, ok := a.shared.tasks[id]
	if !ok {
		return BoardMessage{}, &BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	if th.root.Task.State != "claimed" || a.shared.isClaimExpiredLocked(th) || th.claimEpoch != req.Epoch || th.claimToken != req.Token {
		return BoardMessage{}, &BoardAPIError{Status: 409, Code: "claim_lost", Message: "claim lost"}
	}
	th.claimToken = ""
	th.claimActor = ""
	th.claimUntil = time.Time{}
	th.root.Task.Claim = nil
	th.root.Task.State = "ready"
	th.root.Labels["board.task"] = "ready"
	th.root.Version++
	return cloneBoardMessage(th.root), nil
}

func (a *memBoardActorBackend) CompleteTask(ctx context.Context, id string, req BoardCompleteRequest) (BoardMessage, error) {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()

	if req.Result != "" && strings.TrimSpace(req.Result) == "" {
		return BoardMessage{}, &BoardAPIError{Status: 400, Code: "invalid_request", Message: "result must not be blank"}
	}
	th, ok := a.shared.tasks[id]
	if !ok {
		return BoardMessage{}, &BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	if th.root.Task.State != "claimed" || a.shared.isClaimExpiredLocked(th) || th.claimEpoch != req.Epoch || th.claimToken != req.Token {
		return BoardMessage{}, &BoardAPIError{Status: 409, Code: "claim_lost", Message: "claim lost"}
	}
	th.claimToken = ""
	th.claimActor = ""
	th.claimUntil = time.Time{}
	th.root.Task.Claim = nil
	th.root.Task.State = "completed"
	if req.Result != "" {
		res := req.Result
		th.root.Task.Result = &res
	}
	th.root.Labels["board.task"] = "completed"
	th.root.Version++

	for _, other := range a.shared.tasks {
		if other.root.Task != nil && other.root.Task.State == "waiting" {
			if !a.shared.hasOpenNeedsLocked(other.root.Task.Needs) {
				other.root.Task.State = "ready"
				other.root.Labels["board.task"] = "ready"
			}
		}
	}
	return cloneBoardMessage(th.root), nil
}

func (a *memBoardActorBackend) BlockTask(ctx context.Context, id string, req BoardBlockRequest) (BoardMessage, error) {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()

	th, ok := a.shared.tasks[id]
	if !ok {
		return BoardMessage{}, &BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	if th.root.Task.State == "claimed" && !a.shared.isClaimExpiredLocked(th) {
		if req.Epoch == nil || *req.Epoch != th.claimEpoch || req.Token != th.claimToken {
			return BoardMessage{}, &BoardAPIError{Status: 409, Code: "claim_lost", Message: "claim lost"}
		}
		th.claimToken = ""
		th.claimActor = ""
		th.claimUntil = time.Time{}
		th.root.Task.Claim = nil
	} else if req.Epoch != nil {
		return BoardMessage{}, &BoardAPIError{Status: 409, Code: "claim_lost", Message: "claim lost"}
	}
	var kind *string
	if req.Kind != "" {
		k := req.Kind
		kind = &k
	}
	th.root.Task.State = "blocked"
	th.root.Task.Blocked = &BoardTaskBlocked{Kind: kind, Reason: req.Reason}
	th.root.Labels["board.task"] = "blocked"
	return cloneBoardMessage(th.root), nil
}

func (a *memBoardActorBackend) UnblockTask(ctx context.Context, id string) (BoardMessage, error) {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()

	th, ok := a.shared.tasks[id]
	if !ok {
		return BoardMessage{}, &BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	if th.root.Task.State == "blocked" {
		th.root.Task.Blocked = nil
		if a.shared.hasOpenNeedsLocked(th.root.Task.Needs) {
			th.root.Task.State = "waiting"
		} else {
			th.root.Task.State = "ready"
		}
		th.root.Labels["board.task"] = th.root.Task.State
	}
	return cloneBoardMessage(th.root), nil
}

func (a *memBoardActorBackend) ReopenTask(ctx context.Context, id string) (BoardMessage, error) {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()

	th, ok := a.shared.tasks[id]
	if !ok {
		return BoardMessage{}, &BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	if th.root.Task.State == "failed" {
		th.root.Task.Reason = nil
		th.root.Task.State = "ready"
		th.root.Labels["board.task"] = "ready"
	}
	return cloneBoardMessage(th.root), nil
}

func (a *memBoardActorBackend) AssignTask(ctx context.Context, id string, req BoardAssignRequest) (BoardMessage, error) {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()

	th, ok := a.shared.tasks[id]
	if !ok {
		return BoardMessage{}, &BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	if req.For == nil {
		th.root.Task.For = nil
	} else {
		if err := a.validateOwnActor(*req.For); err != nil {
			return BoardMessage{}, err
		}
		v := *req.For
		th.root.Task.For = &v
	}
	return cloneBoardMessage(th.root), nil
}

func (a *memBoardActorBackend) SetTaskNeeds(ctx context.Context, id string, needs []string) (BoardMessage, error) {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()

	th, ok := a.shared.tasks[id]
	if !ok {
		return BoardMessage{}, &BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	for _, depID := range needs {
		if depID == id {
			return BoardMessage{}, &BoardAPIError{Status: 400, Code: "invalid_needs", Message: "task cannot wait for itself"}
		}
		if _, exists := a.shared.tasks[depID]; !exists {
			return BoardMessage{}, &BoardAPIError{Status: 400, Code: "invalid_needs", Message: "unknown dependency"}
		}
	}
	th.root.Task.Needs = append([]string{}, needs...)
	if th.root.Task.State == "ready" || th.root.Task.State == "waiting" {
		if a.shared.hasOpenNeedsLocked(needs) {
			th.root.Task.State = "waiting"
		} else {
			th.root.Task.State = "ready"
		}
		th.root.Labels["board.task"] = th.root.Task.State
	}
	return cloneBoardMessage(th.root), nil
}

func (a *memBoardActorBackend) CancelTask(ctx context.Context, id string, req BoardCancelRequest) (BoardMessage, error) {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()

	th, ok := a.shared.tasks[id]
	if !ok {
		return BoardMessage{}, &BoardAPIError{Status: 404, Code: "message_not_found", Message: "message not found"}
	}
	if th.root.Task.State == "completed" || th.root.Task.State == "canceled" {
		return BoardMessage{}, &BoardAPIError{Status: 409, Code: "task_finished", Message: "task already finished"}
	}
	th.claimToken = ""
	th.claimActor = ""
	th.claimUntil = time.Time{}
	th.root.Task.Claim = nil
	th.root.Task.State = "canceled"
	reason := req.Reason
	th.root.Task.Reason = &reason
	th.root.Labels["board.task"] = "canceled"
	return cloneBoardMessage(th.root), nil
}

func (m *memBoardBackend) hasOpenNeedsLocked(needs []string) bool {
	for _, depID := range needs {
		if dep, ok := m.tasks[depID]; ok && dep.root.Task != nil && dep.root.Task.State != "completed" {
			return true
		}
	}
	return false
}

func cloneBoardMessage(m BoardMessage) BoardMessage {
	cp := m
	if m.Labels != nil {
		cp.Labels = make(map[string]string, len(m.Labels))
		for k, v := range m.Labels {
			cp.Labels[k] = v
		}
	}
	if m.By != nil {
		byCopy := *m.By
		cp.By = &byCopy
	}
	if m.Author != nil {
		authorCopy := *m.Author
		cp.Author = &authorCopy
	}
	if m.Task != nil {
		tCopy := *m.Task
		tCopy.Needs = append([]string{}, m.Task.Needs...)
		if m.Task.Claim != nil {
			cCopy := *m.Task.Claim
			tCopy.Claim = &cCopy
		}
		if m.Task.Blocked != nil {
			bCopy := *m.Task.Blocked
			tCopy.Blocked = &bCopy
		}
		cp.Task = &tCopy
	}
	return cp
}

// newFakeBoardHTTPServer serves memBoardBackend over the @vercel/board (0.87.1)
// HTTP routes, optionally enforcing Bearer token and Cloudflare Access headers.
func newFakeBoardHTTPServer(t *testing.T, mem *memBoardBackend, expectedToken, cfID, cfSecret string) *httptest.Server {
	t.Helper()
	writeJSON := func(w http.ResponseWriter, status int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}
	writeErr := func(w http.ResponseWriter, err error) {
		if apiErr, ok := isBoardAPIError(err); ok {
			writeJSON(w, apiErr.Status, map[string]any{
				"error": map[string]any{
					"code":    apiErr.Code,
					"message": apiErr.Message,
					"hint":    apiErr.Hint,
				},
			})
			return
		}
		writeJSON(w, 500, map[string]any{"error": map[string]any{"code": "internal", "message": err.Error()}})
	}

	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if cfID != "" {
			if r.Header.Get("CF-Access-Client-Id") != cfID || r.Header.Get("CF-Access-Client-Secret") != cfSecret {
				writeJSON(w, 403, map[string]any{"error": map[string]any{"code": "forbidden", "message": "missing cf access headers"}})
				return
			}
		}

		path := strings.TrimPrefix(r.URL.Path, "/api/board")
		if path == "" {
			path = "/"
		}

		if r.Method == http.MethodGet && path == "/" {
			disc, _ := mem.forActor("").Discovery(r.Context())
			writeJSON(w, 200, disc)
			return
		}

		if expectedToken != "" && r.Header.Get("Authorization") != "Bearer "+expectedToken {
			writeJSON(w, 401, map[string]any{"error": map[string]any{"code": "unauthorized", "message": "invalid token"}})
			return
		}

		actor := r.Header.Get("x-board-profile")
		be := mem.forActor(actor)

		switch {
		case r.Method == http.MethodGet && path == "/me":
			me, err := be.Me(r.Context())
			if err != nil {
				writeErr(w, err)
				return
			}
			writeJSON(w, 200, me)
		case r.Method == http.MethodGet && path == "/tasks":
			limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
			page, err := be.ListTasks(r.Context(), BoardTasksQuery{
				Channel: r.URL.Query().Get("channel"),
				State:   r.URL.Query().Get("state"),
				After:   r.URL.Query().Get("after"),
				Limit:   limit,
			})
			if err != nil {
				writeErr(w, err)
				return
			}
			writeJSON(w, 200, page)
		case r.Method == http.MethodPost && path == "/tasks":
			var req BoardCreateTaskRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				writeJSON(w, 400, map[string]any{"error": map[string]any{"code": "invalid_request", "message": err.Error()}})
				return
			}
			resp, err := be.CreateTask(r.Context(), req)
			if err != nil {
				writeErr(w, err)
				return
			}
			writeJSON(w, 201, resp)
		case r.Method == http.MethodPost && path == "/messages":
			var req struct {
				Re   string `json:"re"`
				Text string `json:"text"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				writeJSON(w, 400, map[string]any{"error": map[string]any{"code": "invalid_request", "message": err.Error()}})
				return
			}
			msg, err := be.PostReply(r.Context(), req.Re, BoardReplyRequest{Text: req.Text})
			if err != nil {
				writeErr(w, err)
				return
			}
			writeJSON(w, 201, map[string]any{"message": msg})
		case strings.HasPrefix(path, "/messages/"):
			rest := strings.TrimPrefix(path, "/messages/")
			parts := strings.Split(rest, "/")
			id := parts[0]
			if len(parts) == 1 && r.Method == http.MethodGet {
				limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
				th, err := be.GetThread(r.Context(), id, BoardThreadQuery{
					After: r.URL.Query().Get("after"),
					Limit: limit,
				})
				if err != nil {
					writeErr(w, err)
					return
				}
				writeJSON(w, 200, th)
				return
			}
			if len(parts) == 2 && r.Method == http.MethodPost && parts[1] == "edit" {
				var req BoardEditRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				if err := be.EditMessage(r.Context(), id, req); err != nil {
					writeErr(w, err)
					return
				}
				writeJSON(w, 200, map[string]any{"ok": true})
				return
			}
			if len(parts) == 2 && r.Method == http.MethodPost && parts[1] == "labels" {
				var req BoardLabelRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				if err := be.UpdateLabels(r.Context(), id, req); err != nil {
					writeErr(w, err)
					return
				}
				writeJSON(w, 200, map[string]any{"ok": true})
				return
			}
			writeJSON(w, 404, map[string]any{"error": map[string]any{"code": "not_found", "message": "not found"}})
		case strings.HasPrefix(path, "/tasks/"):
			rest := strings.TrimPrefix(path, "/tasks/")
			parts := strings.Split(rest, "/")
			if len(parts) != 2 || r.Method != http.MethodPost {
				writeJSON(w, 404, map[string]any{"error": map[string]any{"code": "not_found", "message": "not found"}})
				return
			}
			id, verb := parts[0], parts[1]
			switch verb {
			case "claim":
				var req BoardClaimRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				resp, err := be.ClaimTask(r.Context(), id, req)
				if err != nil {
					writeErr(w, err)
					return
				}
				writeJSON(w, 200, resp)
			case "renew":
				var req BoardRenewRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				resp, err := be.RenewTask(r.Context(), id, req)
				if err != nil {
					writeErr(w, err)
					return
				}
				writeJSON(w, 200, resp)
			case "release":
				var req BoardReleaseRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				task, err := be.ReleaseTask(r.Context(), id, req)
				if err != nil {
					writeErr(w, err)
					return
				}
				writeJSON(w, 200, map[string]any{"task": task})
			case "complete":
				var req BoardCompleteRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				task, err := be.CompleteTask(r.Context(), id, req)
				if err != nil {
					writeErr(w, err)
					return
				}
				writeJSON(w, 200, map[string]any{"task": task})
			case "block":
				var req BoardBlockRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				task, err := be.BlockTask(r.Context(), id, req)
				if err != nil {
					writeErr(w, err)
					return
				}
				writeJSON(w, 200, map[string]any{"task": task})
			case "unblock":
				task, err := be.UnblockTask(r.Context(), id)
				if err != nil {
					writeErr(w, err)
					return
				}
				writeJSON(w, 200, map[string]any{"task": task})
			case "reopen":
				task, err := be.ReopenTask(r.Context(), id)
				if err != nil {
					writeErr(w, err)
					return
				}
				writeJSON(w, 200, map[string]any{"task": task})
			case "assign":
				var req BoardAssignRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				task, err := be.AssignTask(r.Context(), id, req)
				if err != nil {
					writeErr(w, err)
					return
				}
				writeJSON(w, 200, map[string]any{"task": task})
			case "needs":
				var req struct {
					Needs []string `json:"needs"`
				}
				_ = json.NewDecoder(r.Body).Decode(&req)
				task, err := be.SetTaskNeeds(r.Context(), id, req.Needs)
				if err != nil {
					writeErr(w, err)
					return
				}
				writeJSON(w, 200, map[string]any{"task": task})
			case "cancel":
				var req BoardCancelRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				task, err := be.CancelTask(r.Context(), id, req)
				if err != nil {
					writeErr(w, err)
					return
				}
				writeJSON(w, 200, map[string]any{"task": task})
			default:
				writeJSON(w, 404, map[string]any{"error": map[string]any{"code": "not_found", "message": "unknown verb"}})
			}
		default:
			writeJSON(w, 404, map[string]any{"error": map[string]any{"code": "not_found", "message": "not found"}})
		}
	}))
}

func TestBoardConfigValidationAndEnvFallbacks(t *testing.T) {
	t.Run("missing_url_returns_invalid_config", func(t *testing.T) {
		t.Setenv("BOARD_URL", "")
		t.Setenv("BOARD_TOKEN", "")
		t.Setenv("BOARD_NAME", "")
		t.Setenv("BOARD_TEAM", "")
		t.Setenv("VERCEL_ORG_ID", "")
		t.Setenv("CF_ACCESS_CLIENT_ID", "")
		t.Setenv("CF_ACCESS_CLIENT_SECRET", "")
		if _, err := Open(Config{Adapter: AdapterBoard}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Open without URL = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("env_fallbacks_work_and_explicit_overrides_env", func(t *testing.T) {
		mem := newMemBoardBackend()
		srv := newFakeBoardHTTPServer(t, mem, "env-tok", "cf-id", "cf-secret")
		defer srv.Close()

		t.Setenv("BOARD_URL", srv.URL+"/api/board")
		t.Setenv("BOARD_TOKEN", "env-tok")
		t.Setenv("CF_ACCESS_CLIENT_ID", "cf-id")
		t.Setenv("CF_ACCESS_CLIENT_SECRET", "cf-secret")

		store, err := Open(Config{Adapter: AdapterBoard, Actor: "worker-1"})
		if err != nil {
			t.Fatalf("Open from env: %v", err)
		}
		caps, err := store.Capabilities(context.Background())
		if err != nil || !caps.AtomicClaim || !caps.CrossHostClaim || !caps.Metadata {
			t.Fatalf("Capabilities = %+v, %v", caps, err)
		}
		if _, err := store.Create(context.Background(), CreateInput{Title: "From env"}); err != nil {
			t.Fatalf("Create using env auth: %v", err)
		}
	})

	t.Run("invalid_url_channel_profile_lease_headers_cf_access_and_nil_backend", func(t *testing.T) {
		t.Setenv("BOARD_URL", "")
		t.Setenv("CF_ACCESS_CLIENT_ID", "")
		t.Setenv("CF_ACCESS_CLIENT_SECRET", "")

		cases := []struct {
			name string
			cfg  Config
		}{
			{"bad_scheme", Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: "ftp://example.com"}}},
			{"missing_host", Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: "https://"}}},
			{"url_userinfo", Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: "https://user:secret@example.com/api/board"}}},
			// Base URL query parameters are now preserved on every request (hosted
			// boards need ?teamId=/?slug=), so only parameters the adapter sets
			// itself are rejected. See board_hosted_test.go for the accepted cases.
			{"url_reserved_query", Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: "https://example.com/api/board?channel=tasks"}}},
			{"url_fragment", Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: "https://example.com/api/board#frag"}}},
			{"bad_channel_uppercase", Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: "http://127.0.0.1:4100/api/board", Channel: "Tasks"}}},
			{"bad_channel_trailing_slash", Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: "http://127.0.0.1:4100/api/board", Channel: "tasks/"}}},
			{"negative_lease", Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: "http://127.0.0.1:4100/api/board", Lease: -time.Second}}},
			{"sub_min_lease", Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: "http://127.0.0.1:4100/api/board", Lease: 500 * time.Millisecond}}},
			{"below_30s_lease", Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: "http://127.0.0.1:4100/api/board", Lease: 29 * time.Second}}},
			{"above_1h_lease", Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: "http://127.0.0.1:4100/api/board", Lease: 3601 * time.Second}}},
			{"partial_cf_id", Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: "http://127.0.0.1:4100/api/board", CFAccessClientID: "only-id"}}},
			{"partial_cf_secret", Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: "http://127.0.0.1:4100/api/board", CFAccessClientSecret: "only-secret"}}},
			{"bad_profile", Config{Adapter: AdapterBoard, Actor: "123invalid", Board: &BoardConfig{URL: "http://127.0.0.1:4100/api/board"}}},
			{"auth_in_static_headers", Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: "http://127.0.0.1:4100/api/board", Headers: map[string]string{"authorization": "Bearer leak"}}}},
			{"profile_in_static_headers", Config{Adapter: AdapterBoard, Board: &BoardConfig{URL: "http://127.0.0.1:4100/api/board", Headers: map[string]string{"x-board-profile": "leak"}}}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := Open(tc.cfg)
				if !errors.Is(err, ErrInvalidConfig) {
					t.Fatalf("Open(%s) = %v, want ErrInvalidConfig", tc.name, err)
				}
				if tc.name == "url_userinfo" && strings.Contains(err.Error(), "secret") {
					t.Fatalf("error leaked URL userinfo credential: %v", err)
				}
			})
		}
		if _, err := NewBoardWithBackend(nil, Config{}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("NewBoardWithBackend(nil) = %v, want ErrInvalidConfig", err)
		}
		// Boundary lease values [30s, 3600s] are valid.
		for _, lease := range []time.Duration{30 * time.Second, 3600 * time.Second} {
			if _, err := NewBoardWithBackend(newMemBoardBackend().forActor("w"), Config{Board: &BoardConfig{Lease: lease}}); err != nil {
				t.Fatalf("valid lease %v rejected: %v", lease, err)
			}
		}
	})

	t.Run("load_config_yaml_and_json_board_block", func(t *testing.T) {
		dir := t.TempDir()
		yamlPath := filepath.Join(dir, "board.yaml")
		yamlContent := `task_store:
  adapter: board
  actor: worker-yaml
  timeout: 15s
  board:
    url: http://127.0.0.1:4100/api/board
    token: yaml-tok
    channel: work/triage
    lease: 5m
    cf_access_client_id: id-1
    cf_access_client_secret: sec-1
    headers:
      x-vercel-protection-bypass: bypass-1
`
		if err := os.WriteFile(yamlPath, []byte(yamlContent), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(yamlPath)
		if err != nil {
			t.Fatalf("LoadConfig YAML: %v", err)
		}
		if cfg.Adapter != AdapterBoard || cfg.Board == nil || cfg.Board.Channel != "work/triage" ||
			cfg.Board.Lease != 5*time.Minute || cfg.Board.CFAccessClientID != "id-1" ||
			cfg.Board.Headers["x-vercel-protection-bypass"] != "bypass-1" {
			t.Fatalf("unexpected YAML config: %+v, board=%+v", cfg, cfg.Board)
		}

		jsonPath := filepath.Join(dir, "board.json")
		jsonContent := `{"task_store":{"adapter":"board","actor":"worker-json","board":{"url":"https://board.example.com/api/board","channel":"eng/ops","token":"json-tok"}}}`
		if err := os.WriteFile(jsonPath, []byte(jsonContent), 0o600); err != nil {
			t.Fatal(err)
		}
		jcfg, err := LoadConfig(jsonPath)
		if err != nil {
			t.Fatalf("LoadConfig JSON: %v", err)
		}
		if jcfg.Adapter != AdapterBoard || jcfg.Board == nil || jcfg.Board.Channel != "eng/ops" || jcfg.Board.Token != "json-tok" {
			t.Fatalf("unexpected JSON config: %+v, board=%+v", jcfg, jcfg.Board)
		}
	})
}

func TestBoardHTTPWireHeadersRedirectsErrorsAndCaps(t *testing.T) {
	t.Run("sends_bearer_profile_cf_access_and_canonical_headers", func(t *testing.T) {
		var mu sync.Mutex
		var seenDiscoveryAuth string
		var seenTaskHeaders http.Header

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Path == "/api/board/" {
				seenDiscoveryAuth = r.Header.Get("Authorization")
				if r.Header.Get("CF-Access-Client-Id") != "cid" || r.Header.Get("X-Custom") != "val" {
					w.WriteHeader(403)
					return
				}
				_ = json.NewEncoder(w).Encode(BoardDiscovery{Version: "0.87.1", URL: "http://x/api/board"})
				return
			}
			seenTaskHeaders = r.Header.Clone()
			_ = json.NewEncoder(w).Encode(BoardTasksPage{Tasks: nil, Cursor: "0"})
		}))
		defer srv.Close()

		headers := map[string]string{
			"X-Custom":            "val",
			"cf-access-client-id": "stale-from-map", // must be overridden deterministically by CFAccessClientID
		}
		store, err := Open(Config{
			Adapter: AdapterBoard,
			Actor:   "agent/run_1",
			Board: &BoardConfig{
				URL:                  srv.URL + "/api/board",
				Token:                "secret-token",
				CFAccessClientID:     "cid",
				CFAccessClientSecret: "csec",
				Headers:              headers,
			},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		headers["X-Custom"] = "mutated"

		if _, err := store.Capabilities(context.Background()); err != nil {
			t.Fatalf("Capabilities: %v", err)
		}
		if _, err := store.List(context.Background(), ListQuery{}); err != nil {
			t.Fatalf("List: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		if seenDiscoveryAuth != "" {
			t.Fatalf("GET / discovery sent Authorization %q, want empty", seenDiscoveryAuth)
		}
		if got := seenTaskHeaders.Get("Authorization"); got != "Bearer secret-token" {
			t.Fatalf("Authorization = %q, want Bearer secret-token", got)
		}
		if got := seenTaskHeaders.Get("X-Board-Profile"); got != "agent/run_1" {
			t.Fatalf("X-Board-Profile = %q, want agent/run_1", got)
		}
		if got := seenTaskHeaders.Get("Cf-Access-Client-Id"); got != "cid" {
			t.Fatalf("CF-Access-Client-Id = %q, want cid", got)
		}
		if got := seenTaskHeaders.Get("Cf-Access-Client-Secret"); got != "csec" {
			t.Fatalf("CF-Access-Client-Secret = %q, want csec", got)
		}
		if got := seenTaskHeaders.Get("X-Custom"); got != "val" {
			t.Fatalf("X-Custom = %q, want val (defensive copy failed)", got)
		}
	})

	t.Run("redirects_blocked_no_credential_leak_and_no_silent_mutation_success", func(t *testing.T) {
		var spyHits int
		var mu sync.Mutex
		spy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			spyHits++
			mu.Unlock()
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(200)
			_, _ = w.Write([]byte("<html>CF Access Login</html>"))
		}))
		defer spy.Close()

		redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, spy.URL+"/login", http.StatusFound)
		}))
		defer redirector.Close()

		callerClient := &http.Client{}
		be, err := NewBoardHTTPBackend(BoardHTTPConfig{
			URL:                  redirector.URL + "/api/board",
			Token:                "secret-token",
			Profile:              "worker-1",
			CFAccessClientID:     "cf-id",
			CFAccessClientSecret: "cf-secret",
			HTTPClient:           callerClient,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Must not mutate caller's http.Client.
		if callerClient.CheckRedirect != nil {
			t.Fatal("NewBoardHTTPBackend mutated caller HTTPClient.CheckRedirect")
		}

		ctx := context.Background()
		if _, err := be.ListTasks(ctx, BoardTasksQuery{}); err == nil {
			t.Fatal("ListTasks on 302 redirect returned nil, want error")
		}
		if err := be.EditMessage(ctx, "1", BoardEditRequest{Text: "hi"}); err == nil {
			t.Fatal("EditMessage on 302 redirect returned nil, want error")
		}
		if err := be.UpdateLabels(ctx, "1", BoardLabelRequest{Set: map[string]string{"a": "b"}}); err == nil {
			t.Fatal("UpdateLabels on 302 redirect returned nil, want error")
		}

		mu.Lock()
		hits := spyHits
		mu.Unlock()
		if hits != 0 {
			t.Fatalf("redirect target received %d requests, want 0 (credentials would have leaked)", hits)
		}
	})

	t.Run("empty_2xx_and_ok_false_responses_fail", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasSuffix(r.URL.Path, "/edit"):
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(200)
				_, _ = w.Write([]byte(`{"ok":false}`))
			case strings.HasSuffix(r.URL.Path, "/labels"):
				w.WriteHeader(204)
			default:
				w.WriteHeader(200)
			}
		}))
		defer srv.Close()

		be, err := NewBoardHTTPBackend(BoardHTTPConfig{URL: srv.URL + "/api/board", Token: "t"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := be.ListTasks(context.Background(), BoardTasksQuery{}); err == nil {
			t.Fatal("empty 200 ListTasks returned nil, want error")
		}
		if err := be.EditMessage(context.Background(), "1", BoardEditRequest{Text: "x"}); err == nil {
			t.Fatal("ok=false EditMessage returned nil, want error")
		}
		if err := be.UpdateLabels(context.Background(), "1", BoardLabelRequest{Set: map[string]string{"a": "b"}}); err == nil {
			t.Fatal("204 empty UpdateLabels returned nil, want error")
		}
	})

	t.Run("path_traversal_ids_rejected", func(t *testing.T) {
		be, err := NewBoardHTTPBackend(BoardHTTPConfig{URL: "http://127.0.0.1:4100/api/board", Token: "t"})
		if err != nil {
			t.Fatal(err)
		}
		for _, badID := range []string{"", ".", "..", "a/b", "a\\b", "1?x=1", "1#frag", "bad\nid"} {
			if _, err := be.GetThread(context.Background(), badID, BoardThreadQuery{}); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("GetThread(%q) = %v, want ErrInvalidConfig", badID, err)
			}
		}
	})

	t.Run("error_code_mapping_and_non_json_error", func(t *testing.T) {
		cases := []struct {
			status  int
			body    string
			wantErr error
		}{
			{404, `{"error":{"code":"message_not_found","message":"missing"}}`, ErrNotFound},
			{404, `{"error":{"code":"not_a_task","message":"plain thread"}}`, ErrNotFound},
			{403, `{"error":{"code":"task_not_owned","message":"not owner"}}`, ErrNotOwner},
			{501, `{"error":{"code":"no_tasks","message":"tasks disabled"}}`, ErrUnsupported},
			{501, `{"error":{"code":"not_supported","message":"unsupported"}}`, ErrUnsupported},
			{403, `<html>CF Access Denied</html>`, nil},
		}
		for _, tc := range cases {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			store, err := Open(Config{
				Adapter: AdapterBoard,
				Board:   &BoardConfig{URL: srv.URL + "/api/board", Token: "t"},
			})
			if err != nil {
				srv.Close()
				t.Fatal(err)
			}
			_, err = store.Get(context.Background(), "t-1")
			srv.Close()
			if err == nil {
				t.Fatalf("expected error for status %d body %s", tc.status, tc.body)
			}
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("status %d body %s: err = %v, want %v", tc.status, tc.body, err, tc.wantErr)
				}
			} else {
				var aerr *AdapterError
				if !errors.As(err, &aerr) || aerr.Category != "board_api" {
					t.Fatalf("non-JSON error = %v, want *AdapterError(board_api)", err)
				}
			}
		}
	})

	t.Run("response_size_cap_and_context_timeout", func(t *testing.T) {
		bigSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			chunk := strings.Repeat("a", 64*1024)
			for written := 0; written <= maxOutputBytes+64*1024; written += len(chunk) {
				_, _ = w.Write([]byte(chunk))
			}
		}))
		defer bigSrv.Close()

		bigStore, err := Open(Config{
			Adapter: AdapterBoard,
			Board:   &BoardConfig{URL: bigSrv.URL + "/api/board", Token: "t"},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = bigStore.List(context.Background(), ListQuery{})
		var aerr *AdapterError
		if !errors.As(err, &aerr) || !strings.Contains(err.Error(), "exceeds") {
			t.Fatalf("oversized response err = %v, want AdapterError exceeding cap", err)
		}

		slowDone := make(chan struct{})
		slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-slowDone:
			case <-r.Context().Done():
			}
		}))
		defer func() {
			close(slowDone)
			slowSrv.Close()
		}()

		slowStore, err := Open(Config{
			Adapter: AdapterBoard,
			Timeout: 60 * time.Millisecond,
			Board:   &BoardConfig{URL: slowSrv.URL + "/api/board", Token: "t"},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = slowStore.List(context.Background(), ListQuery{})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("timeout err = %v, want context.DeadlineExceeded", err)
		}
	})
}

func TestBoardLabelsMetadataTextAndStateMapping(t *testing.T) {
	t.Run("text_round_trip_and_crlf", func(t *testing.T) {
		title, desc := splitBoardTaskText("Single line")
		if title != "Single line" || desc != "" {
			t.Fatalf("single line = (%q, %q)", title, desc)
		}
		formatted := formatBoardTaskText("Fix bug", "Line 1\nLine 2")
		title, desc = splitBoardTaskText(formatted)
		if title != "Fix bug" || desc != "Line 1\nLine 2" {
			t.Fatalf("multiline = (%q, %q)", title, desc)
		}
		title, desc = splitBoardTaskText("CRLF title\r\n\r\nBody line 1\r\nBody line 2")
		if title != "CRLF title" || desc != "Body line 1\nBody line 2" {
			t.Fatalf("CRLF = (%q, %q)", title, desc)
		}
	})

	t.Run("label_encoding_native_kv_empty_val_and_collision_free_bare_tags", func(t *testing.T) {
		k, v, err := encodeBoardLabel("step=fix")
		if err != nil || k != "step" || v != "fix" {
			t.Fatalf("native kv = (%q, %q, %v)", k, v, err)
		}
		// Empty value after '=' must use label.* namespace so it round-trips as "key=".
		ke, ve, err := encodeBoardLabel("key=")
		if err != nil || !strings.HasPrefix(ke, "label.") || ve != "key=" {
			t.Fatalf("key= = (%q, %q, %v)", ke, ve, err)
		}
		k1, v1, err := encodeBoardLabel("Foo")
		if err != nil || v1 != "Foo" || !strings.HasPrefix(k1, "label.") {
			t.Fatalf("Foo = (%q, %q, %v)", k1, v1, err)
		}
		k2, v2, err := encodeBoardLabel("foo")
		if err != nil || v2 != "foo" || k1 == k2 {
			t.Fatalf("Foo vs foo collided: %q == %q", k1, k2)
		}
		k3, _, err := encodeBoardLabel("a/b")
		if err != nil {
			t.Fatal(err)
		}
		k4, _, err := encodeBoardLabel("a-b")
		if err != nil {
			t.Fatal(err)
		}
		if k3 == k4 {
			t.Fatalf("a/b vs a-b collided: %q == %q", k3, k4)
		}
		longLabel := strings.Repeat("x", 100)
		kl, vl, err := encodeBoardLabel(longLabel)
		if err != nil || len(kl) > 64 || vl != longLabel {
			t.Fatalf("long label = (%q len=%d, %v)", kl, len(kl), err)
		}
		if _, _, err := encodeBoardLabel("   "); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("empty label err = %v, want ErrInvalidConfig", err)
		}
		if _, _, err := encodeBoardLabel("bad\x00val"); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("control char label err = %v, want ErrInvalidConfig", err)
		}
		if _, err := encodeBoardMetadataKey("UpperCase"); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("uppercase metadata key err = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("http_full_lifecycle_status_defer_assignee_and_pagination", func(t *testing.T) {
		mem := newMemBoardBackend()
		mem.maxPageSize = 2
		srv := newFakeBoardHTTPServer(t, mem, "tok", "", "")
		defer srv.Close()

		storeA, err := Open(Config{
			Adapter: AdapterBoard,
			Actor:   "worker-a",
			Board:   &BoardConfig{URL: srv.URL + "/api/board", Token: "tok", Lease: 60 * time.Second},
		})
		if err != nil {
			t.Fatal(err)
		}
		storeB, err := Open(Config{
			Adapter: AdapterBoard,
			Actor:   "worker-b",
			Board:   &BoardConfig{URL: srv.URL + "/api/board", Token: "tok", Lease: 60 * time.Second},
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()

		p1 := 1
		// Bare profile assignee on Create is qualified via GET /me.
		t1, err := storeA.Create(ctx, CreateInput{
			Title:       "Initial title",
			Description: "Initial desc",
			Type:        "bug",
			Priority:    &p1,
			Assignee:    "worker-a",
			Labels:      []string{"step=fix", "P0", "key="},
			Metadata:    map[string]string{"env": "prod"},
		})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if t1.Title != "Initial title" || t1.Description != "Initial desc" || t1.Type != "bug" || t1.Priority != 1 ||
			t1.Assignee != "local:user:tester+worker-a" {
			t.Fatalf("unexpected Create result: %+v", t1)
		}
		if !slices.Contains(t1.Labels, "step=fix") || !slices.Contains(t1.Labels, "P0") || !slices.Contains(t1.Labels, "key=") {
			t.Fatalf("unexpected Labels: %v", t1.Labels)
		}

		// Upfront validation in Update: invalid status must not partially edit Title.
		badStatus := Status("bogus")
		badTitle := "Should not persist"
		if _, err := storeA.Update(ctx, t1.ID, UpdateInput{Title: &badTitle, Status: &badStatus}); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("Update with unsupported status = %v, want ErrUnsupported", err)
		}
		unchanged, err := storeA.Get(ctx, t1.ID)
		if err != nil || unchanged.Title != "Initial title" {
			t.Fatalf("title mutated despite upfront invalid status: %+v", unchanged)
		}

		// Future DeferUntil sets StatusDeferred and excludes task from Ready.
		futureDefer := time.Now().UTC().Add(2 * time.Hour).Truncate(time.Second)
		newDesc := "Updated desc"
		p2 := 2
		assigneeB := "worker-b"
		updated, err := storeA.Update(ctx, t1.ID, UpdateInput{
			Description: &newDesc,
			Priority:    &p2,
			DeferUntil:  &futureDefer,
			Assignee:    &assigneeB,
		})
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		if updated.Status != StatusDeferred || updated.Assignee != "local:user:tester+worker-b" {
			t.Fatalf("expected StatusDeferred & qualified worker-b, got %+v", updated)
		}
		readyWhileDeferred, err := storeA.Ready(ctx, ListQuery{})
		if err != nil || containsTaskID(readyWhileDeferred, t1.ID) {
			t.Fatalf("Ready included future-deferred task %s: %+v, err=%v", t1.ID, readyWhileDeferred, err)
		}

		// ClearDefer and clear Assignee return task to StatusOpen and Ready.
		emptyAssignee := ""
		cleared, err := storeA.Update(ctx, t1.ID, UpdateInput{ClearDefer: true, Assignee: &emptyAssignee})
		if err != nil || cleared.Status != StatusOpen || cleared.DeferUntil != nil || cleared.Assignee != "" {
			t.Fatalf("ClearDefer/unassign = %+v, %v", cleared, err)
		}
		readyAfterClear, err := storeA.Ready(ctx, ListQuery{})
		if err != nil || !containsTaskID(readyAfterClear, t1.ID) {
			t.Fatalf("Ready missing task %s after ClearDefer", t1.ID)
		}

		// Status transitions over HTTP: in_progress -> blocked (with held claim!) -> open -> needs-human -> open -> failed -> reopen -> closed.
		inProg := StatusInProgress
		claimedViaUpdate, err := storeA.Update(ctx, t1.ID, UpdateInput{Status: &inProg})
		if err != nil || claimedViaUpdate.Status != StatusInProgress {
			t.Fatalf("Update StatusInProgress = %+v, %v", claimedViaUpdate, err)
		}
		blockedStatus := StatusBlocked
		blocked, err := storeA.Update(ctx, t1.ID, UpdateInput{Status: &blockedStatus})
		if err != nil || blocked.Status != StatusBlocked {
			t.Fatalf("Update StatusBlocked from claimed = %+v, %v", blocked, err)
		}
		openStatus := StatusOpen
		unblocked, err := storeA.Update(ctx, t1.ID, UpdateInput{Status: &openStatus})
		if err != nil || unblocked.Status != StatusOpen {
			t.Fatalf("Update StatusOpen from blocked = %+v, %v", unblocked, err)
		}
		needsHuman := StatusNeedsHuman
		nh, err := storeA.Update(ctx, t1.ID, UpdateInput{Status: &needsHuman})
		if err != nil || nh.Status != StatusNeedsHuman {
			t.Fatalf("StatusNeedsHuman = %+v, %v", nh, err)
		}
		if _, err := storeA.Update(ctx, t1.ID, UpdateInput{Status: &openStatus}); err != nil {
			t.Fatalf("Unblock from needs-human: %v", err)
		}

		// Reopen failed task over HTTP via Update(StatusOpen).
		mem.markFailed(t1.ID, "transient failure")
		reopened, err := storeA.Update(ctx, t1.ID, UpdateInput{Status: &openStatus})
		if err != nil || reopened.Status != StatusOpen {
			t.Fatalf("Reopen failed task = %+v, %v", reopened, err)
		}

		// Claim and Close with bare profile IfAssignee: "worker-a" + whitespace-only Reason.
		if _, err := storeA.Claim(ctx, t1.ID); err != nil {
			t.Fatal(err)
		}
		if err := storeA.Close(ctx, t1.ID, CloseInput{IfAssignee: "worker-a", Reason: "   "}); err != nil {
			t.Fatalf("Close with bare IfAssignee & whitespace reason: %v", err)
		}
		// Closing already-finished task is idempotent.
		if err := storeA.Close(ctx, t1.ID, CloseInput{Reason: "again"}); err != nil {
			t.Fatalf("idempotent Close on finished task: %v", err)
		}

		// Unclaimed Close on waiting & blocked tasks cancels cleanly; force-close cancels another's claim.
		blocker, err := storeA.Create(ctx, CreateInput{Title: "Blocker"})
		if err != nil {
			t.Fatal(err)
		}
		dep, err := storeA.Create(ctx, CreateInput{Title: "Waiting dep"})
		if err != nil {
			t.Fatal(err)
		}
		if err := storeA.AddDependency(ctx, dep.ID, blocker.ID); err != nil {
			t.Fatal(err)
		}
		if err := storeA.Close(ctx, dep.ID, CloseInput{Reason: "not needed"}); err != nil {
			t.Fatalf("Close waiting task: %v", err)
		}
		if err := storeA.Close(ctx, dep.ID, CloseInput{Reason: "again"}); err != nil {
			t.Fatalf("idempotent Close canceled task: %v", err)
		}
		if _, err := storeB.Claim(ctx, blocker.ID); err != nil {
			t.Fatal(err)
		}
		if err := storeA.Close(ctx, blocker.ID, CloseInput{Reason: "steal"}); !errors.Is(err, ErrLostRace) {
			t.Fatalf("non-force Close of other's claim = %v, want ErrLostRace", err)
		}
		if err := storeA.Close(ctx, blocker.ID, CloseInput{Reason: "forced", Force: true}); err != nil {
			t.Fatalf("force Close: %v", err)
		}

		// Heartbeat on nonexistent ID returns ErrNotFound.
		if err := storeA.Heartbeat(ctx, "999999"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Heartbeat nonexistent = %v, want ErrNotFound", err)
		}

		// Get and Comments on a reply ID must return ErrNotFound (not parent task).
		extra, err := storeA.Create(ctx, CreateInput{Title: "Thread task"})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 5; i++ {
			if err := storeA.AddComment(ctx, extra.ID, fmt.Sprintf("reply-%d", i)); err != nil {
				t.Fatal(err)
			}
		}
		comments, err := storeA.Comments(ctx, extra.ID)
		if err != nil || len(comments) != 5 {
			t.Fatalf("paginated Comments got %d (err=%v), want 5", len(comments), err)
		}
		if _, err := storeA.Get(ctx, comments[0].ID); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get(replyID) = %v, want ErrNotFound", err)
		}
		if _, err := storeA.Comments(ctx, comments[0].ID); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Comments(replyID) = %v, want ErrNotFound", err)
		}

		// Paginated List across > maxPageSize tasks.
		allTasks, err := storeA.List(ctx, ListQuery{IncludeClosed: true})
		if err != nil || len(allTasks) < 4 {
			t.Fatalf("paginated List got %d tasks (err=%v), want >= 4", len(allTasks), err)
		}
	})
}

type failingCompleteBoardBackend struct {
	BoardBackend
	failCompleteErr error
	failReleaseErr  error
	releaseCalls    int
}

func (f *failingCompleteBoardBackend) CompleteTask(ctx context.Context, id string, req BoardCompleteRequest) (BoardMessage, error) {
	if f.failCompleteErr != nil {
		return BoardMessage{}, f.failCompleteErr
	}
	return f.BoardBackend.CompleteTask(ctx, id, req)
}

func (f *failingCompleteBoardBackend) ReleaseTask(ctx context.Context, id string, req BoardReleaseRequest) (BoardMessage, error) {
	f.releaseCalls++
	if f.failReleaseErr != nil {
		return BoardMessage{}, f.failReleaseErr
	}
	return f.BoardBackend.ReleaseTask(ctx, id, req)
}

func TestBoardClaimExpiryAndRecoveryPaths(t *testing.T) {
	ctx := context.Background()

	t.Run("expired_claim_maps_open_and_evicts_on_heartbeat_release_block_close", func(t *testing.T) {
		mem := newMemBoardBackend()
		storeA, err := NewBoardWithBackend(mem.forActor("worker-a"), Config{Actor: "worker-a"})
		if err != nil {
			t.Fatal(err)
		}

		// 1. Heartbeat eviction after expiry.
		t1, err := storeA.Create(ctx, CreateInput{Title: "Expire heartbeat"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := storeA.Claim(ctx, t1.ID); err != nil {
			t.Fatal(err)
		}
		mem.expireClaim(t1.ID)

		got, err := storeA.Get(ctx, t1.ID)
		if err != nil || got.Status != StatusOpen || got.Assignee != "" {
			t.Fatalf("lapsed claim Get = %+v, %v; want StatusOpen with empty Assignee", got, err)
		}
		if err := storeA.Heartbeat(ctx, t1.ID); !errors.Is(err, ErrNotOwner) {
			t.Fatalf("Heartbeat on expired claim = %v, want ErrNotOwner", err)
		}
		if _, held, err := storeA.loadClaim(context.Background(), t1.ID); err != nil {
			t.Fatalf("loadClaim: %v", err)
		} else if held {
			t.Fatal("stale claim was not evicted on Heartbeat claim_lost")
		}

		// 2. Release eviction after expiry.
		if _, err := storeA.Claim(ctx, t1.ID); err != nil {
			t.Fatalf("reclaim after expiry: %v", err)
		}
		mem.expireClaim(t1.ID)
		if err := storeA.Release(ctx, t1.ID); !errors.Is(err, ErrNotOwner) {
			t.Fatalf("Release on expired claim = %v, want ErrNotOwner", err)
		}
		if _, held, err := storeA.loadClaim(context.Background(), t1.ID); err != nil {
			t.Fatalf("loadClaim: %v", err)
		} else if held {
			t.Fatal("stale claim was not evicted on Release claim_lost")
		}

		// 3. BlockTask eviction after expiry allows subsequent ownerless block.
		if _, err := storeA.Claim(ctx, t1.ID); err != nil {
			t.Fatal(err)
		}
		mem.expireClaim(t1.ID)
		blockedStatus := StatusBlocked
		if _, err := storeA.Update(ctx, t1.ID, UpdateInput{Status: &blockedStatus}); !errors.Is(err, ErrNotOwner) {
			t.Fatalf("Block on expired claim = %v, want ErrNotOwner", err)
		}
		if _, held, err := storeA.loadClaim(context.Background(), t1.ID); err != nil {
			t.Fatalf("loadClaim: %v", err)
		} else if held {
			t.Fatal("stale claim was not evicted on BlockTask claim_lost")
		}
		// Retry now succeeds without stale epoch/token.
		if b, err := storeA.Update(ctx, t1.ID, UpdateInput{Status: &blockedStatus}); err != nil || b.Status != StatusBlocked {
			t.Fatalf("retry Block after eviction = %+v, %v", b, err)
		}

		// 4. Close on expired claim: non-force returns ErrLostRace + evicts; force cancels.
		openStatus := StatusOpen
		if _, err := storeA.Update(ctx, t1.ID, UpdateInput{Status: &openStatus}); err != nil {
			t.Fatal(err)
		}
		if _, err := storeA.Claim(ctx, t1.ID); err != nil {
			t.Fatal(err)
		}
		mem.expireClaim(t1.ID)
		if err := storeA.Close(ctx, t1.ID, CloseInput{Reason: "done"}); !errors.Is(err, ErrLostRace) {
			t.Fatalf("Close on expired claim = %v, want ErrLostRace", err)
		}
		if _, held, err := storeA.loadClaim(context.Background(), t1.ID); err != nil {
			t.Fatalf("loadClaim: %v", err)
		} else if held {
			t.Fatal("stale claim was not evicted on Close claim_lost")
		}

		t2, err := storeA.Create(ctx, CreateInput{Title: "Expire force close"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := storeA.Claim(ctx, t2.ID); err != nil {
			t.Fatal(err)
		}
		mem.expireClaim(t2.ID)
		if err := storeA.Close(ctx, t2.ID, CloseInput{Reason: "force", Force: true}); err != nil {
			t.Fatalf("force Close on expired claim: %v", err)
		}
	})

	t.Run("unclaimed_close_releases_or_caches_temp_claim_on_complete_failure", func(t *testing.T) {
		mem := newMemBoardBackend()
		wrapped := &failingCompleteBoardBackend{
			BoardBackend:    mem.forActor("worker-a"),
			failCompleteErr: &BoardAPIError{Status: 503, Code: "unavailable", Message: "transient"},
		}
		store, err := NewBoardWithBackend(wrapped, Config{Actor: "worker-a"})
		if err != nil {
			t.Fatal(err)
		}
		task, err := store.Create(ctx, CreateInput{Title: "Transient complete failure"})
		if err != nil {
			t.Fatal(err)
		}

		// Case 1: CompleteTask fails, ReleaseTask succeeds -> task returns to open, not stranded.
		if err := store.Close(ctx, task.ID, CloseInput{Reason: "done"}); err == nil {
			t.Fatal("expected Close error on CompleteTask 503")
		}
		if wrapped.releaseCalls != 1 {
			t.Fatalf("releaseCalls = %d, want 1", wrapped.releaseCalls)
		}
		got, err := store.Get(ctx, task.ID)
		if err != nil || got.Status != StatusOpen {
			t.Fatalf("task after temp claim release = %+v, %v; want StatusOpen", got, err)
		}

		// Case 2: Both CompleteTask and ReleaseTask fail -> temp claim cached so caller can Release later.
		wrapped.failReleaseErr = &BoardAPIError{Status: 503, Code: "unavailable", Message: "release down"}
		if err := store.Close(ctx, task.ID, CloseInput{Reason: "done"}); err == nil {
			t.Fatal("expected Close error when CompleteTask and ReleaseTask fail")
		}
		if _, held, err := store.loadClaim(context.Background(), task.ID); err != nil {
			t.Fatalf("loadClaim: %v", err)
		} else if !held {
			t.Fatal("expected temp claim to be cached when fallback ReleaseTask fails")
		}
		wrapped.failReleaseErr = nil
		if err := store.Release(ctx, task.ID); err != nil {
			t.Fatalf("subsequent Release of cached temp claim failed: %v", err)
		}
	})

	t.Run("setClaim_does_not_regress_epoch", func(t *testing.T) {
		store, err := NewBoardWithBackend(newMemBoardBackend().forActor("w"), Config{})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.storeClaim(context.Background(), "1", BoardClaim{Epoch: 5, Token: "new"}); err != nil {
			t.Fatalf("storeClaim: %v", err)
		}
		if err := store.storeClaim(context.Background(), "1", BoardClaim{Epoch: 4, Token: "old"}); err != nil {
			t.Fatalf("storeClaim: %v", err)
		}
		c, ok, err := store.loadClaim(context.Background(), "1")
		if err != nil {
			t.Fatalf("loadClaim: %v", err)
		}
		if !ok || c.Epoch != 5 || c.Token != "new" {
			t.Fatalf("setClaim regressed epoch: %+v", c)
		}
	})

	t.Run("updateClaimUntil_does_not_resurrect_deleted_claim_or_regress_until", func(t *testing.T) {
		store, err := NewBoardWithBackend(newMemBoardBackend().forActor("w"), Config{})
		if err != nil {
			t.Fatal(err)
		}
		later := time.Now().UTC().Add(10 * time.Minute).Format(time.RFC3339Nano)
		earlier := time.Now().UTC().Add(5 * time.Minute).Format(time.RFC3339Nano)
		if err := store.storeClaim(context.Background(), "1", BoardClaim{Epoch: 1, Token: "tok", Until: later}); err != nil {
			t.Fatalf("storeClaim: %v", err)
		}
		if err := store.refreshClaimUntil(context.Background(), "1", 1, earlier); err != nil {
			t.Fatalf("refreshClaimUntil: %v", err)
		}
		c, ok, err := store.loadClaim(context.Background(), "1")
		if err != nil {
			t.Fatalf("loadClaim: %v", err)
		}
		if !ok || c.Until != later {
			t.Fatalf("updateClaimUntil regressed Until: %+v", c)
		}
		if err := store.removeClaim(context.Background(), "1", 1); err != nil {
			t.Fatalf("removeClaim: %v", err)
		}
		if err := store.refreshClaimUntil(context.Background(), "1", 1, later); err != nil {
			t.Fatalf("refreshClaimUntil: %v", err)
		}
		if _, ok, err := store.loadClaim(context.Background(), "1"); err != nil {
			t.Fatalf("loadClaim: %v", err)
		} else if ok {
			t.Fatal("updateClaimUntil resurrected deleted claim")
		}
	})

	t.Run("close_if_assignee_rejects_same_profile_on_other_principal", func(t *testing.T) {
		mem := newMemBoardBackend()
		store, err := NewBoardWithBackend(mem.forActor("worker-a"), Config{Actor: "worker-a"})
		if err != nil {
			t.Fatal(err)
		}
		task, err := store.Create(ctx, CreateInput{Title: "Cross-principal guard"})
		if err != nil {
			t.Fatal(err)
		}
		// Simulate another principal holding the same profile name "worker-a".
		mem.mu.Lock()
		th := mem.tasks[task.ID]
		th.root.Task.State = "claimed"
		th.root.Task.Claim = &BoardTaskClaim{
			Actor: "other:user:bob+worker-a",
			Until: time.Now().UTC().Add(5 * time.Minute).Format(time.RFC3339Nano),
		}
		mem.mu.Unlock()

		if err := store.Close(ctx, task.ID, CloseInput{IfAssignee: "worker-a", Force: true}); !errors.Is(err, ErrLostRace) {
			t.Fatalf("Close matched bare profile across different principal: err = %v, want ErrLostRace", err)
		}
	})

	t.Run("unclaimed_close_does_not_cache_dead_claim_when_release_returns_claim_lost", func(t *testing.T) {
		mem := newMemBoardBackend()
		wrapped := &failingCompleteBoardBackend{
			BoardBackend:    mem.forActor("worker-a"),
			failCompleteErr: &BoardAPIError{Status: 504, Code: "unavailable", Message: "timeout"},
			failReleaseErr:  &BoardAPIError{Status: 409, Code: "claim_lost", Message: "already settled"},
		}
		store, err := NewBoardWithBackend(wrapped, Config{Actor: "worker-a"})
		if err != nil {
			t.Fatal(err)
		}
		task, err := store.Create(ctx, CreateInput{Title: "Terminal release error"})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Close(ctx, task.ID, CloseInput{Reason: "done"}); err == nil {
			t.Fatal("expected Close error on CompleteTask 504")
		}
		if _, held, err := store.loadClaim(context.Background(), task.ID); err != nil {
			t.Fatalf("loadClaim: %v", err)
		} else if held {
			t.Fatal("Close cached dead temporary claim after ReleaseTask returned claim_lost")
		}
	})

	t.Run("update_status_open_reports_expired_lease_and_evicts_claim", func(t *testing.T) {
		mem := newMemBoardBackend()
		store, err := NewBoardWithBackend(mem.forActor("worker-a"), Config{Actor: "worker-a"})
		if err != nil {
			t.Fatal(err)
		}
		task, err := store.Create(ctx, CreateInput{Title: "Expired deferred claim"})
		if err != nil {
			t.Fatal(err)
		}
		deferAt := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
		if _, err := store.Update(ctx, task.ID, UpdateInput{DeferUntil: &deferAt}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Claim(ctx, task.ID); err != nil {
			t.Fatal(err)
		}
		past := time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano)
		mem.expireClaim(task.ID)
		if err := store.storeClaim(context.Background(), task.ID, BoardClaim{Epoch: 1, Token: "expired-tok", Until: past}); err != nil {
			t.Fatalf("storeClaim: %v", err)
		}

		openStatus := StatusOpen
		_, err = store.Update(ctx, task.ID, UpdateInput{Status: &openStatus})
		if !errors.Is(err, ErrLostRace) {
			t.Fatalf("Update(StatusOpen) on expired claim = %v, want ErrLostRace", err)
		}
		if !strings.Contains(err.Error(), task.ID) || !strings.Contains(err.Error(), "expired lease") {
			t.Fatalf("error %q must name task %s and the expired lease", err, task.ID)
		}
		if _, held, err := store.loadClaim(context.Background(), task.ID); err != nil {
			t.Fatalf("loadClaim: %v", err)
		} else if held {
			t.Fatal("expired local claim was not evicted by Update(StatusOpen)")
		}
	})

	t.Run("update_revision_conflict_maps_to_lost_race", func(t *testing.T) {
		mem := newMemBoardBackend()
		store, err := NewBoardWithBackend(&conflictEditBoardBackend{BoardBackend: mem.forActor("worker-a")}, Config{Actor: "worker-a"})
		if err != nil {
			t.Fatal(err)
		}
		task, err := store.Create(ctx, CreateInput{Title: "Original"})
		if err != nil {
			t.Fatal(err)
		}
		renamed := "Concurrent edit"
		if _, err := store.Update(ctx, task.ID, UpdateInput{Title: &renamed}); !errors.Is(err, ErrLostRace) {
			t.Fatalf("Update on revision_conflict = %v, want ErrLostRace", err)
		}
	})
}

type conflictEditBoardBackend struct {
	BoardBackend
}

func (c *conflictEditBoardBackend) EditMessage(ctx context.Context, id string, req BoardEditRequest) error {
	if req.Revision == nil {
		return fmt.Errorf("expected non-nil Revision for CAS edit")
	}
	return &BoardAPIError{Status: 409, Code: "revision_conflict", Message: "stale revision"}
}

// noPrincipalBoardBackend answers GET /me without a principal (a deployment
// with no principal+profile actor concept) and records the assignee values the
// adapter sends on create and assign.
type noPrincipalBoardBackend struct {
	BoardBackend

	mu       sync.Mutex
	created  []string
	assigned []string
}

func (n *noPrincipalBoardBackend) Me(ctx context.Context) (BoardMe, error) {
	return BoardMe{Actor: "worker-a", Kind: "agent", Handle: "worker-a", Name: "Worker"}, nil
}

func (n *noPrincipalBoardBackend) CreateTask(ctx context.Context, req BoardCreateTaskRequest) (BoardCreateTaskResponse, error) {
	if req.For != nil {
		n.mu.Lock()
		n.created = append(n.created, *req.For)
		n.mu.Unlock()
	}
	// The in-memory backend only accepts actors under its own principal; drop
	// For so the recorded value is what the adapter sent.
	req.For = nil
	return n.BoardBackend.CreateTask(ctx, req)
}

func (n *noPrincipalBoardBackend) AssignTask(ctx context.Context, id string, req BoardAssignRequest) (BoardMessage, error) {
	if req.For != nil {
		n.mu.Lock()
		n.assigned = append(n.assigned, *req.For)
		n.mu.Unlock()
	}
	req.For = nil
	return n.BoardBackend.AssignTask(ctx, id, req)
}

func TestBoardWithoutPrincipalPassesAssigneesThrough(t *testing.T) {
	ctx := context.Background()
	mem := newMemBoardBackend()
	backend := &noPrincipalBoardBackend{BoardBackend: mem.forActor("worker-a")}
	store, err := NewBoardWithBackend(backend, Config{Actor: "worker-a"})
	if err != nil {
		t.Fatalf("NewBoardWithBackend: %v", err)
	}

	task, err := store.Create(ctx, CreateInput{Title: "No principal", Assignee: "worker-a"})
	if err != nil {
		t.Fatalf("Create with Assignee on a board without a principal = %v, want nil", err)
	}
	backend.mu.Lock()
	created := append([]string(nil), backend.created...)
	backend.mu.Unlock()
	if len(created) != 1 || created[0] != "worker-a" {
		t.Fatalf("Create sent for=%v, want [worker-a] passed through unchanged", created)
	}

	// A bare profile cannot be proven to belong to the caller without a
	// principal, so it reports a mismatch instead of failing the call.
	matched, err := store.matchesAssignee(ctx, "other:user:bob+worker-a", "worker-a")
	if err != nil || matched {
		t.Fatalf("matchesAssignee without a principal = (%v, %v), want (false, nil)", matched, err)
	}

	// Bare assignees are still validated.
	if _, err := store.Create(ctx, CreateInput{Title: "Bad assignee", Assignee: "!!invalid"}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Create with invalid bare assignee = %v, want ErrInvalidConfig", err)
	}

	// Full actor IDs still pass through untouched.
	if _, err := store.Create(ctx, CreateInput{Title: "Qualified", Assignee: "other:user:bob+worker-a"}); err != nil {
		t.Fatalf("Create with qualified assignee = %v, want nil", err)
	}
	backend.mu.Lock()
	created = append([]string(nil), backend.created...)
	backend.mu.Unlock()
	if len(created) != 2 || created[1] != "other:user:bob+worker-a" {
		t.Fatalf("Create sent for=%v, want the qualified actor ID passed through", created)
	}

	assignee := "worker-b"
	if _, err := store.Update(ctx, task.ID, UpdateInput{Assignee: &assignee}); err != nil {
		t.Fatalf("Update with Assignee on a board without a principal = %v, want nil", err)
	}
	backend.mu.Lock()
	assigned := append([]string(nil), backend.assigned...)
	backend.mu.Unlock()
	if len(assigned) != 1 || assigned[0] != "worker-b" {
		t.Fatalf("Update sent for=%v, want [worker-b] passed through unchanged", assigned)
	}
}

func TestBoardHonoursConfigMaxOutputBytes(t *testing.T) {
	ctx := context.Background()
	body := `{"tasks":[],"cursor":"0","pad":"` + strings.Repeat("a", 4096) + `"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()

	capped, err := Open(Config{
		Adapter:        AdapterBoard,
		MaxOutputBytes: 512,
		Board:          &BoardConfig{URL: srv.URL + "/api/board", Token: "t"},
	})
	if err != nil {
		t.Fatalf("Open with MaxOutputBytes=512: %v", err)
	}
	_, err = capped.List(ctx, ListQuery{})
	if !errors.Is(err, ErrOutputLimit) {
		t.Fatalf("List with MaxOutputBytes=512 = %v, want ErrOutputLimit", err)
	}
	var aerr *AdapterError
	if !errors.As(err, &aerr) || aerr.Category != "board_api" {
		t.Fatalf("overflow error = %v, want *AdapterError(board_api)", err)
	}

	uncapped, err := Open(Config{
		Adapter: AdapterBoard,
		Board:   &BoardConfig{URL: srv.URL + "/api/board", Token: "t"},
	})
	if err != nil {
		t.Fatalf("Open with the default cap: %v", err)
	}
	if _, err := uncapped.List(ctx, ListQuery{}); err != nil {
		t.Fatalf("List with the default cap = %v, want nil", err)
	}
}
