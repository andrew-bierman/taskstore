package taskstore

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"
)

type rawBeadsIssue struct {
	ID              string            `json:"id"`
	Title           string            `json:"title"`
	Description     string            `json:"description"`
	Status          string            `json:"status"`
	IssueType       string            `json:"issue_type"`
	Priority        int               `json:"priority"`
	Assignee        string            `json:"assignee"`
	Owner           string            `json:"owner"`
	Labels          []string          `json:"labels"`
	Metadata        map[string]string `json:"metadata"`
	Revision        string            `json:"revision"`
	CloseReason     string            `json:"close_reason"`
	CreatedAt       string            `json:"created_at"`
	UpdatedAt       string            `json:"updated_at"`
	ClosedAt        string            `json:"closed_at"`
	DeferUntil      string            `json:"defer_until"`
	BlockedBy       []rawBeadsDep     `json:"blocked_by"`
	Deps            []rawBeadsDep     `json:"dependencies"`
	DependencyCount int               `json:"dependency_count"`
}

type rawBeadsDep struct {
	ID          string `json:"id"`
	IssueID     string `json:"issue_id"`
	DependsOnID string `json:"depends_on_id"`
	Title       string `json:"title"`
	Type        string `json:"type"`
	DepType     string `json:"dependency_type"`
}

type rawBeadsComment struct {
	ID        json.RawMessage `json:"id"`
	IssueID   string          `json:"issue_id"`
	Author    string          `json:"author"`
	Text      string          `json:"text"`
	Body      string          `json:"body"`
	CreatedAt string          `json:"created_at"`
}

func resolveBinary(configured, fallback string) (string, error) {
	bin := strings.TrimSpace(configured)
	if bin == "" {
		bin = fallback
	}
	resolved, err := exec.LookPath(bin)
	if err != nil {
		return "", fmt.Errorf("%w: locate %q: %v", ErrInvalidConfig, bin, err)
	}
	return resolved, nil
}

func parseFlexibleTime(s string) *time.Time {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05",
		"2006-01-02",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			u := t.UTC()
			return &u
		}
	}
	return nil
}

func normalizeStatus(s string) Status {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "open", "ready":
		return StatusOpen
	case "in_progress", "in-progress":
		return StatusInProgress
	case "blocked":
		return StatusBlocked
	case "deferred":
		return StatusDeferred
	case "closed":
		return StatusClosed
	case "needs-human", "needs_human":
		return StatusNeedsHuman
	default:
		return Status(strings.ToLower(strings.TrimSpace(s)))
	}
}

func normalizeLabels(labels []string) []string {
	if len(labels) == 0 {
		return nil
	}
	out := make([]string, 0, len(labels))
	for _, l := range labels {
		l = strings.TrimSpace(l)
		if l != "" && !slices.Contains(out, l) {
			out = append(out, l)
		}
	}
	return out
}

func (r rawBeadsIssue) toTask() Task {
	t := Task{
		ID:          r.ID,
		Title:       r.Title,
		Description: r.Description,
		Status:      normalizeStatus(r.Status),
		State:       r.Status,
		Type:        r.IssueType,
		Priority:    r.Priority,
		Assignee:    r.Assignee,
		Owner:       r.Owner,
		Labels:      normalizeLabels(r.Labels),
		Metadata:    r.Metadata,
		Revision:    r.Revision,
		CloseReason: r.CloseReason,
		CreatedAt:   parseFlexibleTime(r.CreatedAt),
		UpdatedAt:   parseFlexibleTime(r.UpdatedAt),
		ClosedAt:    parseFlexibleTime(r.ClosedAt),
		DeferUntil:  parseFlexibleTime(r.DeferUntil),
	}
	deps := r.BlockedBy
	if len(deps) == 0 {
		deps = r.Deps
	}
	t.BlockedBy = rawDepsToRefs(deps)
	return t
}

func rawDepsToRefs(deps []rawBeadsDep) []DependencyRef {
	if len(deps) == 0 {
		return nil
	}
	refs := make([]DependencyRef, 0, len(deps))
	for _, d := range deps {
		id := d.DependsOnID
		if id == "" {
			id = d.ID
		}
		if id == "" {
			continue
		}
		typ := d.DepType
		if typ == "" {
			typ = d.Type
		}
		refs = append(refs, DependencyRef{ID: id, Title: d.Title, Type: typ})
	}
	return refs
}

func (c rawBeadsComment) toComment(defaultIssueID string) Comment {
	id := strings.Trim(strings.TrimSpace(string(c.ID)), `"`)
	body := c.Text
	if body == "" {
		body = c.Body
	}
	issueID := c.IssueID
	if issueID == "" {
		issueID = defaultIssueID
	}
	return Comment{
		ID:        id,
		IssueID:   issueID,
		Author:    c.Author,
		Body:      body,
		CreatedAt: parseFlexibleTime(c.CreatedAt),
	}
}

func parseSingleOrSliceRawIssues(data []byte) ([]rawBeadsIssue, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	if trimmed[0] == '[' {
		var raws []rawBeadsIssue
		if err := json.Unmarshal(trimmed, &raws); err != nil {
			return nil, err
		}
		return raws, nil
	}
	if trimmed[0] == '{' {
		var env struct {
			Issues []rawBeadsIssue `json:"issues"`
		}
		if err := json.Unmarshal(trimmed, &env); err == nil && env.Issues != nil {
			return env.Issues, nil
		}
		var single rawBeadsIssue
		if err := json.Unmarshal(trimmed, &single); err != nil {
			return nil, err
		}
		if single.ID == "" {
			return nil, nil
		}
		return []rawBeadsIssue{single}, nil
	}
	return nil, fmt.Errorf("unexpected JSON payload")
}

func parseSingleOrSliceIssues(data []byte) ([]Task, error) {
	raws, err := parseSingleOrSliceRawIssues(data)
	if err != nil {
		return nil, err
	}
	if raws == nil {
		return nil, nil
	}
	out := make([]Task, 0, len(raws))
	for _, r := range raws {
		out = append(out, r.toTask())
	}
	return out, nil
}

func filterTasks(tasks []Task, q ListQuery) []Task {
	includeClosed := q.includesClosed()
	out := make([]Task, 0, len(tasks))
	for _, t := range tasks {
		if !includeClosed && t.Status == StatusClosed {
			continue
		}
		if len(q.IDs) > 0 && !slices.Contains(q.IDs, t.ID) {
			continue
		}
		if len(q.Statuses) > 0 && !slices.Contains(q.Statuses, t.Status) {
			continue
		}
		if !hasAllLabels(t.Labels, q.Labels) {
			continue
		}
		if !matchesMetadata(t.Metadata, q.Metadata) {
			continue
		}
		out = append(out, t)
		if q.Limit > 0 && len(out) >= q.Limit {
			break
		}
	}
	return out
}

func hasAllLabels(have, want []string) bool {
	if len(want) == 0 {
		return true
	}
	for _, w := range want {
		w = strings.TrimSpace(w)
		if w == "" {
			continue
		}
		if !slices.Contains(have, w) {
			return false
		}
	}
	return true
}

func matchesMetadata(have, want map[string]string) bool {
	if len(want) == 0 {
		return true
	}
	for k, v := range want {
		if have == nil || have[k] != v {
			return false
		}
	}
	return true
}

func formatPriority(p int) string {
	return strconv.Itoa(p)
}
