package taskstore

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestParseFlexibleTime(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  *time.Time
	}{
		{
			name:  "rfc3339_nano_with_offset",
			input: "2026-05-01T14:34:56.123456789+02:00",
			want:  ptrTime(time.Date(2026, 5, 1, 12, 34, 56, 123456789, time.UTC)),
		},
		{
			name:  "rfc3339_utc",
			input: "2026-05-01T12:34:56Z",
			want:  ptrTime(time.Date(2026, 5, 1, 12, 34, 56, 0, time.UTC)),
		},
		{
			name:  "rfc3339_negative_offset_with_whitespace",
			input: "  \t2026-05-01T07:34:56-05:00\n ",
			want:  ptrTime(time.Date(2026, 5, 1, 12, 34, 56, 0, time.UTC)),
		},
		{
			name:  "space_separated_datetime",
			input: "2026-05-01 12:34:56",
			want:  ptrTime(time.Date(2026, 5, 1, 12, 34, 56, 0, time.UTC)),
		},
		{
			name:  "iso_datetime_without_zone",
			input: " 2026-05-01T12:34:56 ",
			want:  ptrTime(time.Date(2026, 5, 1, 12, 34, 56, 0, time.UTC)),
		},
		{
			name:  "date_only",
			input: "2026-05-01",
			want:  ptrTime(time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)),
		},
		{
			name:  "empty",
			input: "",
			want:  nil,
		},
		{
			name:  "whitespace_only",
			input: "   \t\n ",
			want:  nil,
		},
		{
			name:  "invalid_format",
			input: "05/01/2026",
			want:  nil,
		},
		{
			name:  "garbage",
			input: "not-a-timestamp",
			want:  nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := parseFlexibleTime(tc.input)
			if tc.want == nil {
				if got != nil {
					t.Fatalf("parseFlexibleTime(%q) = %v, want nil", tc.input, got)
				}
				return
			}
			if got == nil {
				t.Fatalf("parseFlexibleTime(%q) = nil, want %v", tc.input, tc.want)
			}
			if !got.Equal(*tc.want) || got.Location() != time.UTC {
				t.Fatalf("parseFlexibleTime(%q) = %v (%v), want %v (UTC)", tc.input, got, got.Location(), tc.want)
			}
		})
	}
}

func ptrTime(t time.Time) *time.Time { return &t }

func TestNormalizeStatus(t *testing.T) {
	cases := []struct {
		in   string
		want Status
	}{
		{"open", StatusOpen},
		{"  OPEN \t", StatusOpen},
		{"ready", StatusOpen},
		{"Ready", StatusOpen},
		{"in_progress", StatusInProgress},
		{"in-progress", StatusInProgress},
		{" In-Progress ", StatusInProgress},
		{"blocked", StatusBlocked},
		{"BLOCKED", StatusBlocked},
		{"deferred", StatusDeferred},
		{" Deferred ", StatusDeferred},
		{"closed", StatusClosed},
		{"CLOSED", StatusClosed},
		{"needs-human", StatusNeedsHuman},
		{"needs_human", StatusNeedsHuman},
		{" NEEDS_HUMAN ", StatusNeedsHuman},
		{" Custom_State ", Status("custom_state")},
		{"", Status("")},
	}

	for _, tc := range cases {
		if got := normalizeStatus(tc.in); got != tc.want {
			t.Errorf("normalizeStatus(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestValidateStatusInput(t *testing.T) {
	cases := []struct {
		name    string
		status  Status
		wantErr bool
	}{
		// Every normalized Status constant is accepted.
		{"open", StatusOpen, false},
		{"in_progress", StatusInProgress, false},
		{"blocked", StatusBlocked, false},
		{"deferred", StatusDeferred, false},
		{"closed", StatusClosed, false},
		{"needs_human", StatusNeedsHuman, false},
		// Well-formed custom statuses stay accepted (bd status.custom, br verbatim).
		{"custom_status", Status("review"), false},
		{"custom_status_with_digits", Status("needs_human_2"), false},
		{"exactly_max_length", Status(strings.Repeat("a", maxStatusInputLen)), false},

		{"empty", Status(""), true},
		{"spaces_only", Status("   "), true},
		{"tab_only", Status("\t"), true},
		{"inner_space", Status("in progress"), true},
		{"leading_space", Status(" open"), true},
		{"trailing_newline", Status("open\n"), true},
		{"control_character", Status("open\x00"), true},
		{"leading_dash_flag", Status("--force"), true},
		{"single_dash", Status("-"), true},
		{"over_max_length", Status(strings.Repeat("a", maxStatusInputLen+1)), true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateStatusInput(tc.status)
			if tc.wantErr {
				if !errors.Is(err, ErrInvalidConfig) {
					t.Fatalf("validateStatusInput(%q) = %v, want ErrInvalidConfig", tc.status, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("validateStatusInput(%q) = %v, want nil", tc.status, err)
			}
		})
	}
}

func TestNormalizeLabels(t *testing.T) {
	if got := normalizeLabels(nil); got != nil {
		t.Fatalf("normalizeLabels(nil) = %v, want nil", got)
	}
	if got := normalizeLabels([]string{}); got != nil {
		t.Fatalf("normalizeLabels([]) = %v, want nil", got)
	}

	got := normalizeLabels([]string{"  backend ", "ops", "", "   ", "backend", "\tops\n", "ci"})
	want := []string{"backend", "ops", "ci"}
	if !slices.Equal(got, want) {
		t.Fatalf("normalizeLabels = %v, want %v", got, want)
	}

	blankOnly := normalizeLabels([]string{"", "   ", "\t"})
	if len(blankOnly) != 0 {
		t.Fatalf("normalizeLabels(blankOnly) = %v, want empty", blankOnly)
	}
}

func TestParseSingleOrSliceIssues(t *testing.T) {
	t.Run("empty_and_null", func(t *testing.T) {
		for _, raw := range []string{"", " \t\n ", "null", "  null\n"} {
			tasks, err := parseSingleOrSliceIssues([]byte(raw))
			if err != nil {
				t.Fatalf("input %q: unexpected error %v", raw, err)
			}
			if tasks != nil {
				t.Fatalf("input %q: got %+v, want nil", raw, tasks)
			}
		}
	})

	t.Run("array_and_empty_array", func(t *testing.T) {
		tasks, err := parseSingleOrSliceIssues([]byte(`[{"id":"t-1","title":"One","status":"open"},{"id":"t-2","title":"Two","status":"closed"}]`))
		if err != nil || len(tasks) != 2 || tasks[0].ID != "t-1" || tasks[1].ID != "t-2" {
			t.Fatalf("array parse = %+v, %v", tasks, err)
		}

		empty, err := parseSingleOrSliceIssues([]byte(`[]`))
		if err != nil || len(empty) != 0 {
			t.Fatalf("empty array parse = %+v, %v", empty, err)
		}
	})

	t.Run("issues_envelope", func(t *testing.T) {
		tasks, err := parseSingleOrSliceIssues([]byte(`{"issues":[{"id":"e-1","title":"Env","status":"ready"}]}`))
		if err != nil || len(tasks) != 1 || tasks[0].ID != "e-1" || tasks[0].Status != StatusOpen {
			t.Fatalf("envelope parse = %+v, %v", tasks, err)
		}

		emptyEnv, err := parseSingleOrSliceIssues([]byte(`{"issues":[]}`))
		if err != nil || len(emptyEnv) != 0 {
			t.Fatalf("empty envelope parse = %+v, %v", emptyEnv, err)
		}
	})

	t.Run("single_object_and_empty_id", func(t *testing.T) {
		tasks, err := parseSingleOrSliceIssues([]byte(`{"id":"s-1","title":"Single","status":"in-progress"}`))
		if err != nil || len(tasks) != 1 || tasks[0].ID != "s-1" || tasks[0].Status != StatusInProgress {
			t.Fatalf("single parse = %+v, %v", tasks, err)
		}

		emptyID, err := parseSingleOrSliceIssues([]byte(`{"title":"Missing ID"}`))
		if err != nil || emptyID != nil {
			t.Fatalf("empty ID object = %+v, %v; want nil, nil", emptyID, err)
		}

		emptyObj, err := parseSingleOrSliceIssues([]byte(`{}`))
		if err != nil || emptyObj != nil {
			t.Fatalf("empty object = %+v, %v; want nil, nil", emptyObj, err)
		}
	})

	t.Run("malformed_payloads", func(t *testing.T) {
		for _, raw := range []string{`[invalid`, `{invalid`, `"just-a-string"`, `42`, `true`} {
			if _, err := parseSingleOrSliceIssues([]byte(raw)); err == nil {
				t.Fatalf("input %q: expected error, got nil", raw)
			}
		}
	})
}

func TestFilterTasks(t *testing.T) {
	all := []Task{
		{
			ID:       "t-1",
			Status:   StatusOpen,
			Labels:   []string{"backend", "p1"},
			Metadata: map[string]string{"env": "prod", "team": "core"},
		},
		{
			ID:       "t-2",
			Status:   StatusInProgress,
			Labels:   []string{"backend"},
			Metadata: map[string]string{"env": "staging", "team": "core"},
		},
		{
			ID:       "t-3",
			Status:   StatusBlocked,
			Labels:   []string{"frontend", "p1"},
			Metadata: nil,
		},
		{
			ID:       "t-4",
			Status:   StatusClosed,
			Labels:   []string{"backend", "p1"},
			Metadata: map[string]string{"env": "prod", "team": "core"},
		},
	}

	t.Run("default_excludes_closed", func(t *testing.T) {
		got := filterTasks(all, ListQuery{})
		if len(got) != 3 {
			t.Fatalf("got %d tasks, want 3: %+v", len(got), got)
		}
		for _, task := range got {
			if task.Status == StatusClosed {
				t.Fatalf("unexpected closed task %+v", task)
			}
		}
	})

	t.Run("include_closed_returns_all", func(t *testing.T) {
		got := filterTasks(all, ListQuery{IncludeClosed: true})
		if len(got) != 4 {
			t.Fatalf("got %d tasks, want 4", len(got))
		}
	})

	t.Run("statuses_closed_implies_include_closed", func(t *testing.T) {
		got := filterTasks(all, ListQuery{Statuses: []Status{StatusClosed}})
		if len(got) != 1 || got[0].ID != "t-4" {
			t.Fatalf("got %+v, want [t-4]", got)
		}
	})

	t.Run("statuses_multiple", func(t *testing.T) {
		got := filterTasks(all, ListQuery{Statuses: []Status{StatusOpen, StatusBlocked}})
		if len(got) != 2 || got[0].ID != "t-1" || got[1].ID != "t-3" {
			t.Fatalf("got %+v, want [t-1, t-3]", got)
		}
	})

	t.Run("ids_filter", func(t *testing.T) {
		got := filterTasks(all, ListQuery{IDs: []string{"t-2", "t-4"}, IncludeClosed: true})
		if len(got) != 2 || got[0].ID != "t-2" || got[1].ID != "t-4" {
			t.Fatalf("got %+v, want [t-2, t-4]", got)
		}
	})

	t.Run("labels_and_semantics_with_blank_entries", func(t *testing.T) {
		got := filterTasks(all, ListQuery{Labels: []string{" backend ", "", "p1"}})
		if len(got) != 1 || got[0].ID != "t-1" {
			t.Fatalf("got %+v, want [t-1]", got)
		}
	})

	t.Run("metadata_and_semantics_and_nil_map", func(t *testing.T) {
		got := filterTasks(all, ListQuery{Metadata: map[string]string{"team": "core", "env": "prod"}, IncludeClosed: true})
		if len(got) != 2 || got[0].ID != "t-1" || got[1].ID != "t-4" {
			t.Fatalf("got %+v, want [t-1, t-4]", got)
		}

		none := filterTasks(all, ListQuery{IDs: []string{"t-3"}, Metadata: map[string]string{"env": "prod"}})
		if len(none) != 0 {
			t.Fatalf("nil metadata matched query: %+v", none)
		}
	})

	t.Run("limit_caps_results", func(t *testing.T) {
		got := filterTasks(all, ListQuery{IncludeClosed: true, Limit: 2})
		if len(got) != 2 || got[0].ID != "t-1" || got[1].ID != "t-2" {
			t.Fatalf("got %+v, want first 2 tasks", got)
		}
	})
}

func TestRawBeadsIssueToTask(t *testing.T) {
	t.Run("full_fields_and_blocked_by_precedence", func(t *testing.T) {
		raw := rawBeadsIssue{
			ID:                 "bd-10",
			Title:              "Ship tests",
			Description:        "Unit and contract coverage",
			Design:             "Keep parsers pure and table-driven",
			Notes:              "Checked on br 0.7.6 and bd 1.3.4",
			AcceptanceCriteria: "- [x] All fields decoded",
			Status:             "in-progress",
			IssueType:          "task",
			Priority:           1,
			Assignee:           "worker-a",
			Owner:              "lead-a",
			Labels:             []string{" go ", "go", "ci"},
			Metadata:           map[string]string{"lane": "qa"},
			Revision:           "rev-3",
			CloseReason:        "merged",
			CreatedAt:          "2026-05-01T10:00:00Z",
			UpdatedAt:          "2026-05-01 11:00:00",
			ClosedAt:           "2026-05-01T12:00:00",
			DeferUntil:         "2026-05-02",
			BlockedBy: []rawBeadsDep{
				{ID: "bd-1", Title: "Blocker 1", Type: "blocks"},
				{DependsOnID: "bd-2", Title: "Blocker 2", DepType: "parent"},
				{Title: "Ignored empty ID"},
			},
			Deps: []rawBeadsDep{
				{DependsOnID: "bd-ignored", DepType: "blocks"},
			},
			Comments: []rawBeadsComment{
				{ID: json.RawMessage(`1`), Author: "alice", Text: "first comment", CreatedAt: "2026-05-01T11:30:00Z"},
			},
		}

		got := raw.toTask()
		if got.ID != "bd-10" || got.Title != "Ship tests" || got.Description != "Unit and contract coverage" {
			t.Fatalf("unexpected basic fields: %+v", got)
		}
		if got.Design != raw.Design || got.Notes != raw.Notes || got.AcceptanceCriteria != raw.AcceptanceCriteria {
			t.Fatalf("unexpected text fields: design=%q notes=%q ac=%q", got.Design, got.Notes, got.AcceptanceCriteria)
		}
		if len(got.Comments) != 1 || got.Comments[0].ID != "1" || got.Comments[0].IssueID != "bd-10" || got.Comments[0].Author != "alice" || got.Comments[0].Body != "first comment" {
			t.Fatalf("unexpected comments: %+v", got.Comments)
		}
		if got.Status != StatusInProgress || got.State != "in-progress" || got.Type != "task" || got.Priority != 1 {
			t.Fatalf("unexpected status/type/priority: %+v", got)
		}
		if got.Assignee != "worker-a" || got.Owner != "lead-a" || got.Revision != "rev-3" || got.CloseReason != "merged" {
			t.Fatalf("unexpected ownership/revision fields: %+v", got)
		}
		if !slices.Equal(got.Labels, []string{"go", "ci"}) {
			t.Fatalf("Labels = %v, want [go ci]", got.Labels)
		}
		if got.Metadata["lane"] != "qa" {
			t.Fatalf("Metadata = %v, want lane=qa", got.Metadata)
		}
		if got.CreatedAt == nil || got.UpdatedAt == nil || got.ClosedAt == nil || got.DeferUntil == nil {
			t.Fatalf("expected all 4 timestamps parsed: %+v", got)
		}
		if len(got.BlockedBy) != 2 {
			t.Fatalf("BlockedBy = %+v, want 2 entries", got.BlockedBy)
		}
		if got.BlockedBy[0] != (DependencyRef{ID: "bd-1", Title: "Blocker 1", Type: "blocks"}) {
			t.Fatalf("BlockedBy[0] = %+v", got.BlockedBy[0])
		}
		if got.BlockedBy[1] != (DependencyRef{ID: "bd-2", Title: "Blocker 2", Type: "parent"}) {
			t.Fatalf("BlockedBy[1] = %+v", got.BlockedBy[1])
		}
	})

	t.Run("deps_fallback_when_blocked_by_empty", func(t *testing.T) {
		raw := rawBeadsIssue{
			ID:     "bd-11",
			Status: "ready",
			Deps: []rawBeadsDep{
				{DependsOnID: "bd-3", Title: "Dep 3", DepType: "blocks"},
				{ID: "bd-4", Type: "related"},
			},
		}

		got := raw.toTask()
		if got.Status != StatusOpen {
			t.Fatalf("Status = %q, want %q", got.Status, StatusOpen)
		}
		if len(got.BlockedBy) != 2 || got.BlockedBy[0].ID != "bd-3" || got.BlockedBy[0].Type != "blocks" || got.BlockedBy[1].ID != "bd-4" || got.BlockedBy[1].Type != "related" {
			t.Fatalf("BlockedBy from Deps fallback = %+v", got.BlockedBy)
		}
	})
}

func TestRawBeadsCommentToComment(t *testing.T) {
	t.Run("numeric_id_text_and_default_issue_id", func(t *testing.T) {
		var raw rawBeadsComment
		if err := json.Unmarshal([]byte(`{"id":42,"author":"alice","text":"from text","body":"ignored body","created_at":"2026-05-01T12:00:00Z"}`), &raw); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		got := raw.toComment("t-default")
		if got.ID != "42" || got.IssueID != "t-default" || got.Author != "alice" || got.Body != "from text" {
			t.Fatalf("unexpected comment: %+v", got)
		}
		if got.CreatedAt == nil || !got.CreatedAt.Equal(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)) {
			t.Fatalf("unexpected CreatedAt: %v", got.CreatedAt)
		}
	})

	t.Run("string_id_body_fallback_and_explicit_issue_id", func(t *testing.T) {
		var raw rawBeadsComment
		if err := json.Unmarshal([]byte(`{"id":"cmt-9","issue_id":"t-explicit","author":"bob","body":"from body"}`), &raw); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		got := raw.toComment("t-default")
		if got.ID != "cmt-9" || got.IssueID != "t-explicit" || got.Author != "bob" || got.Body != "from body" {
			t.Fatalf("unexpected comment: %+v", got)
		}
		if got.CreatedAt != nil {
			t.Fatalf("expected nil CreatedAt, got %v", got.CreatedAt)
		}
	})
}

func TestParseJSONLIssues(t *testing.T) {
	t.Run("full_fields_non_issue_skip_large_line_and_dep_titles", func(t *testing.T) {
		hugeDesign := strings.Repeat("d", 130*1024)
		lines := []string{
			`{"_type":"config","id":42,"metadata":"scalar","priority":"high","key":"prefix","value":"bd"}`,
			``,
			`{"_type":"issue","id":"bd-1","title":"Closed Blocker","status":"closed","design":"arch","notes":"done note","acceptance_criteria":"- [x] ok"}`,
			fmt.Sprintf(`{"_type":"issue","id":"bd-2","title":"Child","status":"open","design":%q,"notes":"working","acceptance_criteria":"- [ ] ship","dependencies":[{"issue_id":"bd-2","depends_on_id":"bd-1","type":"blocks"}],"comments":[{"id":"c-1","issue_id":"bd-2","author":"alice","text":"looks good","created_at":"2026-05-01T12:00:00Z"}]}`, hugeDesign),
		}
		// Omit trailing newline to verify io.EOF handling on the final line.
		tasks, err := parseJSONLIssues([]byte(strings.Join(lines, "\n")))
		if err != nil {
			t.Fatalf("parseJSONLIssues: %v", err)
		}
		if len(tasks) != 2 {
			t.Fatalf("got %d tasks, want 2: %+v", len(tasks), tasks)
		}
		if tasks[0].ID != "bd-1" || tasks[0].Design != "arch" || tasks[0].Notes != "done note" || tasks[0].AcceptanceCriteria != "- [x] ok" {
			t.Fatalf("unexpected tasks[0]: %+v", tasks[0])
		}
		child := tasks[1]
		if child.ID != "bd-2" || len(child.Design) != len(hugeDesign) || child.Notes != "working" || child.AcceptanceCriteria != "- [ ] ship" {
			t.Fatalf("unexpected child text fields: id=%q designLen=%d notes=%q ac=%q", child.ID, len(child.Design), child.Notes, child.AcceptanceCriteria)
		}
		wantDeps := []DependencyRef{{ID: "bd-1", Title: "Closed Blocker", Type: "blocks"}}
		if !slices.Equal(child.BlockedBy, wantDeps) {
			t.Fatalf("child.BlockedBy = %+v, want %+v", child.BlockedBy, wantDeps)
		}
		if len(child.Comments) != 1 || child.Comments[0].ID != "c-1" || child.Comments[0].Author != "alice" || child.Comments[0].Body != "looks good" {
			t.Fatalf("child.Comments = %+v", child.Comments)
		}
	})

	t.Run("empty_and_malformed", func(t *testing.T) {
		tasks, err := parseJSONLIssues([]byte("  \n\t\n"))
		if err != nil || len(tasks) != 0 {
			t.Fatalf("empty JSONL = (%+v, %v), want empty, nil", tasks, err)
		}
		if _, err := parseJSONLIssues([]byte("{bad-json\n")); err == nil {
			t.Fatal("expected error for malformed JSONL")
		}
	})
}
