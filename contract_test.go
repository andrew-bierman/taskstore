package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

type contractCLIComment struct {
	ID        int    `json:"id"`
	IssueID   string `json:"issue_id"`
	Author    string `json:"author"`
	Text      string `json:"text"`
	CreatedAt string `json:"created_at"`
}

type contractCLITask struct {
	ID          string               `json:"id"`
	Title       string               `json:"title"`
	Description string               `json:"description"`
	Status      string               `json:"status"`
	IssueType   string               `json:"issue_type"`
	Priority    int                  `json:"priority"`
	Assignee    string               `json:"assignee"`
	Labels      []string             `json:"labels"`
	Metadata    map[string]string    `json:"metadata"`
	Deps        []string             `json:"deps"`
	CloseReason string               `json:"close_reason"`
	DeferUntil  string               `json:"defer_until"`
	CreatedAt   string               `json:"created_at"`
	UpdatedAt   string               `json:"updated_at"`
	Comments    []contractCLIComment `json:"comments"`
}

type contractCLIState struct {
	NextID        int                         `json:"next_id"`
	NextCommentID int                         `json:"next_comment_id"`
	Tasks         map[string]*contractCLITask `json:"tasks"`
}

func loadContractCLIState(path string) (*contractCLIState, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return &contractCLIState{Tasks: map[string]*contractCLITask{}}, nil
	}
	if err != nil {
		return nil, err
	}
	var st contractCLIState
	if err := json.Unmarshal(data, &st); err != nil {
		return nil, err
	}
	if st.Tasks == nil {
		st.Tasks = map[string]*contractCLITask{}
	}
	return &st, nil
}

func saveContractCLIState(path string, st *contractCLIState) error {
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

func contractTaskBlocked(st *contractCLIState, t *contractCLITask) bool {
	for _, depID := range t.Deps {
		dep, ok := st.Tasks[depID]
		if ok && dep.Status != string(StatusClosed) {
			return true
		}
	}
	return false
}

func contractSortedIDs(st *contractCLIState) []string {
	ids := make([]string, 0, len(st.Tasks))
	for id := range st.Tasks {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func contractToRawBeadsIssue(st *contractCLIState, t *contractCLITask, includeComments bool) rawBeadsIssue {
	var blocked []rawBeadsDep
	for _, depID := range t.Deps {
		title := ""
		if dep, ok := st.Tasks[depID]; ok {
			title = dep.Title
		}
		blocked = append(blocked, rawBeadsDep{
			ID:          depID,
			DependsOnID: depID,
			Title:       title,
			Type:        "blocks",
			DepType:     "blocks",
		})
	}
	var comments []rawBeadsComment
	if includeComments && len(t.Comments) > 0 {
		comments = make([]rawBeadsComment, 0, len(t.Comments))
		for _, c := range t.Comments {
			comments = append(comments, rawBeadsComment{
				ID:        json.RawMessage(strconv.Itoa(c.ID)),
				IssueID:   c.IssueID,
				Author:    c.Author,
				Text:      c.Text,
				CreatedAt: c.CreatedAt,
			})
		}
	}
	return rawBeadsIssue{
		ID:          t.ID,
		Title:       t.Title,
		Description: t.Description,
		Status:      t.Status,
		IssueType:   t.IssueType,
		Priority:    t.Priority,
		Assignee:    t.Assignee,
		Labels:      t.Labels,
		Metadata:    t.Metadata,
		CloseReason: t.CloseReason,
		DeferUntil:  t.DeferUntil,
		CreatedAt:   t.CreatedAt,
		UpdatedAt:   t.UpdatedAt,
		BlockedBy:   blocked,
		Comments:    comments,
	}
}

func stripBeadsGlobalFlags(args []string) ([]string, string) {
	out := make([]string, 0, len(args))
	actor := ""
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--json", "--readonly":
			continue
		case "--actor":
			if i+1 < len(args) {
				actor = args[i+1]
				i++
			}
		case "--lock-timeout":
			if i+1 < len(args) {
				i++
			}
		default:
			out = append(out, args[i])
		}
	}
	return out, actor
}

func runContractFakeCLI(mode string, args []string) int {
	statePath := os.Getenv("TASKSTORE_CONTRACT_STATE")
	if statePath == "" {
		fmt.Fprintln(os.Stderr, "TASKSTORE_CONTRACT_STATE not set")
		return 2
	}
	if len(args) == 0 {
		return 1
	}

	switch mode {
	case "br", "bd":
		if args[0] == "--version" {
			fmt.Fprintln(os.Stdout, mode+" 1.0.0")
			return 0
		}
		return runContractFakeBeads(mode, statePath, args)
	case "tk":
		if args[0] == "help" {
			fmt.Fprintln(os.Stdout, "tk help")
			return 0
		}
		return runContractFakeTK(statePath, args)
	default:
		fmt.Fprintf(os.Stderr, "unknown contract fake CLI mode %q\n", mode)
		return 2
	}
}

func runContractFakeBeads(mode, statePath string, rawArgs []string) int {
	args, actor := stripBeadsGlobalFlags(rawArgs)
	if len(args) == 0 {
		return 1
	}

	unlock, err := lockTestStateFile(statePath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer unlock()

	st, err := loadContractCLIState(statePath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	now := time.Now().UTC().Format(time.RFC3339)

	save := func() int {
		if err := saveContractCLIState(statePath, st); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		return 0
	}

	switch args[0] {
	case "list":
		includeAll := slices.Contains(args[1:], "--all")
		out := make([]rawBeadsIssue, 0, len(st.Tasks))
		for _, id := range contractSortedIDs(st) {
			t := st.Tasks[id]
			if !includeAll && t.Status == string(StatusClosed) {
				continue
			}
			raw := contractToRawBeadsIssue(st, t, false)
			if mode == "br" {
				// Match real br list --json, which reports dependency_count
				// without embedding the dependencies array.
				raw.DependencyCount = len(t.Deps)
				raw.BlockedBy = nil
				raw.Deps = nil
			}
			out = append(out, raw)
		}
		if mode == "br" {
			return writeHelperJSON(map[string]any{"issues": out})
		}
		return writeHelperJSON(out)

	case "export":
		for _, id := range contractSortedIDs(st) {
			raw := contractToRawBeadsIssue(st, st.Tasks[id], true)
			raw.RecordType = "issue"
			line, err := json.Marshal(raw)
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				return 1
			}
			fmt.Fprintln(os.Stdout, string(line))
		}
		return 0

	case "ready":
		out := make([]rawBeadsIssue, 0, len(st.Tasks))
		for _, id := range contractSortedIDs(st) {
			t := st.Tasks[id]
			if t.Status != string(StatusOpen) || contractTaskBlocked(st, t) {
				continue
			}
			out = append(out, contractToRawBeadsIssue(st, t, false))
		}
		return writeHelperJSON(out)

	case "show":
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, "missing issue id")
			return 1
		}
		shown := make([]rawBeadsIssue, 0, len(args)-1)
		for _, id := range args[1:] {
			t, ok := st.Tasks[id]
			if !ok {
				fmt.Fprintf(os.Stderr, "issue %s not found\n", id)
				return 1
			}
			shown = append(shown, contractToRawBeadsIssue(st, t, true))
		}
		if len(shown) == 1 {
			return writeHelperJSON(shown[0])
		}
		return writeHelperJSON(shown)

	case "create":
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, "missing title")
			return 1
		}
		st.NextID++
		id := fmt.Sprintf("%s-%d", mode, st.NextID)
		task := &contractCLITask{
			ID:        id,
			Title:     args[1],
			Status:    string(StatusOpen),
			Metadata:  map[string]string{},
			CreatedAt: now,
			UpdatedAt: now,
		}
		for i := 2; i < len(args); i++ {
			switch args[i] {
			case "-d":
				if i+1 < len(args) {
					task.Description = args[i+1]
					i++
				}
			case "-t":
				if i+1 < len(args) {
					task.IssueType = args[i+1]
					i++
				}
			case "-p":
				if i+1 < len(args) {
					task.Priority, _ = strconv.Atoi(args[i+1])
					i++
				}
			case "-a":
				if i+1 < len(args) {
					task.Assignee = args[i+1]
					i++
				}
			case "-l":
				if i+1 < len(args) {
					task.Labels = normalizeLabels(strings.Split(args[i+1], ","))
					i++
				}
			case "--metadata":
				if i+1 < len(args) {
					var m map[string]string
					if err := json.Unmarshal([]byte(args[i+1]), &m); err != nil {
						fmt.Fprintln(os.Stderr, err)
						return 1
					}
					task.Metadata = m
					i++
				}
			}
		}
		st.Tasks[id] = task
		if code := save(); code != 0 {
			return code
		}
		return writeHelperJSON(contractToRawBeadsIssue(st, task, false))

	case "update":
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, "missing issue id")
			return 1
		}
		t, ok := st.Tasks[args[1]]
		if !ok {
			fmt.Fprintf(os.Stderr, "issue %s not found\n", args[1])
			return 1
		}
		for i := 2; i < len(args); i++ {
			switch args[i] {
			case "--claim":
				if t.Status == string(StatusClosed) ||
					(t.Assignee != "" && t.Assignee != actor) ||
					(t.Status == string(StatusInProgress) && t.Assignee != actor) {
					fmt.Fprintf(os.Stderr, "already claimed by %s\n", t.Assignee)
					if mode == "bd" {
						return 13
					}
					return 1
				}
				t.Status = string(StatusInProgress)
				t.Assignee = actor
			case "--title":
				if i+1 < len(args) {
					t.Title = args[i+1]
					i++
				}
			case "-d":
				if i+1 < len(args) {
					t.Description = args[i+1]
					i++
				}
			case "-s", "--status":
				if i+1 < len(args) {
					t.Status = args[i+1]
					i++
				}
			case "-p":
				if i+1 < len(args) {
					t.Priority, _ = strconv.Atoi(args[i+1])
					i++
				}
			case "-a", "--assignee":
				if i+1 < len(args) {
					t.Assignee = args[i+1]
					i++
				}
			case "--defer":
				if i+1 < len(args) {
					t.DeferUntil = args[i+1]
					i++
				}
			case "--set-metadata":
				if i+1 < len(args) {
					k, v, hasEq := strings.Cut(args[i+1], "=")
					if !hasEq || strings.TrimSpace(k) == "" {
						fmt.Fprintln(os.Stderr, "invalid metadata")
						return 1
					}
					if t.Metadata == nil {
						t.Metadata = map[string]string{}
					}
					t.Metadata[k] = v
					i++
				}
			case "--force":
				// accepted no-op
			}
		}
		t.UpdatedAt = now
		if code := save(); code != 0 {
			return code
		}
		return writeHelperJSON(contractToRawBeadsIssue(st, t, false))

	case "close":
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, "missing issue id")
			return 1
		}
		t, ok := st.Tasks[args[1]]
		if !ok {
			fmt.Fprintf(os.Stderr, "issue %s not found\n", args[1])
			return 1
		}
		for i := 2; i < len(args); i++ {
			if args[i] == "--reason" && i+1 < len(args) {
				t.CloseReason = args[i+1]
				i++
			}
		}
		t.Status = string(StatusClosed)
		t.UpdatedAt = now
		if code := save(); code != 0 {
			return code
		}
		return writeHelperJSON(contractToRawBeadsIssue(st, t, false))

	case "dep":
		if len(args) < 3 {
			return 1
		}
		sub, id := args[1], args[2]
		t, ok := st.Tasks[id]
		if !ok {
			fmt.Fprintf(os.Stderr, "issue %s not found\n", id)
			return 1
		}
		switch sub {
		case "add":
			if len(args) < 4 {
				return 1
			}
			depID := args[3]
			if !slices.Contains(t.Deps, depID) {
				t.Deps = append(t.Deps, depID)
			}
			if code := save(); code != 0 {
				return code
			}
			return writeHelperJSON(map[string]any{"ok": true})
		case "remove":
			if len(args) < 4 {
				return 1
			}
			depID := args[3]
			t.Deps = slices.DeleteFunc(t.Deps, func(s string) bool { return s == depID })
			if code := save(); code != 0 {
				return code
			}
			return writeHelperJSON(map[string]any{"ok": true})
		case "list":
			deps := make([]rawBeadsDep, 0, len(t.Deps))
			for _, d := range t.Deps {
				title := ""
				if depTask, ok := st.Tasks[d]; ok {
					title = depTask.Title
				}
				deps = append(deps, rawBeadsDep{DependsOnID: d, Title: title, DepType: "blocks"})
			}
			return writeHelperJSON(deps)
		}

	case "label":
		if len(args) < 4 {
			return 1
		}
		sub, id, label := args[1], args[2], args[3]
		t, ok := st.Tasks[id]
		if !ok {
			fmt.Fprintf(os.Stderr, "issue %s not found\n", id)
			return 1
		}
		switch sub {
		case "add":
			if !slices.Contains(t.Labels, label) {
				t.Labels = append(t.Labels, label)
			}
		case "remove":
			t.Labels = slices.DeleteFunc(t.Labels, func(s string) bool { return s == label })
		}
		if code := save(); code != 0 {
			return code
		}
		return writeHelperJSON(map[string]any{"ok": true})

	case "comments":
		if len(args) < 2 {
			return 1
		}
		if args[1] == "add" {
			if len(args) < 4 {
				return 1
			}
			id, body := args[2], args[3]
			t, ok := st.Tasks[id]
			if !ok {
				fmt.Fprintf(os.Stderr, "issue %s not found\n", id)
				return 1
			}
			st.NextCommentID++
			t.Comments = append(t.Comments, contractCLIComment{
				ID:        st.NextCommentID,
				IssueID:   id,
				Author:    actor,
				Text:      body,
				CreatedAt: now,
			})
			if code := save(); code != 0 {
				return code
			}
			return writeHelperJSON(map[string]any{"ok": true})
		}
		id := args[1]
		if args[1] == "list" && len(args) >= 3 {
			id = args[2]
		}
		t, ok := st.Tasks[id]
		if !ok {
			fmt.Fprintf(os.Stderr, "issue %s not found\n", id)
			return 1
		}
		if len(t.Comments) == 0 {
			return writeHelperJSON([]contractCLIComment{})
		}
		return writeHelperJSON(t.Comments)
	}

	fmt.Fprintf(os.Stderr, "unsupported fake %s subcommand: %v\n", mode, args)
	return 1
}

func runContractFakeTK(statePath string, args []string) int {
	unlock, err := lockTestStateFile(statePath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer unlock()

	st, err := loadContractCLIState(statePath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	now := time.Now().UTC().Format(time.RFC3339)

	save := func() int {
		if err := saveContractCLIState(statePath, st); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		// Mirror tickets into .tickets/<id>.md so TK.Revision inspects real ticket files.
		ticketsDir := filepath.Join(filepath.Dir(statePath), ".tickets")
		if err := os.MkdirAll(ticketsDir, 0o700); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		for _, id := range contractSortedIDs(st) {
			t := st.Tasks[id]
			content := fmt.Sprintf("---\nid: %s\nstatus: %s\nupdated: %s\n---\n# %s\n%s\nnotes: %d\ndeps: %d\n",
				t.ID, t.Status, t.UpdatedAt, t.Title, t.Description, len(t.Comments), len(t.Deps))
			if err := os.WriteFile(filepath.Join(ticketsDir, t.ID+".md"), []byte(content), 0o600); err != nil {
				fmt.Fprintln(os.Stderr, err)
				return 1
			}
		}
		return 0
	}

	switch args[0] {
	case "ready":
		for _, id := range contractSortedIDs(st) {
			t := st.Tasks[id]
			if t.Status == string(StatusOpen) && !contractTaskBlocked(st, t) {
				fmt.Fprintf(os.Stdout, "%s [%s] %s\n", t.ID, t.Status, t.Title)
			}
		}
		return 0

	case "blocked":
		for _, id := range contractSortedIDs(st) {
			t := st.Tasks[id]
			if t.Status == string(StatusClosed) {
				continue
			}
			if t.Status != string(StatusOpen) || contractTaskBlocked(st, t) {
				fmt.Fprintf(os.Stdout, "%s [%s] %s\n", t.ID, t.Status, t.Title)
			}
		}
		return 0

	case "closed":
		for _, id := range contractSortedIDs(st) {
			t := st.Tasks[id]
			if t.Status == string(StatusClosed) {
				fmt.Fprintf(os.Stdout, "%s [%s] %s\n", t.ID, t.Status, t.Title)
			}
		}
		return 0

	case "show":
		if len(args) < 2 {
			return 1
		}
		t, ok := st.Tasks[args[1]]
		if !ok {
			fmt.Fprintf(os.Stderr, "ticket %s not found\n", args[1])
			return 1
		}
		fmBytes, err := yaml.Marshal(tkFrontmatter{
			ID:       t.ID,
			Status:   t.Status,
			Deps:     t.Deps,
			Created:  t.CreatedAt,
			Type:     t.IssueType,
			Priority: t.Priority,
			Assignee: t.Assignee,
			Tags:     t.Labels,
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		var b strings.Builder
		b.WriteString("---\n")
		b.WriteString(strings.TrimRight(string(fmBytes), "\n"))
		b.WriteString("\n---\n# ")
		b.WriteString(t.Title)
		b.WriteString("\n")
		if t.Description != "" {
			b.WriteString("\n")
			b.WriteString(t.Description)
			b.WriteString("\n")
		}
		if len(t.Comments) > 0 {
			b.WriteString("\n## Notes\n\n")
			for i, c := range t.Comments {
				if i > 0 {
					b.WriteString("\n\n")
				}
				b.WriteString(c.Text)
			}
			b.WriteString("\n")
		}
		fmt.Fprint(os.Stdout, b.String())
		return 0

	case "create":
		if len(args) < 2 {
			return 1
		}
		st.NextID++
		id := fmt.Sprintf("tk-%d", st.NextID)
		task := &contractCLITask{
			ID:        id,
			Title:     args[1],
			Status:    string(StatusOpen),
			CreatedAt: now,
			UpdatedAt: now,
		}
		for i := 2; i < len(args); i++ {
			switch args[i] {
			case "-d":
				if i+1 < len(args) {
					task.Description = args[i+1]
					i++
				}
			case "-t":
				if i+1 < len(args) {
					task.IssueType = args[i+1]
					i++
				}
			case "-p":
				if i+1 < len(args) {
					task.Priority, _ = strconv.Atoi(args[i+1])
					i++
				}
			case "-a":
				if i+1 < len(args) {
					task.Assignee = args[i+1]
					i++
				}
			case "--tags":
				if i+1 < len(args) {
					task.Labels = normalizeLabels(strings.Split(args[i+1], ","))
					i++
				}
			}
		}
		st.Tasks[id] = task
		if code := save(); code != 0 {
			return code
		}
		fmt.Fprintln(os.Stdout, id)
		return 0

	case "status":
		if len(args) < 3 {
			return 1
		}
		t, ok := st.Tasks[args[1]]
		if !ok {
			fmt.Fprintf(os.Stderr, "ticket %s not found\n", args[1])
			return 1
		}
		t.Status = args[2]
		t.UpdatedAt = now
		return save()

	case "start":
		if len(args) < 2 {
			return 1
		}
		t, ok := st.Tasks[args[1]]
		if !ok {
			fmt.Fprintf(os.Stderr, "ticket %s not found\n", args[1])
			return 1
		}
		t.Status = string(StatusInProgress)
		t.UpdatedAt = now
		return save()

	case "reopen":
		if len(args) < 2 {
			return 1
		}
		t, ok := st.Tasks[args[1]]
		if !ok {
			fmt.Fprintf(os.Stderr, "ticket %s not found\n", args[1])
			return 1
		}
		t.Status = string(StatusOpen)
		t.UpdatedAt = now
		return save()

	case "close":
		if len(args) < 2 {
			return 1
		}
		t, ok := st.Tasks[args[1]]
		if !ok {
			fmt.Fprintf(os.Stderr, "ticket %s not found\n", args[1])
			return 1
		}
		t.Status = string(StatusClosed)
		t.UpdatedAt = now
		return save()

	case "dep":
		if len(args) < 3 {
			return 1
		}
		t, ok := st.Tasks[args[1]]
		if !ok {
			fmt.Fprintf(os.Stderr, "ticket %s not found\n", args[1])
			return 1
		}
		if !slices.Contains(t.Deps, args[2]) {
			t.Deps = append(t.Deps, args[2])
		}
		return save()

	case "undep":
		if len(args) < 3 {
			return 1
		}
		t, ok := st.Tasks[args[1]]
		if !ok {
			fmt.Fprintf(os.Stderr, "ticket %s not found\n", args[1])
			return 1
		}
		t.Deps = slices.DeleteFunc(t.Deps, func(s string) bool { return s == args[2] })
		return save()

	case "add-note":
		if len(args) < 3 {
			return 1
		}
		t, ok := st.Tasks[args[1]]
		if !ok {
			fmt.Fprintf(os.Stderr, "ticket %s not found\n", args[1])
			return 1
		}
		st.NextCommentID++
		t.Comments = append(t.Comments, contractCLIComment{
			ID:        st.NextCommentID,
			IssueID:   t.ID,
			Text:      args[2],
			CreatedAt: now,
		})
		return save()
	}

	fmt.Fprintf(os.Stderr, "unsupported fake tk subcommand: %v\n", args)
	return 1
}

// runTaskStoreContract verifies the full TaskStore contract against any adapter.
func runTaskStoreContract(t *testing.T, newStore func(t *testing.T, actor string) TaskStore) {
	t.Helper()
	ctx := context.Background()

	storeA := newStore(t, "actor-a")
	storeB := newStore(t, "actor-b")

	// 1. Capabilities discovery.
	caps, err := storeA.Capabilities(ctx)
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}

	// 2. CRUD & queries.
	t.Run("crud_and_queries", func(t *testing.T) {
		if _, err := storeA.Create(ctx, CreateInput{Title: ""}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Create empty title: got %v, want ErrInvalidConfig", err)
		}
		if _, err := storeA.Create(ctx, CreateInput{Title: "   \t "}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Create whitespace title: got %v, want ErrInvalidConfig", err)
		}

		t1, err := storeA.Create(ctx, CreateInput{
			Title:  "Alpha task",
			Labels: []string{"alpha", "shared"},
		})
		if err != nil {
			t.Fatalf("Create t1: %v", err)
		}
		if t1.ID == "" || t1.Title != "Alpha task" || t1.Status != StatusOpen {
			t.Fatalf("unexpected created t1: %+v", t1)
		}

		t2, err := storeA.Create(ctx, CreateInput{
			Title:  "Beta task",
			Labels: []string{"beta", "shared"},
		})
		if err != nil {
			t.Fatalf("Create t2: %v", err)
		}

		t3, err := storeA.Create(ctx, CreateInput{
			Title:  "Closed task",
			Labels: []string{"shared"},
		})
		if err != nil {
			t.Fatalf("Create t3: %v", err)
		}
		if err := storeA.Close(ctx, t3.ID, CloseInput{Reason: "done"}); err != nil {
			t.Fatalf("Close t3: %v", err)
		}

		// Get existing & nonexistent.
		got, err := storeA.Get(ctx, t1.ID)
		if err != nil || got.ID != t1.ID || got.Title != t1.Title {
			t.Fatalf("Get(t1) = %+v, %v", got, err)
		}
		if _, err := storeA.Get(ctx, "nonexistent-task-id"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get(nonexistent) err = %v, want ErrNotFound", err)
		}

		// Default List excludes closed.
		openList, err := storeA.List(ctx, ListQuery{})
		if err != nil {
			t.Fatalf("List({}): %v", err)
		}
		if containsTaskID(openList, t3.ID) {
			t.Fatalf("default List unexpectedly included closed task %s: %+v", t3.ID, openList)
		}
		if !containsTaskID(openList, t1.ID) || !containsTaskID(openList, t2.ID) {
			t.Fatalf("default List missing open tasks: %+v", openList)
		}

		// IncludeClosed: true includes closed.
		allList, err := storeA.List(ctx, ListQuery{IncludeClosed: true})
		if err != nil {
			t.Fatalf("List(IncludeClosed): %v", err)
		}
		if !containsTaskID(allList, t3.ID) {
			t.Fatalf("List(IncludeClosed) missing closed task %s: %+v", t3.ID, allList)
		}

		// Statuses: [StatusClosed] includes closed even without IncludeClosed.
		closedOnly, err := storeA.List(ctx, ListQuery{Statuses: []Status{StatusClosed}})
		if err != nil {
			t.Fatalf("List(StatusClosed): %v", err)
		}
		if !containsTaskID(closedOnly, t3.ID) || containsTaskID(closedOnly, t1.ID) {
			t.Fatalf("List(StatusClosed) = %+v, want only closed tasks", closedOnly)
		}

		// IDs, Labels, Limit filters.
		byID, err := storeA.List(ctx, ListQuery{IDs: []string{t2.ID}})
		if err != nil || len(byID) != 1 || byID[0].ID != t2.ID {
			t.Fatalf("List(IDs=[t2]) = %+v, %v", byID, err)
		}
		byLabels, err := storeA.List(ctx, ListQuery{Labels: []string{"alpha", "shared"}})
		if err != nil || len(byLabels) != 1 || byLabels[0].ID != t1.ID {
			t.Fatalf("List(Labels=[alpha,shared]) = %+v, %v", byLabels, err)
		}
		limited, err := storeA.List(ctx, ListQuery{Labels: []string{"shared"}, Limit: 1})
		if err != nil || len(limited) != 1 {
			t.Fatalf("List(Limit=1) = %+v, %v", limited, err)
		}

		// Ready excludes closed and in-progress.
		if _, err := storeA.Claim(ctx, t2.ID); err != nil {
			t.Fatalf("Claim t2: %v", err)
		}
		readyList, err := storeA.Ready(ctx, ListQuery{})
		if err != nil {
			t.Fatalf("Ready({}): %v", err)
		}
		if !containsTaskID(readyList, t1.ID) {
			t.Fatalf("Ready missing open task %s: %+v", t1.ID, readyList)
		}
		if containsTaskID(readyList, t2.ID) {
			t.Fatalf("Ready unexpectedly included in-progress task %s: %+v", t2.ID, readyList)
		}
		if containsTaskID(readyList, t3.ID) {
			t.Fatalf("Ready unexpectedly included closed task %s: %+v", t3.ID, readyList)
		}
		if err := storeA.Release(ctx, t2.ID); err != nil {
			t.Fatalf("Release t2: %v", err)
		}

		// No-op Update returns current task.
		noop, err := storeA.Update(ctx, t1.ID, UpdateInput{})
		if err != nil || noop.ID != t1.ID || noop.Title != t1.Title {
			t.Fatalf("no-op Update = %+v, %v", noop, err)
		}

		// RenameTask capability check.
		renamed := "Alpha renamed"
		if caps.RenameTask {
			updated, err := storeA.Update(ctx, t1.ID, UpdateInput{Title: &renamed})
			if err != nil || updated.Title != renamed {
				t.Fatalf("Update title = %+v, %v", updated, err)
			}
			persisted, err := storeA.Get(ctx, t1.ID)
			if err != nil || persisted.Title != renamed {
				t.Fatalf("Get after rename = %+v, %v", persisted, err)
			}
		} else {
			if _, err := storeA.Update(ctx, t1.ID, UpdateInput{Title: &renamed}); !errors.Is(err, ErrUnsupported) {
				t.Fatalf("Update title without RenameTask cap: got %v, want ErrUnsupported", err)
			}
		}
	})

	// 3. Ownership lifecycle.
	t.Run("ownership_lifecycle", func(t *testing.T) {
		task, err := storeA.Create(ctx, CreateInput{Title: "Ownership task"})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}

		// Heartbeat on non-in-progress task fails with ErrNotOwner.
		if err := storeA.Heartbeat(ctx, task.ID); !errors.Is(err, ErrNotOwner) {
			t.Fatalf("Heartbeat on open task = %v, want ErrNotOwner", err)
		}

		// Claim transitions to in_progress.
		claimed, err := storeA.Claim(ctx, task.ID)
		if err != nil {
			t.Fatalf("Claim by actor-a: %v", err)
		}
		if claimed.Status != StatusInProgress {
			t.Fatalf("claimed.Status = %q, want %q", claimed.Status, StatusInProgress)
		}

		// Second actor Claim fails with ErrLostRace.
		if _, err := storeB.Claim(ctx, task.ID); !errors.Is(err, ErrLostRace) {
			t.Fatalf("second actor Claim err = %v, want ErrLostRace", err)
		}

		// Heartbeat succeeds for owner.
		if err := storeA.Heartbeat(ctx, task.ID); err != nil {
			t.Fatalf("owner Heartbeat: %v", err)
		}

		// When adapter binds claim ownership to an assignee, non-owner Heartbeat/Release fail with ErrNotOwner.
		if claimed.Assignee != "" {
			if err := storeB.Heartbeat(ctx, task.ID); !errors.Is(err, ErrNotOwner) {
				t.Fatalf("non-owner Heartbeat err = %v, want ErrNotOwner", err)
			}
			if err := storeB.Release(ctx, task.ID); !errors.Is(err, ErrNotOwner) {
				t.Fatalf("non-owner Release err = %v, want ErrNotOwner", err)
			}
		}

		// Release returns task to open.
		if err := storeA.Release(ctx, task.ID); err != nil {
			t.Fatalf("owner Release: %v", err)
		}
		released, err := storeA.Get(ctx, task.ID)
		if err != nil || released.Status != StatusOpen {
			t.Fatalf("Get after Release = %+v, %v; want open", released, err)
		}

		// Heartbeat after release fails with ErrNotOwner.
		if err := storeA.Heartbeat(ctx, task.ID); !errors.Is(err, ErrNotOwner) {
			t.Fatalf("Heartbeat after Release err = %v, want ErrNotOwner", err)
		}

		// Re-claim and verify Close IfAssignee guard + valid Close.
		reclaimed, err := storeA.Claim(ctx, task.ID)
		if err != nil {
			t.Fatalf("re-Claim: %v", err)
		}
		if err := storeA.Close(ctx, task.ID, CloseInput{IfAssignee: "wrong-actor", Reason: "nope"}); !errors.Is(err, ErrLostRace) {
			t.Fatalf("Close with mismatched IfAssignee err = %v, want ErrLostRace", err)
		}
		if err := storeA.Close(ctx, task.ID, CloseInput{IfAssignee: reclaimed.Assignee, Reason: "finished"}); err != nil {
			t.Fatalf("valid Close: %v", err)
		}
		closed, err := storeA.Get(ctx, task.ID)
		if err != nil || closed.Status != StatusClosed {
			t.Fatalf("Get after Close = %+v, %v; want closed", closed, err)
		}
		if err := storeA.Heartbeat(ctx, task.ID); !errors.Is(err, ErrNotOwner) {
			t.Fatalf("Heartbeat on closed task err = %v, want ErrNotOwner", err)
		}
	})

	// 4. Dependencies.
	t.Run("dependencies", func(t *testing.T) {
		blocker, err := storeA.Create(ctx, CreateInput{Title: "Blocker"})
		if err != nil {
			t.Fatalf("Create blocker: %v", err)
		}
		dependent, err := storeA.Create(ctx, CreateInput{Title: "Dependent"})
		if err != nil {
			t.Fatalf("Create dependent: %v", err)
		}

		if caps.Dependencies {
			if err := storeA.AddDependency(ctx, dependent.ID, blocker.ID); err != nil {
				t.Fatalf("AddDependency: %v", err)
			}
			deps, err := storeA.Dependencies(ctx, dependent.ID)
			if err != nil {
				t.Fatalf("Dependencies: %v", err)
			}
			if !slices.ContainsFunc(deps, func(d DependencyRef) bool { return d.ID == blocker.ID }) {
				t.Fatalf("Dependencies = %+v, want %s", deps, blocker.ID)
			}

			// List must hydrate BlockedBy so it matches Dependencies.
			listed, err := storeA.List(ctx, ListQuery{IncludeClosed: true})
			if err != nil {
				t.Fatalf("List while blocked: %v", err)
			}
			depIdx := slices.IndexFunc(listed, func(task Task) bool { return task.ID == dependent.ID })
			if depIdx == -1 {
				t.Fatalf("List missing dependent task %s", dependent.ID)
			}
			if !slices.ContainsFunc(listed[depIdx].BlockedBy, func(d DependencyRef) bool { return d.ID == blocker.ID }) {
				t.Fatalf("List[%s].BlockedBy = %+v, want %s", dependent.ID, listed[depIdx].BlockedBy, blocker.ID)
			}

			// Blocked task is excluded from Ready while blocker is open.
			readyWhileBlocked, err := storeA.Ready(ctx, ListQuery{})
			if err != nil {
				t.Fatalf("Ready while blocked: %v", err)
			}
			if containsTaskID(readyWhileBlocked, dependent.ID) {
				t.Fatalf("Ready unexpectedly included blocked task %s", dependent.ID)
			}

			if err := storeA.RemoveDependency(ctx, dependent.ID, blocker.ID); err != nil {
				t.Fatalf("RemoveDependency: %v", err)
			}
			deps, err = storeA.Dependencies(ctx, dependent.ID)
			if err != nil {
				t.Fatalf("Dependencies after remove: %v", err)
			}
			if slices.ContainsFunc(deps, func(d DependencyRef) bool { return d.ID == blocker.ID }) {
				t.Fatalf("Dependencies still contains %s after RemoveDependency: %+v", blocker.ID, deps)
			}

			listedAfterRemove, err := storeA.List(ctx, ListQuery{IncludeClosed: true})
			if err != nil {
				t.Fatalf("List after RemoveDependency: %v", err)
			}
			depIdx = slices.IndexFunc(listedAfterRemove, func(task Task) bool { return task.ID == dependent.ID })
			if depIdx == -1 {
				t.Fatalf("List after RemoveDependency missing dependent task %s", dependent.ID)
			}
			if slices.ContainsFunc(listedAfterRemove[depIdx].BlockedBy, func(d DependencyRef) bool { return d.ID == blocker.ID }) {
				t.Fatalf("List[%s].BlockedBy still contains %s after RemoveDependency: %+v", dependent.ID, blocker.ID, listedAfterRemove[depIdx].BlockedBy)
			}

			readyAfterUnblock, err := storeA.Ready(ctx, ListQuery{})
			if err != nil {
				t.Fatalf("Ready after unblock: %v", err)
			}
			if !containsTaskID(readyAfterUnblock, dependent.ID) {
				t.Fatalf("Ready missing unblocked task %s", dependent.ID)
			}
		} else {
			if err := storeA.AddDependency(ctx, dependent.ID, blocker.ID); !errors.Is(err, ErrUnsupported) {
				t.Fatalf("AddDependency without cap: got %v, want ErrUnsupported", err)
			}
			if err := storeA.RemoveDependency(ctx, dependent.ID, blocker.ID); !errors.Is(err, ErrUnsupported) {
				t.Fatalf("RemoveDependency without cap: got %v, want ErrUnsupported", err)
			}
		}
	})

	// 5. Labels.
	t.Run("labels", func(t *testing.T) {
		task, err := storeA.Create(ctx, CreateInput{Title: "Labels task", Labels: []string{"initial"}})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}

		if caps.MutableLabels {
			if err := storeA.AddLabel(ctx, task.ID, "added"); err != nil {
				t.Fatalf("AddLabel: %v", err)
			}
			got, err := storeA.Get(ctx, task.ID)
			if err != nil {
				t.Fatalf("Get after AddLabel: %v", err)
			}
			if !slices.Contains(got.Labels, "added") {
				t.Fatalf("Labels after AddLabel = %v, want 'added'", got.Labels)
			}
			if err := storeA.RemoveLabel(ctx, task.ID, "added"); err != nil {
				t.Fatalf("RemoveLabel: %v", err)
			}
			got, err = storeA.Get(ctx, task.ID)
			if err != nil {
				t.Fatalf("Get after RemoveLabel: %v", err)
			}
			if slices.Contains(got.Labels, "added") {
				t.Fatalf("Labels still contains 'added' after RemoveLabel: %v", got.Labels)
			}
		} else {
			if err := storeA.AddLabel(ctx, task.ID, "added"); !errors.Is(err, ErrUnsupported) {
				t.Fatalf("AddLabel without cap: got %v, want ErrUnsupported", err)
			}
			if err := storeA.RemoveLabel(ctx, task.ID, "initial"); !errors.Is(err, ErrUnsupported) {
				t.Fatalf("RemoveLabel without cap: got %v, want ErrUnsupported", err)
			}
		}
	})

	// 6. Comments.
	t.Run("comments", func(t *testing.T) {
		task, err := storeA.Create(ctx, CreateInput{Title: "Comments task"})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}

		const note = "contract verification note"
		if err := storeA.AddComment(ctx, task.ID, note); err != nil {
			t.Fatalf("AddComment: %v", err)
		}

		if caps.ListComments {
			comments, err := storeA.Comments(ctx, task.ID)
			if err != nil {
				t.Fatalf("Comments: %v", err)
			}
			if !slices.ContainsFunc(comments, func(c Comment) bool { return strings.Contains(c.Body, note) }) {
				t.Fatalf("Comments = %+v, want comment containing %q", comments, note)
			}

			// List with IncludeComments: true must populate Task.Comments.
			listed, err := storeA.List(ctx, ListQuery{IncludeClosed: true, IncludeComments: true})
			if err != nil {
				t.Fatalf("List(IncludeComments): %v", err)
			}
			idx := slices.IndexFunc(listed, func(it Task) bool { return it.ID == task.ID })
			if idx == -1 {
				t.Fatalf("List(IncludeComments) missing task %s", task.ID)
			}
			if !slices.ContainsFunc(listed[idx].Comments, func(c Comment) bool { return strings.Contains(c.Body, note) }) {
				t.Fatalf("List(IncludeComments)[%s].Comments = %+v, want comment containing %q", task.ID, listed[idx].Comments, note)
			}

			// Ready with IncludeComments: true must also populate Task.Comments.
			ready, err := storeA.Ready(ctx, ListQuery{IncludeComments: true})
			if err != nil {
				t.Fatalf("Ready(IncludeComments): %v", err)
			}
			rIdx := slices.IndexFunc(ready, func(it Task) bool { return it.ID == task.ID })
			if rIdx == -1 {
				t.Fatalf("Ready(IncludeComments) missing task %s", task.ID)
			}
			if !slices.ContainsFunc(ready[rIdx].Comments, func(c Comment) bool { return strings.Contains(c.Body, note) }) {
				t.Fatalf("Ready(IncludeComments)[%s].Comments = %+v, want comment containing %q", task.ID, ready[rIdx].Comments, note)
			}
		} else {
			if _, err := storeA.Comments(ctx, task.ID); !errors.Is(err, ErrUnsupported) {
				t.Fatalf("Comments without cap: got %v, want ErrUnsupported", err)
			}
			if _, err := storeA.List(ctx, ListQuery{IncludeComments: true}); !errors.Is(err, ErrUnsupported) {
				t.Fatalf("List(IncludeComments) without ListComments cap: got %v, want ErrUnsupported", err)
			}
			if _, err := storeA.Ready(ctx, ListQuery{IncludeComments: true}); !errors.Is(err, ErrUnsupported) {
				t.Fatalf("Ready(IncludeComments) without ListComments cap: got %v, want ErrUnsupported", err)
			}
		}
	})

	// 7. Metadata.
	t.Run("metadata", func(t *testing.T) {
		if caps.Metadata {
			task, err := storeA.Create(ctx, CreateInput{
				Title:    "Metadata task",
				Metadata: map[string]string{"origin": "contract"},
			})
			if err != nil {
				t.Fatalf("Create with metadata: %v", err)
			}
			val, err := storeA.GetMetadata(ctx, task.ID, "origin")
			if err != nil || val != "contract" {
				t.Fatalf("GetMetadata(origin) = (%q, %v), want (%q, nil)", val, err, "contract")
			}
			unset, err := storeA.GetMetadata(ctx, task.ID, "unset_key")
			if err != nil || unset != "" {
				t.Fatalf("GetMetadata(unset_key) = (%q, %v), want (\"\", nil)", unset, err)
			}
			if err := storeA.SetMetadata(ctx, task.ID, "expr", "a=b=c"); err != nil {
				t.Fatalf("SetMetadata(expr): %v", err)
			}
			val, err = storeA.GetMetadata(ctx, task.ID, "expr")
			if err != nil || val != "a=b=c" {
				t.Fatalf("GetMetadata(expr) = (%q, %v), want (%q, nil)", val, err, "a=b=c")
			}

			// ListQuery.Metadata filters matching tasks and excludes non-matches.
			matched, err := storeA.List(ctx, ListQuery{Metadata: map[string]string{"origin": "contract", "expr": "a=b=c"}})
			if err != nil || !containsTaskID(matched, task.ID) {
				t.Fatalf("List(Metadata match) = %+v, %v; want %s", matched, err, task.ID)
			}
			unmatched, err := storeA.List(ctx, ListQuery{Metadata: map[string]string{"origin": "no-such-value"}})
			if err != nil || len(unmatched) != 0 {
				t.Fatalf("List(Metadata mismatch) = %+v, %v; want empty", unmatched, err)
			}
		} else {
			if _, err := storeA.Create(ctx, CreateInput{
				Title:    "Metadata unsupported",
				Metadata: map[string]string{"k": "v"},
			}); !errors.Is(err, ErrUnsupported) {
				t.Fatalf("Create with metadata without cap: got %v, want ErrUnsupported", err)
			}
			task, err := storeA.Create(ctx, CreateInput{Title: "Plain task"})
			if err != nil {
				t.Fatalf("Create plain: %v", err)
			}
			if _, err := storeA.GetMetadata(ctx, task.ID, "k"); !errors.Is(err, ErrUnsupported) {
				t.Fatalf("GetMetadata without cap: got %v, want ErrUnsupported", err)
			}
			if err := storeA.SetMetadata(ctx, task.ID, "k", "v"); !errors.Is(err, ErrUnsupported) {
				t.Fatalf("SetMetadata without cap: got %v, want ErrUnsupported", err)
			}
		}
	})

	// 8. Concurrency & race safety.
	t.Run("concurrency_and_claim_race", func(t *testing.T) {
		const writers = 6
		writerStores := make([]TaskStore, writers)
		for i := 0; i < writers; i++ {
			writerStores[i] = newStore(t, fmt.Sprintf("concurrent-%d", i))
		}

		var wg sync.WaitGroup
		createdIDs := make(chan string, writers)
		errs := make(chan error, writers*4)

		for i := 0; i < writers; i++ {
			wg.Add(1)
			go func(idx int, s TaskStore) {
				defer wg.Done()
				created, err := s.Create(ctx, CreateInput{
					Title:  fmt.Sprintf("Concurrent task %d", idx),
					Labels: []string{"concurrent"},
				})
				if err != nil {
					errs <- fmt.Errorf("create %d: %w", idx, err)
					return
				}
				createdIDs <- created.ID

				if _, err := s.Get(ctx, created.ID); err != nil {
					errs <- fmt.Errorf("get %d: %w", idx, err)
					return
				}
				if _, err := s.List(ctx, ListQuery{Labels: []string{"concurrent"}}); err != nil {
					errs <- fmt.Errorf("list %d: %w", idx, err)
					return
				}
				if _, err := s.Ready(ctx, ListQuery{Labels: []string{"concurrent"}}); err != nil {
					errs <- fmt.Errorf("ready %d: %w", idx, err)
				}
			}(i, writerStores[i])
		}
		wg.Wait()
		close(createdIDs)
		close(errs)
		for err := range errs {
			t.Fatalf("concurrent CRUD failed: %v", err)
		}

		seen := make(map[string]bool, writers)
		for id := range createdIDs {
			if seen[id] {
				t.Fatalf("duplicate task ID created concurrently: %s", id)
			}
			seen[id] = true
		}
		if len(seen) != writers {
			t.Fatalf("created %d unique tasks, want %d", len(seen), writers)
		}

		// Competing Claim goroutines on a shared open task.
		contested, err := storeA.Create(ctx, CreateInput{Title: "Contested claim task"})
		if err != nil {
			t.Fatalf("Create contested task: %v", err)
		}

		const claimers = 6
		racerStores := make([]TaskStore, claimers)
		for i := 0; i < claimers; i++ {
			racerStores[i] = newStore(t, fmt.Sprintf("racer-%d", i))
		}

		startGate := make(chan struct{})
		outcomes := make(chan error, claimers)
		var claimWG sync.WaitGroup
		for i := 0; i < claimers; i++ {
			claimWG.Add(1)
			go func(idx int, s TaskStore) {
				defer claimWG.Done()
				<-startGate
				claimed, err := s.Claim(ctx, contested.ID)
				if err == nil && claimed.Status != StatusInProgress {
					outcomes <- fmt.Errorf("racer %d got status %q on winning claim", idx, claimed.Status)
					return
				}
				outcomes <- err
			}(i, racerStores[i])
		}
		close(startGate)
		claimWG.Wait()
		close(outcomes)

		wins := 0
		for err := range outcomes {
			switch {
			case err == nil:
				wins++
			case errors.Is(err, ErrLostRace):
				// expected loser
			default:
				t.Fatalf("unexpected error in competing Claim: %v", err)
			}
		}
		if wins < 1 {
			t.Fatalf("expected at least 1 winning Claim, got %d", wins)
		}
		if caps.AtomicClaim && wins != 1 {
			t.Fatalf("AtomicClaim adapter produced %d winners for task %s, want exactly 1", wins, contested.ID)
		}
	})

	// 9. Store-level Revisioner contract.
	t.Run("revision", func(t *testing.T) {
		revStore, implements := storeA.(Revisioner)
		if caps.Revision {
			if !implements {
				t.Fatalf("adapter reported Capabilities.Revision=true but %T does not implement Revisioner", storeA)
			}
			rev1, err := revStore.Revision(ctx)
			if err != nil {
				t.Fatalf("Revision initial: %v", err)
			}
			if strings.TrimSpace(rev1) == "" {
				t.Fatal("Revision returned empty token")
			}

			// Read-only List must not spuriously advance Revision.
			if _, err := storeA.List(ctx, ListQuery{IncludeClosed: true}); err != nil {
				t.Fatalf("List during revision check: %v", err)
			}
			revAfterList, err := revStore.Revision(ctx)
			if err != nil {
				t.Fatalf("Revision after List: %v", err)
			}
			if revAfterList != rev1 {
				t.Fatalf("Revision changed across read-only List: before=%q after=%q", rev1, revAfterList)
			}

			// Creating a task must change Revision.
			created, err := storeA.Create(ctx, CreateInput{Title: "Revision probe task"})
			if err != nil {
				t.Fatalf("Create for revision: %v", err)
			}
			revAfterCreate, err := revStore.Revision(ctx)
			if err != nil {
				t.Fatalf("Revision after Create: %v", err)
			}
			if revAfterCreate == rev1 {
				t.Fatalf("Revision did not change after Create: %q", revAfterCreate)
			}

			// Closing a task must change Revision again.
			if err := storeA.Close(ctx, created.ID, CloseInput{Reason: "done"}); err != nil {
				t.Fatalf("Close for revision: %v", err)
			}
			revAfterClose, err := revStore.Revision(ctx)
			if err != nil {
				t.Fatalf("Revision after Close: %v", err)
			}
			if revAfterClose == revAfterCreate {
				t.Fatalf("Revision did not change after Close: %q", revAfterClose)
			}
		} else if implements {
			if _, err := revStore.Revision(ctx); !errors.Is(err, ErrUnsupported) {
				t.Fatalf("Revision with Capabilities.Revision=false = %v, want ErrUnsupported", err)
			}
		}
	})
}

func containsTaskID(tasks []Task, id string) bool {
	return slices.ContainsFunc(tasks, func(t Task) bool { return t.ID == id })
}

func TestContractAdapters(t *testing.T) {
	t.Run("omnigent", func(t *testing.T) {
		srv := httptest.NewServer(newFakeOmnigentServer().handler())
		t.Cleanup(srv.Close)
		runTaskStoreContract(t, func(t *testing.T, actor string) TaskStore {
			t.Helper()
			s, err := Open(Config{Adapter: AdapterOmnigent, Actor: actor, Omnigent: &OmnigentConfig{URL: srv.URL, ProjectID: "proj-1"}})
			if err != nil {
				t.Fatalf("Open omnigent(%s): %v", actor, err)
			}
			return s
		})
	})

	t.Run("br-sqlite", func(t *testing.T) {
		clearTrackerEnv(t)
		dir := t.TempDir()
		statePath := filepath.Join(dir, "br-state.json")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_CONTRACT_CLI_MODE", "br")
		t.Setenv("TASKSTORE_CONTRACT_STATE", statePath)

		runTaskStoreContract(t, func(t *testing.T, actor string) TaskStore {
			t.Helper()
			s, err := Open(Config{
				Adapter: AdapterBRSQLite,
				Path:    dir,
				Binary:  os.Args[0],
				Actor:   actor,
				Timeout: 10 * time.Second,
			})
			if err != nil {
				t.Fatalf("Open br-sqlite(%s): %v", actor, err)
			}
			return s
		})
	})

	t.Run("bd-dolt", func(t *testing.T) {
		clearTrackerEnv(t)
		dir := anchoredTempDir(t)
		statePath := filepath.Join(dir, "bd-state.json")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_CONTRACT_CLI_MODE", "bd")
		t.Setenv("TASKSTORE_CONTRACT_STATE", statePath)

		runTaskStoreContract(t, func(t *testing.T, actor string) TaskStore {
			t.Helper()
			s, err := Open(Config{
				Adapter: AdapterBDDolt,
				Path:    dir,
				Binary:  os.Args[0],
				Actor:   actor,
				Timeout: 10 * time.Second,
			})
			if err != nil {
				t.Fatalf("Open bd-dolt(%s): %v", actor, err)
			}
			return s
		})
	})

	t.Run("tk", func(t *testing.T) {
		clearTrackerEnv(t)
		dir := t.TempDir()
		statePath := filepath.Join(dir, "tk-state.json")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
		t.Setenv("TASKSTORE_CONTRACT_CLI_MODE", "tk")
		t.Setenv("TASKSTORE_CONTRACT_STATE", statePath)

		newTK := func(t *testing.T, actor string) TaskStore {
			t.Helper()
			s, err := Open(Config{
				Adapter: AdapterTK,
				Path:    dir,
				Binary:  os.Args[0],
				Actor:   actor,
				Timeout: 10 * time.Second,
			})
			if err != nil {
				t.Fatalf("Open tk(%s): %v", actor, err)
			}
			return s
		}
		runTaskStoreContract(t, newTK)

		// Verify TK.Update supports status transitions via tk status.
		t.Run("update_status", func(t *testing.T) {
			ctx := context.Background()
			s := newTK(t, "actor-a")
			task, err := s.Create(ctx, CreateInput{Title: "Status update ticket"})
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			inProg := StatusInProgress
			updated, err := s.Update(ctx, task.ID, UpdateInput{Status: &inProg})
			if err != nil || updated.Status != StatusInProgress {
				t.Fatalf("Update(Status=in_progress) = %+v, %v", updated, err)
			}
			got, err := s.Get(ctx, task.ID)
			if err != nil || got.Status != StatusInProgress {
				t.Fatalf("Get after Update status = %+v, %v", got, err)
			}
			open := StatusOpen
			reopened, err := s.Update(ctx, task.ID, UpdateInput{Status: &open})
			if err != nil || reopened.Status != StatusOpen {
				t.Fatalf("Update(Status=open) = %+v, %v", reopened, err)
			}
		})
	})

	t.Run("command", func(t *testing.T) {
		dir := t.TempDir()
		statePath := filepath.Join(dir, "cmd-state.json")
		t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")

		runTaskStoreContract(t, func(t *testing.T, actor string) TaskStore {
			t.Helper()
			s, err := Open(Config{
				Adapter: AdapterCommand,
				Path:    dir,
				Command: []string{os.Args[0], commandHelperFlag, "state", statePath},
				Actor:   actor,
				Timeout: 10 * time.Second,
			})
			if err != nil {
				t.Fatalf("Open command(%s): %v", actor, err)
			}
			return s
		})
	})

	t.Run("files", func(t *testing.T) {
		dir := t.TempDir()
		runTaskStoreContract(t, func(t *testing.T, actor string) TaskStore {
			t.Helper()
			s, err := Open(Config{Adapter: AdapterFiles, Path: dir, Actor: actor, Timeout: 10 * time.Second})
			if err != nil {
				t.Fatalf("Open files(%s): %v", actor, err)
			}
			return s
		})
	})

	t.Run("board-direct", func(t *testing.T) {
		mem := newMemBoardBackend()
		runTaskStoreContract(t, func(t *testing.T, actor string) TaskStore {
			t.Helper()
			s, err := NewBoardWithBackend(mem.forActor(actor), Config{
				Actor: actor,
				Board: &BoardConfig{Channel: "tasks"},
			})
			if err != nil {
				t.Fatalf("NewBoardWithBackend(%s): %v", actor, err)
			}
			return s
		})
	})

	t.Run("board-http", func(t *testing.T) {
		mem := newMemBoardBackend()
		srv := newFakeBoardHTTPServer(t, mem, "contract-token", "cf-id", "cf-secret")
		t.Cleanup(srv.Close)

		runTaskStoreContract(t, func(t *testing.T, actor string) TaskStore {
			t.Helper()
			s, err := Open(Config{
				Adapter: AdapterBoard,
				Actor:   actor,
				Timeout: 10 * time.Second,
				Board: &BoardConfig{
					URL:                  srv.URL + "/api/board",
					Token:                "contract-token",
					Channel:              "tasks",
					CFAccessClientID:     "cf-id",
					CFAccessClientSecret: "cf-secret",
				},
			})
			if err != nil {
				t.Fatalf("Open board(%s): %v", actor, err)
			}
			return s
		})
	})
}
