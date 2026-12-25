package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// ghpFakeEnv names the state file of the fake gh. The test binary runs itself
// as that gh, so these tests cover the whole subprocess path without a shell.
const ghpFakeEnv = "TASKSTORE_GHP_AUDIT_STATE"

func init() {
	if path := os.Getenv(ghpFakeEnv); path != "" {
		os.Exit(ghpFakeMain(path))
	}
}

type ghpField struct {
	ID, Name string
	Options  [][2]string // id, name
}

type ghpItem struct {
	ID, Kind, Title, Body, State, Option string
	Number                               int
	Assignees, Labels, Comments          []string
}

type ghpState struct {
	Fields []ghpField
	Items  []*ghpItem
	Log    []string
	// RacingBody is written to a draft right after it is read, as if someone
	// edited it on github.com.
	RacingBody string
	// MoveFirst moves the first card to the end after the first list page.
	MoveFirst bool
	// Deny fails the named mutation with a FORBIDDEN error.
	Deny string
}

func (s *ghpState) item(id string) *ghpItem {
	for _, it := range s.Items {
		if it.ID == id || "C_"+it.ID == id {
			return it
		}
	}
	return nil
}

func ghpFakeMain(path string) int {
	raw, err := os.ReadFile(path)
	if err != nil {
		panic(err)
	}
	var st ghpState
	if err := json.Unmarshal(raw, &st); err != nil {
		panic(err)
	}
	stdin, _ := io.ReadAll(os.Stdin)
	body, stderr := st.serve(os.Args[1:], stdin)
	raw, _ = json.Marshal(st)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		panic(err)
	}
	out, _ := json.Marshal(body)
	// gh colors JSON when either variable is set, even into a pipe.
	if v := os.Getenv("CLICOLOR_FORCE"); (v != "" && v != "0") || os.Getenv("GH_FORCE_TTY") != "" {
		out = []byte("\x1b[1;37m" + string(out[:1]) + "\x1b[m" + string(out[1:]))
	}
	_, _ = os.Stdout.Write(out)
	if stderr != "" {
		fmt.Fprintln(os.Stderr, "gh: "+stderr)
		return 1
	}
	return 0
}

type ghpObj = map[string]any

func ghpGraphQLError(kind, msg string) (any, string) {
	return ghpObj{"data": nil, "errors": []ghpObj{{"type": kind, "message": msg}}}, msg
}

func ghpFirst(query, connection string) int {
	m := regexp.MustCompile(connection + `\(first: (\d+)\)`).FindStringSubmatch(query)
	if m == nil {
		return 0
	}
	n, _ := strconv.Atoi(m[1])
	return n
}

func (s *ghpState) node(it *ghpItem, query string) ghpObj {
	var values []ghpObj
	for _, f := range s.Fields {
		if len(f.Options) == 0 {
			values = append(values, ghpObj{})
		}
		for _, o := range f.Options {
			if o[0] == it.Option {
				values = append(values, ghpObj{"name": o[1], "optionId": o[0], "field": ghpObj{"id": f.ID, "name": f.Name}})
			}
		}
	}
	values = values[:min(len(values), ghpFirst(query, "fieldValues"))]
	logins, labels := []ghpObj{}, []ghpObj{}
	for _, a := range it.Assignees {
		logins = append(logins, ghpObj{"login": a})
	}
	for _, l := range it.Labels {
		labels = append(labels, ghpObj{"id": l, "name": l})
	}
	content := ghpObj{"__typename": it.Kind, "id": "C_" + it.ID, "title": it.Title, "body": it.Body,
		"assignees": ghpObj{"nodes": logins}}
	if it.Kind != "DraftIssue" {
		content["number"], content["state"] = it.Number, it.State
		content["repository"] = ghpObj{"nameWithOwner": "acme/repo"}
		content["labels"] = ghpObj{"nodes": labels}
		content["comments"] = ghpObj{"totalCount": len(it.Comments)}
	}
	return ghpObj{"id": it.ID, "type": "ISSUE", "project": ghpObj{"id": "PVT"},
		"createdAt": "2026-12-20T00:00:00Z", "fieldValues": ghpObj{"nodes": values}, "content": content}
}

func (s *ghpState) serve(args []string, stdin []byte) (any, string) {
	// Nothing user-supplied may travel in argv, where gh reads "@file".
	if len(args) < 4 || args[0] != "api" || args[len(args)-2] != "--input" && args[len(args)-1] != "DELETE" {
		return nil, fmt.Sprintf("unexpected arguments %q", args)
	}
	if args[1] != "graphql" {
		return s.rest(args[1], args[3], stdin)
	}
	var req ghProjectsGraphQLRequest
	if err := json.Unmarshal(stdin, &req); err != nil {
		return nil, err.Error()
	}
	str := func(k string) string { v, _ := req.Variables[k].(string); return v }
	has := func(sub string) bool { return strings.Contains(req.Query, sub) }
	if s.Deny != "" && has(s.Deny+"(") {
		s.Log = append(s.Log, "denied "+s.Deny)
		return ghpGraphQLError("FORBIDDEN", "bot does not have the correct permissions to execute `"+s.Deny+"`")
	}
	data := ghpObj{}
	switch {
	case has("organization(login"):
		return ghpGraphQLError("NOT_FOUND", "Could not resolve to an Organization with the login of 'acme'.")
	case has("user(login"):
		var nodes []ghpObj
		for _, f := range s.Fields {
			n := ghpObj{"__typename": "ProjectV2Field"}
			if len(f.Options) > 0 {
				opts := []ghpObj{}
				for _, o := range f.Options {
					opts = append(opts, ghpObj{"id": o[0], "name": o[1]})
				}
				n = ghpObj{"__typename": "ProjectV2SingleSelectField", "id": f.ID, "name": f.Name, "options": opts}
			}
			nodes = append(nodes, n)
		}
		nodes = nodes[:min(len(nodes), ghpFirst(req.Query, "fields"))]
		data["user"] = ghpObj{"projectV2": ghpObj{"id": "PVT", "fields": ghpObj{"nodes": nodes}}}
	case has("items(first: $first"):
		start, first := 0, int(req.Variables["first"].(float64))
		if after := str("after"); after != "" {
			start = 1 + slices.IndexFunc(s.Items, func(it *ghpItem) bool { return it.ID == after })
		}
		end := min(len(s.Items), start+first)
		nodes := []ghpObj{}
		for _, it := range s.Items[start:end] {
			nodes = append(nodes, s.node(it, req.Query))
		}
		page := ghpObj{"hasNextPage": end < len(s.Items), "endCursor": s.Items[end-1].ID}
		if s.MoveFirst {
			s.MoveFirst = false
			s.Items = append(s.Items[1:], s.Items[0])
		}
		data["node"] = ghpObj{"items": ghpObj{"pageInfo": page, "nodes": nodes}}
	case has("... on ProjectV2Item {"):
		it := s.item(str("id"))
		if it == nil {
			return ghpGraphQLError("NOT_FOUND", "Could not resolve to a node with the global id of '"+str("id")+"'")
		}
		data["node"] = s.node(it, req.Query)
		if s.RacingBody != "" {
			it.Body, s.RacingBody = s.RacingBody, ""
		}
	case has("comments(first: $first"):
		it := s.item(str("id"))
		start, _ := strconv.Atoi(str("after"))
		end := min(len(it.Comments), start+int(req.Variables["first"].(float64)))
		nodes := []ghpObj{}
		for i, c := range it.Comments[start:end] {
			nodes = append(nodes, ghpObj{"id": strconv.Itoa(start + i), "body": c, "createdAt": "2026-12-20T00:00:00Z"})
		}
		data["node"] = ghpObj{"comments": ghpObj{"nodes": nodes,
			"pageInfo": ghpObj{"hasNextPage": end < len(it.Comments), "endCursor": strconv.Itoa(end)}}}
	case has("addProjectV2ItemById("):
		it := s.item(str("contentId"))
		data["addProjectV2ItemById"] = ghpObj{"item": ghpObj{"id": it.ID}}
	case has("addProjectV2DraftIssue("):
		it := &ghpItem{ID: fmt.Sprintf("PVTI_%d", len(s.Items)+1), Kind: "DraftIssue", Title: str("title"), Body: str("body")}
		s.Items = append(s.Items, it)
		data["addProjectV2DraftIssue"] = ghpObj{"projectItem": ghpObj{"id": it.ID}}
	case has("updateProjectV2ItemFieldValue("):
		for _, f := range s.Fields {
			for _, o := range f.Options {
				if f.ID == str("fieldId") && o[0] == str("optionId") {
					s.item(str("itemId")).Option = o[0]
					return ghpObj{"data": data}, ""
				}
			}
		}
		return ghpGraphQLError("VALIDATION", "The single select option Id does not belong to the field")
	case has("updateIssue("), has("updateProjectV2DraftIssue("):
		it := s.item(str("id"))
		if v, ok := req.Variables["title"].(string); ok {
			it.Title = v
		}
		if v, ok := req.Variables["body"].(string); ok {
			it.Body = v
		}
	case has("closeIssue("):
		s.item(str("id")).State = "CLOSED"
	case has("reopenIssue("):
		s.item(str("id")).State = "OPEN"
	case has("addComment("):
		it := s.item(str("subjectId"))
		it.Comments = append(it.Comments, str("body"))
	default:
		return ghpGraphQLError("", "unknown operation "+req.Query)
	}
	return ghpObj{"data": data}, ""
}

func (s *ghpState) rest(endpoint, method string, stdin []byte) (any, string) {
	var in struct {
		Title, Body       string
		Labels, Assignees []string
	}
	_ = json.Unmarshal(stdin, &in)
	s.Log = append(s.Log, method+" "+endpoint)
	if endpoint == "repos/acme/repo/issues" && method == "POST" {
		n := len(s.Items) + 1
		it := &ghpItem{ID: fmt.Sprintf("PVTI_%d", n), Kind: "Issue", State: "OPEN", Number: n,
			Title: in.Title, Body: in.Body, Labels: in.Labels, Assignees: in.Assignees}
		s.Items = append(s.Items, it)
		return ghpObj{"node_id": "C_" + it.ID, "html_url": fmt.Sprintf("https://github.com/acme/repo/issues/%d", n)}, ""
	}
	num, rest, _ := strings.Cut(strings.TrimPrefix(endpoint, "repos/acme/repo/issues/"), "/")
	i := slices.IndexFunc(s.Items, func(it *ghpItem) bool { return strconv.Itoa(it.Number) == num })
	if i < 0 {
		return ghpObj{"message": "Not Found"}, "Not Found (HTTP 404)"
	}
	it := s.Items[i]
	switch {
	case method == "PATCH" && rest == "":
		it.Assignees = in.Assignees
	case method == "DELETE" && rest == "assignees":
		it.Assignees = slices.DeleteFunc(it.Assignees, func(a string) bool { return slices.Contains(in.Assignees, a) })
	case method == "POST" && rest == "labels":
		it.Labels = append(it.Labels, in.Labels...)
	default:
		return ghpObj{"message": "Not Found"}, "Not Found (HTTP 404)"
	}
	return ghpObj{}, ""
}

type ghpFake struct {
	t    *testing.T
	path string
}

func (f ghpFake) read() ghpState {
	f.t.Helper()
	raw, err := os.ReadFile(f.path)
	var st ghpState
	if err == nil {
		err = json.Unmarshal(raw, &st)
	}
	if err != nil {
		f.t.Fatal(err)
	}
	return st
}

func (f ghpFake) edit(change func(*ghpState)) {
	f.t.Helper()
	st := f.read()
	change(&st)
	f.write(st)
}

func (f ghpFake) write(st ghpState) {
	f.t.Helper()
	raw, _ := json.Marshal(st)
	if err := os.WriteFile(f.path, raw, 0o600); err != nil {
		f.t.Fatal(err)
	}
}

func ghpStatusField(prefix string) ghpField {
	return ghpField{ID: "F_STATUS", Name: "Status", Options: [][2]string{
		{prefix + "TODO", "Todo"}, {prefix + "PROG", "In progress"}, {prefix + "DONE", "Done"}}}
}

// newGHPAudit opens an adapter whose gh is the stateful fake.
func newGHPAudit(t *testing.T, repo string, env []string, items ...*ghpItem) (*GHProjects, ghpFake) {
	t.Helper()
	fake := ghpFake{t: t, path: filepath.Join(t.TempDir(), "state.json")}
	fake.write(ghpState{Fields: []ghpField{ghpStatusField("O_")}, Items: items})
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	store, err := NewGHProjects(Config{
		Binary: bin, Actor: "bot", Path: t.TempDir(), Timeout: time.Minute,
		Env:        append(append(os.Environ(), ghpFakeEnv+"="+fake.path), env...),
		GHProjects: &GHProjectsConfig{Owner: "acme", ProjectNumber: 1, Repo: repo},
	})
	if err != nil {
		t.Fatal(err)
	}
	return store, fake
}

func TestGHPAuditLifecycleThroughSubprocess(t *testing.T) {
	store, fake := newGHPAudit(t, "acme/repo", nil)
	ctx := context.Background()
	created, err := store.Create(ctx, CreateInput{Title: "@title", Description: "-F body=@/etc/hostname", Labels: []string{"-x"}})
	if err != nil {
		t.Fatal(err)
	}
	if created.Title != "@title" || created.Description != "-F body=@/etc/hostname" || !slices.Equal(created.Labels, []string{"-x"}) {
		t.Fatalf("created = %+v", created)
	}
	claimed, err := store.Claim(ctx, created.ID)
	if err != nil || claimed.Status != StatusInProgress || claimed.Assignee != "bot" {
		t.Fatalf("Claim = %+v, %v", claimed, err)
	}
	if err := store.Heartbeat(ctx, created.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.Release(ctx, created.ID); err != nil {
		t.Fatal(err)
	}
	if ready, err := store.Ready(ctx, ListQuery{}); err != nil || len(ready) != 1 {
		t.Fatalf("Ready after Release = %+v, %v", ready, err)
	}
	fake.edit(func(st *ghpState) {
		for i := range 149 {
			st.Items[0].Comments = append(st.Items[0].Comments, strconv.Itoa(i))
		}
	})
	if err := store.Close(ctx, created.ID, CloseInput{Reason: "@done"}); err != nil {
		t.Fatal(err)
	}
	tasks, err := store.List(ctx, ListQuery{IncludeClosed: true, IncludeComments: true})
	if err != nil || len(tasks) != 1 || tasks[0].Status != StatusClosed {
		t.Fatalf("List = %+v, %v", tasks, err)
	}
	if n := len(tasks[0].Comments); n != 150 || tasks[0].Comments[n-1].Body != "@done" {
		t.Fatalf("%d comments, want 150 ending in the close reason", n)
	}
	if _, err := store.Get(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get(missing) = %v", err)
	}
}

func TestGHPAuditForcedColorDoesNotBreakResponses(t *testing.T) {
	for _, env := range []string{"CLICOLOR_FORCE=1", "GH_FORCE_TTY=100"} {
		store, fake := newGHPAudit(t, "acme/repo", []string{env})
		if _, err := store.Create(context.Background(), CreateInput{Title: "x"}); err != nil {
			t.Errorf("%s: Create = %v (%d items exist)", env, err, len(fake.read().Items))
		}
	}
}

func TestGHPAuditGraphQLErrorTypeSurvivesNonZeroExit(t *testing.T) {
	store, fake := newGHPAudit(t, "", nil, &ghpItem{ID: "PVTI_1", Kind: "DraftIssue", Title: "a"})
	fake.edit(func(st *ghpState) { st.Deny = "updateProjectV2DraftIssue" })
	title := "b"
	if _, err := store.Update(context.Background(), "PVTI_1", UpdateInput{Title: &title}); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("Update = %v, want ErrNotOwner for a FORBIDDEN error", err)
	}
}

func TestGHPAuditDraftTitleUpdateKeepsConcurrentBodyEdit(t *testing.T) {
	store, fake := newGHPAudit(t, "", nil, &ghpItem{ID: "PVTI_1", Kind: "DraftIssue", Title: "a", Body: "old"})
	fake.edit(func(st *ghpState) { st.RacingBody = "written by a human" })
	title := "b"
	got, err := store.Update(context.Background(), "PVTI_1", UpdateInput{Title: &title})
	if err != nil {
		t.Fatal(err)
	}
	if got.Title != "b" || got.Description != "written by a human" {
		t.Fatalf("got %q / %q; the title update overwrote the body", got.Title, got.Description)
	}
}

// Editing a field's options through the API gives every option a new ID.
func TestGHPAuditRecreatedOptionIDs(t *testing.T) {
	store, fake := newGHPAudit(t, "acme/repo", nil)
	ctx := context.Background()
	if _, err := store.Capabilities(ctx); err != nil {
		t.Fatal(err)
	}
	fake.edit(func(st *ghpState) { st.Fields = []ghpField{ghpStatusField("NEW_")} })
	created, err := store.Create(ctx, CreateInput{Title: "x"})
	if err != nil {
		t.Fatalf("Create with stale option ids = %v", err)
	}
	if created.State != "Todo" || len(fake.read().Items) != 1 {
		t.Fatalf("created = %+v", created)
	}
	// A failure that fresh metadata cannot fix is reported once, unretried.
	fake.edit(func(st *ghpState) { st.Deny = "updateProjectV2ItemFieldValue" })
	if err := store.Close(ctx, created.ID, CloseInput{}); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("Close = %v, want ErrNotOwner", err)
	}
	denied := 0
	for _, line := range fake.read().Log {
		if strings.HasPrefix(line, "denied") {
			denied++
		}
	}
	if denied != 1 {
		t.Fatalf("denied write attempted %d times, want 1", denied)
	}
}

func TestGHPAuditReleaseKeepsCoAssignees(t *testing.T) {
	store, fake := newGHPAudit(t, "", nil, &ghpItem{ID: "PVTI_1", Kind: "Issue", State: "OPEN", Number: 1,
		Title: "a", Option: "O_PROG", Assignees: []string{"Bot", "reviewer"}})
	if err := store.Release(context.Background(), "PVTI_1"); err != nil {
		t.Fatal(err)
	}
	if got := fake.read().Items[0]; !slices.Equal(got.Assignees, []string{"reviewer"}) || got.Option != "O_TODO" {
		t.Fatalf("after Release: assignees = %q, option = %q", got.Assignees, got.Option)
	}
}

func TestGHPAuditListPagesAndDropsMovedDuplicates(t *testing.T) {
	var items []*ghpItem
	for i := range 230 {
		items = append(items, &ghpItem{ID: fmt.Sprintf("PVTI_%d", i), Kind: "DraftIssue", Title: strconv.Itoa(i), Option: "O_TODO"})
	}
	store, fake := newGHPAudit(t, "", nil, items...)
	fake.edit(func(st *ghpState) { st.MoveFirst = true })
	tasks, err := store.Ready(context.Background(), ListQuery{})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	for _, task := range tasks {
		seen[task.ID]++
	}
	if len(seen) != 230 || len(tasks) != 230 {
		t.Fatalf("Ready returned %d tasks, %d distinct; want 230 of each (first card listed %d times)", len(tasks), len(seen), seen["PVTI_0"])
	}
}

func TestGHPAuditStatusFieldPastTheFiftieth(t *testing.T) {
	store, fake := newGHPAudit(t, "", nil, &ghpItem{ID: "PVTI_1", Kind: "DraftIssue", Title: "a", Option: "O_DONE"})
	fake.edit(func(st *ghpState) {
		var fields []ghpField
		for i := range 55 {
			fields = append(fields, ghpField{ID: fmt.Sprint(i), Name: fmt.Sprint("text ", i)})
		}
		st.Fields = append(fields, st.Fields...)
	})
	ctx := context.Background()
	if got, err := store.Get(ctx, "PVTI_1"); err != nil || got.Status != StatusClosed {
		t.Errorf("Get = %q, %v; want the Done card closed", got.Status, err)
	}
	if created, err := store.Create(ctx, CreateInput{Title: "x"}); err != nil || created.State != "Todo" {
		t.Errorf("Create = %q, %v; want the status written", created.State, err)
	}
}
