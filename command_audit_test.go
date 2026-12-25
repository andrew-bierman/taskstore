package taskstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// newCommandAuditStore opens a command store whose adapter is a shell script.
func newCommandAuditStore(t *testing.T, script string) *Command {
	t.Helper()
	sh := requireExecAuditShell(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "adapter.sh")
	if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := NewCommand(Config{Adapter: AdapterCommand, Path: dir, Command: []string{sh, path}, Actor: "w", Timeout: 20 * time.Second})
	if err != nil {
		t.Fatalf("NewCommand: %v", err)
	}
	return store
}

func requireCommandAuditResponseError(t *testing.T, op string, err error) {
	t.Helper()
	var aerr *AdapterError
	if !errors.As(err, &aerr) || aerr.Category != "tracker_response" {
		t.Errorf("%s err = %v, want tracker_response AdapterError", op, err)
	}
}

func TestCommandAuditIssueResultsRequireID(t *testing.T) {
	ctx := context.Background()
	for name, body := range map[string]string{
		"omitted": `{"version":1}`,
		"null":    `{"version":1,"result":null}`,
		"empty":   `{"version":1,"result":{}}`,
	} {
		t.Run(name, func(t *testing.T) {
			store := newCommandAuditStore(t, "cat >/dev/null\necho '"+body+"'\n")
			_, err := store.Claim(ctx, "task-1")
			requireCommandAuditResponseError(t, "Claim", err)
			_, err = store.Create(ctx, CreateInput{Title: "x"})
			requireCommandAuditResponseError(t, "Create", err)
			if err := store.Release(ctx, "task-1"); err != nil {
				t.Errorf("Release (no return value): %v", err)
			}
		})
	}
}

func TestCommandAuditListRequiresResult(t *testing.T) {
	ctx := context.Background()
	store := newCommandAuditStore(t, "cat >/dev/null\necho '{\"version\":1}'\n")
	_, err := store.List(ctx, ListQuery{})
	requireCommandAuditResponseError(t, "List", err)
	_, err = store.Get(ctx, "task-1")
	requireCommandAuditResponseError(t, "Get", err)

	null := newCommandAuditStore(t, "cat >/dev/null\necho '{\"version\":1,\"result\":null}'\n")
	if tasks, err := null.List(ctx, ListQuery{}); err != nil || len(tasks) != 0 {
		t.Errorf("null result List = %+v, %v; want empty", tasks, err)
	}
}

func TestCommandAuditRejectsMalformedStdout(t *testing.T) {
	ctx := context.Background()
	for name, out := range map[string]string{
		"nothing":         "",
		"trailing_text":   `{"version":1,"result":{}} debug`,
		"two_objects":     `{"version":1,"result":{}} {"version":1,"result":{}}`,
		"missing_version": `{"result":{}}`,
		"null":            `null`,
	} {
		t.Run(name, func(t *testing.T) {
			store := newCommandAuditStore(t, "cat >/dev/null\nprintf '%s' '"+out+"'\n")
			requireCommandAuditResponseError(t, "Release", store.Release(ctx, "task-1"))
		})
	}
}

// An adapter that commits a claim and leaves a background sync running must
// not have its successful response discarded.
func TestCommandAuditClaimSurvivesBackgroundProcess(t *testing.T) {
	store := newCommandAuditStore(t, `cat >/dev/null
sleep 30 &
echo '{"version":1,"result":{"ID":"task-1","Status":"in_progress","Assignee":"w"}}'
`)
	task, err := store.Claim(context.Background(), "task-1")
	if err != nil || task.ID != "task-1" || task.Status != StatusInProgress {
		t.Fatalf("Claim = %+v, %v; want success", task, err)
	}
}
