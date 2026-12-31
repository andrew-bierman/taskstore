package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBRSQLiteHardeningDatabaseErrors(t *testing.T) {
	for _, msg := range []string{
		"SQLITE_READONLY: attempt to write a readonly database",
		"database disk image is malformed",
		"SQLITE_CORRUPT",
		"database not found",
		"WAL file is corrupt",
		"unable to open database file",
	} {
		err := mapBRError(msg, errors.New("exit status 1"))
		var ae *AdapterError
		if !errors.As(err, &ae) || errors.Is(err, ErrNotFound) || errors.Is(err, ErrLostRace) || errors.Is(err, ErrNotOwner) {
			t.Errorf("mapBRError(%q) = %v, want non-not-found AdapterError", msg, err)
		}
	}
	for _, msg := range []string{
		"database is locked",
		"SQLITE_BUSY",
		"SQLITE_LOCKED: database table is locked",
		"failed to acquire write.lock",
	} {
		if !isTransientBRLock(msg) {
			t.Errorf("isTransientBRLock(%q) = false, want true", msg)
		}
	}
	for _, msg := range []string{
		"SQLITE_READONLY: attempt to write a readonly database",
		"database disk image is malformed",
		"database not found",
		"unable to open database file",
	} {
		if isTransientBRLock(msg) {
			t.Errorf("isTransientBRLock(%q) = true, want false", msg)
		}
	}
	if err := mapBRError("issue t-1 not found", errors.New("exit status 3")); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing issue = %v, want ErrNotFound", err)
	}
	if err := mapBRError(`{"error":{"code":"issue_not_found","message":"database not found"}}`, errors.New("x")); !errors.Is(err, ErrNotFound) {
		t.Errorf("structured issue_not_found = %v, want ErrNotFound", err)
	}
}

func TestBRSQLiteHardeningReadOnlyDoesNotRetry(t *testing.T) {
	dir := t.TempDir()
	countFile := filepath.Join(dir, "count")
	t.Setenv("GO_WANT_TASKSTORE_HELPER", "1")
	t.Setenv("TASKSTORE_FAKE_CLI_MODE", "br")
	t.Setenv("TASKSTORE_FAKE_CLI_COUNT_FILE", countFile)
	t.Setenv("TASKSTORE_FAKE_CLI_FAIL_COUNT", "99")
	t.Setenv("TASKSTORE_FAKE_CLI_ERR_MSG", "SQLITE_READONLY: attempt to write a readonly database")
	store, err := NewBRSQLite(Config{Path: dir, Binary: os.Args[0], Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.Get(context.Background(), "t-1")
	var ae *AdapterError
	if !errors.As(err, &ae) || errors.Is(err, ErrNotFound) {
		t.Fatalf("Get readonly = %v, want br_cli AdapterError", err)
	}
	raw, err := os.ReadFile(countFile)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(raw)); got != "1" {
		t.Fatalf("attempts = %q, want 1 (readonly error retried)", got)
	}
}

func TestBRSQLiteHardeningValidationAndCorruptJSONL(t *testing.T) {
	clearTrackerEnv(t)
	dir := t.TempDir()
	store, err := NewBRSQLite(Config{Path: dir, Binary: os.Args[0]})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.List(context.Background(), ListQuery{Limit: -1}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("List negative limit = %v, want ErrInvalidConfig", err)
	}
	if _, err := store.Ready(context.Background(), ListQuery{Limit: -1}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("Ready negative limit = %v, want ErrInvalidConfig", err)
	}
	for _, id := range []string{"", " t1", "t1 ", "t 1", "t1\x00", "--help"} {
		if _, err := store.Get(context.Background(), id); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("Get(%q) = %v, want ErrInvalidConfig", id, err)
		}
	}
	// Path/URL delimiters are valid in br IDs: external: dependency refs
	// such as external:github:owner/repo#123 must pass validation.
	for _, id := range []string{"a/b", "a\\b", "a?b", "a#b", "external:github:owner/repo#123"} {
		if err := validateBeadsID(id); err != nil {
			t.Errorf("validateBeadsID(%q) = %v, want nil", id, err)
		}
	}
	if err := store.AddDependency(context.Background(), "t-1", "external:github:owner/repo#123"); errors.Is(err, ErrInvalidConfig) {
		t.Errorf("AddDependency external ref = %v, want no ErrInvalidConfig", err)
	}
	if err := store.RemoveDependency(context.Background(), "t-1", "external:github:owner/repo#123"); errors.Is(err, ErrInvalidConfig) {
		t.Errorf("RemoveDependency external ref = %v, want no ErrInvalidConfig", err)
	}
	jsonl := filepath.Join(dir, "issues.jsonl")
	content := strings.Join([]string{
		`{"id":"t-good","title":"Good","dependencies":[{"issue_id":"t-good","depends_on_id":"b","type":"blocks"}]}`,
		`{"id":"t-corrupt","title":`,
		`not json at all`,
		`{"id":"b","title":"Blocker"}`,
	}, "\n")
	if err := os.WriteFile(jsonl, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	var malformed rawBeadsMetadata
	if err := json.Unmarshal([]byte(`"not-an-object"`), &malformed); err != nil || malformed != nil {
		t.Fatalf("malformed metadata = %v, %v; want nil metadata and no error", malformed, err)
	}
	var issue rawBeadsIssue
	if err := json.Unmarshal([]byte(`{"id":"t-bad","title":"x","created_at":"not-a-time","metadata":["bad"]}`), &issue); err != nil {
		t.Fatalf("decode malformed metadata issue: %v", err)
	}
	if task := issue.toTask(); task.ID != "t-bad" || task.CreatedAt != nil {
		t.Fatalf("malformed metadata/timestamp task = %+v", task)
	}
	got, err := readBRJSONLDependencies(jsonl, map[string]int{"t-good": 1})
	if err != nil {
		t.Fatalf("readBRJSONLDependencies with corrupt lines: %v", err)
	}
	if refs := got["t-good"]; len(refs) != 1 || refs[0].ID != "b" || refs[0].Title != "Blocker" {
		t.Fatalf("hydrated deps = %+v", refs)
	}
}
