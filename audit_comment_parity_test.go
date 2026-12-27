package taskstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// Every adapter rejects a blank comment body with ErrInvalidConfig. The beads
// CLIs and command adapters used to forward it and report success (or an
// opaque CLI error) for a comment that does not exist.
func TestAddCommentBlankBodyRejectedBeforeSubprocess(t *testing.T) {
	sh := requireExecAuditShell(t)
	ctx := context.Background()
	bodies := []string{"", "  ", " \n\t"}

	for _, adapter := range []AdapterKind{AdapterBRSQLite, AdapterBDDolt} {
		t.Run(string(adapter), func(t *testing.T) {
			dir := t.TempDir()
			marker := filepath.Join(dir, "called")
			bin := filepath.Join(dir, "fake")
			script := "#!" + sh + "\n: > " + marker + "\nexit 1\n"
			if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
				t.Fatal(err)
			}
			store, err := Open(Config{Adapter: adapter, Path: dir, Binary: bin, Actor: "w"})
			if err != nil {
				t.Fatal(err)
			}
			for _, body := range bodies {
				if err := store.AddComment(ctx, "x-1", body); !errors.Is(err, ErrInvalidConfig) {
					t.Errorf("AddComment(%q) err = %v, want ErrInvalidConfig", body, err)
				}
			}
			if _, err := os.Stat(marker); err == nil {
				t.Error("blank comment reached the CLI")
			}
		})
	}

	t.Run("command", func(t *testing.T) {
		dir := t.TempDir()
		marker := filepath.Join(dir, "called")
		store := newCommandAuditStore(t, ": > "+marker+"\necho '{\"version\":1,\"result\":{}}'\n")
		for _, body := range bodies {
			if err := store.AddComment(ctx, "x-1", body); !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("AddComment(%q) err = %v, want ErrInvalidConfig", body, err)
			}
		}
		if _, err := os.Stat(marker); err == nil {
			t.Error("blank comment reached the command adapter")
		}
	})
}

// A blank label is refused by every adapter before any subprocess runs; the
// beads CLIs and command adapters used to forward it.
func TestBlankLabelRejectedBeforeSubprocess(t *testing.T) {
	sh := requireExecAuditShell(t)
	ctx := context.Background()

	for _, adapter := range []AdapterKind{AdapterBRSQLite, AdapterBDDolt} {
		t.Run(string(adapter), func(t *testing.T) {
			dir := t.TempDir()
			marker := filepath.Join(dir, "called")
			bin := filepath.Join(dir, "fake")
			script := "#!" + sh + "\n: > " + marker + "\nexit 1\n"
			if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
				t.Fatal(err)
			}
			store, err := Open(Config{Adapter: adapter, Path: dir, Binary: bin, Actor: "w"})
			if err != nil {
				t.Fatal(err)
			}
			for _, label := range []string{"", "  "} {
				if err := store.AddLabel(ctx, "x-1", label); !errors.Is(err, ErrInvalidConfig) {
					t.Errorf("AddLabel(%q) err = %v, want ErrInvalidConfig", label, err)
				}
				if err := store.RemoveLabel(ctx, "x-1", label); !errors.Is(err, ErrInvalidConfig) {
					t.Errorf("RemoveLabel(%q) err = %v, want ErrInvalidConfig", label, err)
				}
			}
			if _, err := os.Stat(marker); err == nil {
				t.Error("blank label reached the CLI")
			}
		})
	}

	t.Run("command", func(t *testing.T) {
		dir := t.TempDir()
		marker := filepath.Join(dir, "called")
		store := newCommandAuditStore(t, ": > "+marker+"\necho '{\"version\":1,\"result\":{}}'\n")
		for _, label := range []string{"", "  "} {
			if err := store.AddLabel(ctx, "x-1", label); !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("AddLabel(%q) err = %v, want ErrInvalidConfig", label, err)
			}
			if err := store.RemoveLabel(ctx, "x-1", label); !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("RemoveLabel(%q) err = %v, want ErrInvalidConfig", label, err)
			}
		}
		if _, err := os.Stat(marker); err == nil {
			t.Error("blank label reached the command adapter")
		}
	})
}
