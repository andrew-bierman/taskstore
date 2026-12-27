package taskstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A blank title is rejected on Create and by the omnigent and ghprojects
// Update; the br, bd and command adapters must reject it before running
// anything instead of blanking the task.
func TestUpdateRejectsBlankTitleBeforeSpawning(t *testing.T) {
	ctx := context.Background()
	blank := "  "

	t.Run("br", func(t *testing.T) {
		logPath := fakeCLIEnv(t, "br")
		store, err := NewBRSQLite(Config{Adapter: AdapterBRSQLite, Path: t.TempDir(), Binary: os.Args[0], Timeout: 10 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		_, err = store.Update(ctx, "br-1", UpdateInput{Title: &blank})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Update blank title err = %v, want ErrInvalidConfig", err)
		}
		if calls := readFakeCLILog(t, logPath); len(calls) != 0 {
			t.Fatalf("br was run: %v", calls)
		}
	})

	t.Run("bd", func(t *testing.T) {
		logPath := fakeCLIEnv(t, "bd")
		store, err := NewBDDolt(Config{Adapter: AdapterBDDolt, Path: t.TempDir(), Binary: os.Args[0], Timeout: 10 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		_, err = store.Update(ctx, "bd-1", UpdateInput{Title: &blank})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Update blank title err = %v, want ErrInvalidConfig", err)
		}
		if calls := readFakeCLILog(t, logPath); len(calls) != 0 {
			t.Fatalf("bd was run: %v", calls)
		}
	})

	t.Run("command", func(t *testing.T) {
		marker := filepath.Join(t.TempDir(), "ran")
		store := newCommandAuditStore(t, "cat >/dev/null\ntouch '"+marker+"'\necho '{\"version\":1,\"result\":[]}'\n")
		_, err := store.Update(ctx, "task-1", UpdateInput{Title: &blank})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Update blank title err = %v, want ErrInvalidConfig", err)
		}
		if _, statErr := os.Stat(marker); statErr == nil {
			t.Fatal("command adapter was run")
		}
	})
}
