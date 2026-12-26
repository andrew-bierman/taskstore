package taskstore

import (
	"context"
	"os"
	"slices"
	"testing"
	"time"
)

// br ready returns only its first 20 issues unless it is told otherwise, the
// same truncation bd ready had at 100. List already passes --limit 0.
func TestBRSQLiteReadyIsNotCapped(t *testing.T) {
	logPath := fakeCLIEnv(t, "br")
	store, err := NewBRSQLite(Config{
		Adapter: AdapterBRSQLite,
		Path:    t.TempDir(),
		Binary:  os.Args[0],
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewBRSQLite: %v", err)
	}
	if _, err := store.Ready(context.Background(), ListQuery{}); err != nil {
		t.Fatalf("Ready: %v", err)
	}
	ready := findFakeCLICall(t, readFakeCLILog(t, logPath), "ready")
	want := []string{"ready", "--limit", "0", "--lock-timeout", "5000", "--json"}
	if !slices.Equal(ready, want) {
		t.Fatalf("br ready argv = %v, want %v", ready, want)
	}
}
