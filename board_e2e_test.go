package taskstore

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

type boardLocalServerInfo struct {
	URL   string `json:"url"`
	Token string `json:"token"`
}

func startRealBoardLocalServer(t *testing.T, cfID, cfSecret string) boardLocalServerInfo {
	t.Helper()

	nodeBin := requireBinary(t, "node")
	serverDir := filepath.Join("testdata", "board-local-server")
	serverScript := filepath.Join(serverDir, "server.mjs")

	pkgDir := os.Getenv("TASKSTORE_BOARD_PKG_DIR")
	if pkgDir == "" {
		localMod := filepath.Join(serverDir, "node_modules", "@vercel", "board")
		if _, err := os.Stat(localMod); err != nil {
			if os.Getenv("CI") != "" {
				t.Fatalf("@vercel/board not installed in %s: %v", localMod, err)
			}
			t.Skipf("@vercel/board not installed in %s (run npm install in %s or set TASKSTORE_BOARD_PKG_DIR)", localMod, serverDir)
		}
	}

	serverCtx, serverCancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(serverCtx, nodeBin, serverScript)
	env := append(os.Environ(),
		"BOARD_TEST_TOKEN=taskstore-e2e-token",
	)
	if cfID != "" {
		env = append(env,
			"BOARD_TEST_CF_ACCESS_CLIENT_ID="+cfID,
			"BOARD_TEST_CF_ACCESS_CLIENT_SECRET="+cfSecret,
		)
	}
	cmd.Env = env

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		serverCancel()
		t.Fatalf("stdout pipe: %v", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	configureProcessGroup(cmd)
	cmd.WaitDelay = time.Second

	if err := cmd.Start(); err != nil {
		serverCancel()
		t.Fatalf("start @vercel/board local server: %v", err)
	}
	t.Cleanup(func() {
		serverCancel()
		_ = killProcessGroup(cmd)
		_ = cmd.Wait()
	})

	lineCh := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		if scanner.Scan() {
			lineCh <- scanner.Text()
			return
		}
		if err := scanner.Err(); err != nil {
			errCh <- err
			return
		}
		errCh <- errors.New("server closed stdout before printing listen address")
	}()

	select {
	case line := <-lineCh:
		var info boardLocalServerInfo
		if err := json.Unmarshal([]byte(line), &info); err != nil {
			t.Fatalf("parse server info %q: %v\nstderr: %s", line, err, stderr.String())
		}
		return info
	case err := <-errCh:
		t.Fatalf("@vercel/board local server failed to start: %v\nstderr: %s", err, stderr.String())
	case <-time.After(15 * time.Second):
		t.Fatalf("timed out waiting for @vercel/board local server\nstderr: %s", stderr.String())
	}
	return boardLocalServerInfo{}
}

func TestE2EBoardLocalBackend(t *testing.T) {
	const (
		cfID     = "e2e-cf-client-id"
		cfSecret = "e2e-cf-client-secret"
	)
	info := startRealBoardLocalServer(t, cfID, cfSecret)

	// Run the entire TaskStore contract suite (CRUD, ownership, deps, labels,
	// comments, metadata, concurrency & atomic claim races) against real @vercel/board 0.87.1.
	t.Run("contract", func(t *testing.T) {
		runTaskStoreContract(t, func(t *testing.T, actor string) TaskStore {
			t.Helper()
			s, err := Open(Config{
				Adapter: AdapterBoard,
				Actor:   actor,
				Timeout: 15 * time.Second,
				Board: &BoardConfig{
					URL:                  info.URL,
					Token:                info.Token,
					Channel:              "work",
					Lease:                60 * time.Second,
					CFAccessClientID:     cfID,
					CFAccessClientSecret: cfSecret,
				},
			})
			if err != nil {
				t.Fatalf("Open board(%s): %v", actor, err)
			}
			return s
		})
	})

	// Verify Boardwalk / Cloudflare Access auth rejection when CF headers are omitted.
	t.Run("cf_access_header_enforcement", func(t *testing.T) {
		unauth, err := Open(Config{
			Adapter: AdapterBoard,
			Actor:   "worker-no-cf",
			Timeout: 10 * time.Second,
			Board: &BoardConfig{
				URL:     info.URL,
				Token:   info.Token,
				Channel: "work",
			},
		})
		if err != nil {
			t.Fatalf("Open without CF headers: %v", err)
		}
		if _, err := unauth.Capabilities(context.Background()); err == nil {
			t.Fatal("expected Capabilities to fail when CF Access headers are missing")
		}
	})

	// Verify native key=value labels, dependency auto-readiness on Close, and status transitions.
	t.Run("native_labels_and_dependency_auto_unblock", func(t *testing.T) {
		ctx := context.Background()
		store, err := Open(Config{
			Adapter: AdapterBoard,
			Actor:   "worker-flow",
			Timeout: 15 * time.Second,
			Board: &BoardConfig{
				URL:                  info.URL,
				Token:                info.Token,
				Channel:              "flow",
				Lease:                60 * time.Second,
				CFAccessClientID:     cfID,
				CFAccessClientSecret: cfSecret,
			},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}

		p1 := 1
		blocker, err := store.Create(ctx, CreateInput{
			Title:       "Fix CVE-123",
			Description: "Patch parser and add regression test.",
			Type:        "bug",
			Priority:    &p1,
			Labels:      []string{"step=fix", "urgent"},
			Metadata:    map[string]string{"repo": "acme/web"},
		})
		if err != nil {
			t.Fatalf("Create blocker: %v", err)
		}
		if blocker.Title != "Fix CVE-123" || blocker.Description != "Patch parser and add regression test." ||
			blocker.Priority != 1 || blocker.Type != "bug" ||
			!slices.Contains(blocker.Labels, "step=fix") || !slices.Contains(blocker.Labels, "urgent") {
			t.Fatalf("unexpected blocker: %+v", blocker)
		}

		dependent, err := store.Create(ctx, CreateInput{
			Title:  "Review fix",
			Labels: []string{"step=review"},
		})
		if err != nil {
			t.Fatalf("Create dependent: %v", err)
		}
		if err := store.AddDependency(ctx, dependent.ID, blocker.ID); err != nil {
			t.Fatalf("AddDependency: %v", err)
		}

		waiting, err := store.Get(ctx, dependent.ID)
		if err != nil || waiting.State != "waiting" {
			t.Fatalf("dependent state while blocked = %q (err=%v), want waiting", waiting.State, err)
		}

		// Closing blocker completes it on @vercel/board, automatically readying dependent.
		if err := store.Close(ctx, blocker.ID, CloseInput{Reason: "fixed in abc123"}); err != nil {
			t.Fatalf("Close blocker: %v", err)
		}

		readyDep, err := store.Get(ctx, dependent.ID)
		if err != nil || readyDep.State != "ready" {
			t.Fatalf("dependent state after blocker closed = %q (err=%v), want ready", readyDep.State, err)
		}

		// Block with StatusNeedsHuman and unblock back to StatusOpen.
		needsHuman := StatusNeedsHuman
		blocked, err := store.Update(ctx, dependent.ID, UpdateInput{Status: &needsHuman})
		if err != nil || blocked.Status != StatusNeedsHuman {
			t.Fatalf("Update StatusNeedsHuman = %+v, %v", blocked, err)
		}
		open := StatusOpen
		unblocked, err := store.Update(ctx, dependent.ID, UpdateInput{Status: &open})
		if err != nil || unblocked.Status != StatusOpen {
			t.Fatalf("Update StatusOpen = %+v, %v", unblocked, err)
		}
	})
}
