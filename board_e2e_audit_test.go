package taskstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func openBoardAudit(t *testing.T, info boardLocalServerInfo, actor, channel string) *Board {
	t.Helper()
	board, err := NewBoard(Config{
		Actor:   actor,
		Timeout: 30 * time.Second,
		Board:   &BoardConfig{URL: info.URL, Token: info.Token, Channel: channel, Lease: 30 * time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}
	return board
}

// boardAuditProxy forwards to the board and drops the next response, after the
// board handled the request, for each path suffix given to lose.
type boardAuditProxy struct {
	info boardLocalServerInfo
	mu   sync.Mutex
	drop []string
}

func (p *boardAuditProxy) lose(suffixes ...string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.drop = append(p.drop, suffixes...)
}

func (p *boardAuditProxy) takes(path string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	i := slices.IndexFunc(p.drop, func(s string) bool { return strings.HasSuffix(path, s) })
	if i < 0 {
		return false
	}
	p.drop = slices.Delete(p.drop, i, i+1)
	return true
}

func newBoardAuditProxy(t *testing.T, info boardLocalServerInfo) *boardAuditProxy {
	t.Helper()
	target, err := url.Parse(info.URL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: target.Scheme, Host: target.Host})
	p := &boardAuditProxy{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !p.takes(r.URL.Path) {
			proxy.ServeHTTP(w, r)
			return
		}
		rec := httptest.NewRecorder()
		proxy.ServeHTTP(rec, r)
		if rec.Code >= 300 {
			t.Errorf("%s answered %d, want a success to lose", r.URL.Path, rec.Code)
		}
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		_ = conn.Close()
	}))
	t.Cleanup(srv.Close)
	p.info = boardLocalServerInfo{URL: srv.URL + target.Path, Token: info.Token}
	return p
}

func advanceBoardAuditClock(t *testing.T, info boardLocalServerInfo, d time.Duration) {
	t.Helper()
	u, err := url.Parse(info.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(fmt.Sprintf("http://%s/__test/advance?ms=%d", u.Host, d.Milliseconds()), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("advance clock: http %d", resp.StatusCode)
	}
}

// eachBoardAudit runs fn for 0..n-1 on at most workers goroutines and waits.
func eachBoardAudit(workers, n int, fn func(worker, i int)) {
	var next atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := int(next.Add(1)) - 1; i < n; i = int(next.Add(1)) - 1 {
				fn(w, i)
			}
		}()
	}
	wg.Wait()
}

func TestE2EBoardLocalBackendAudit(t *testing.T) {
	t.Setenv("BOARD_TEST_CLOCK", "1")
	info := startRealBoardLocalServer(t, "", "")
	ctx := context.Background()

	t.Run("one_claimer_wins_each_task", func(t *testing.T) {
		const workers, tasks = 6, 12
		stores := make([]*Board, workers)
		for w := range stores {
			stores[w] = openBoardAudit(t, info, fmt.Sprintf("racer-%d", w), "race")
		}
		for i := 0; i < tasks; i++ {
			id := mustCreate(t, stores[0], CreateInput{Title: fmt.Sprintf("race %d", i)}).ID
			errs := make([]error, workers)
			start := make(chan struct{})
			var wg sync.WaitGroup
			for w := range stores {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					_, errs[w] = stores[w].Claim(ctx, id)
				}()
			}
			close(start)
			wg.Wait()
			winner := -1
			for w, err := range errs {
				switch {
				case err == nil && winner >= 0:
					t.Fatalf("task %s claimed by racer-%d and racer-%d", id, winner, w)
				case err == nil:
					winner = w
				case !errors.Is(err, ErrLostRace):
					t.Fatalf("racer-%d: %v, want ErrLostRace", w, err)
				}
			}
			if winner < 0 {
				t.Fatalf("nobody claimed task %s: %v", id, errs)
			}
			for w, store := range stores {
				if w == winner {
					continue
				}
				if err := store.Release(ctx, id); !errors.Is(err, ErrNotOwner) {
					t.Fatalf("loser Release = %v, want ErrNotOwner", err)
				}
				if err := store.Close(ctx, id, CloseInput{}); !errors.Is(err, ErrLostRace) {
					t.Fatalf("loser Close = %v, want ErrLostRace", err)
				}
			}
			if err := stores[winner].Heartbeat(ctx, id); err != nil {
				t.Fatalf("winner Heartbeat: %v", err)
			}
			if err := stores[winner].Close(ctx, id, CloseInput{Reason: fmt.Sprint(winner)}); err != nil {
				t.Fatalf("winner Close: %v", err)
			}
		}
	})

	t.Run("workers_drain_a_queue_once", func(t *testing.T) {
		const workers, tasks = 5, 30
		maker := openBoardAudit(t, info, "maker", "drain")
		eachBoardAudit(4, tasks, func(_, i int) {
			if _, err := maker.Create(ctx, CreateInput{Title: fmt.Sprintf("job %d", i)}); err != nil {
				t.Errorf("Create: %v", err)
			}
		})
		var mu sync.Mutex
		doneBy := map[string][]string{}
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			name := fmt.Sprintf("drainer-%d", w)
			store := openBoardAudit(t, info, name, "drain")
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					ready, err := store.Ready(ctx, ListQuery{Limit: 3})
					if err != nil {
						t.Errorf("Ready: %v", err)
						return
					}
					if len(ready) == 0 {
						return
					}
					for _, task := range ready {
						if _, err := store.Claim(ctx, task.ID); errors.Is(err, ErrLostRace) {
							continue
						} else if err != nil {
							t.Errorf("Claim: %v", err)
							return
						}
						// A heartbeat racing the close must not disturb it.
						beat := make(chan error, 1)
						go func() { beat <- store.Heartbeat(ctx, task.ID) }()
						if err := store.Close(ctx, task.ID, CloseInput{Reason: name}); err != nil {
							t.Errorf("Close: %v", err)
						}
						if err := <-beat; err != nil && !errors.Is(err, ErrNotOwner) {
							t.Errorf("Heartbeat: %v", err)
						}
						if _, held, _ := store.loadClaim(ctx, task.ID); held {
							t.Errorf("task %s: claim still stored after Close", task.ID)
						}
						mu.Lock()
						doneBy[task.ID] = append(doneBy[task.ID], name)
						mu.Unlock()
					}
				}
			}()
		}
		wg.Wait()
		all, err := maker.List(ctx, ListQuery{IncludeClosed: true})
		if err != nil || len(all) != tasks {
			t.Fatalf("List = %d tasks, %v, want %d", len(all), err, tasks)
		}
		for _, task := range all {
			if by := doneBy[task.ID]; len(by) != 1 || task.State != "completed" || task.CloseReason != by[0] {
				t.Errorf("task %s: state %s, result %q, closed by %q", task.ID, task.State, task.CloseReason, by)
			}
		}
	})

	t.Run("expired_lease_is_taken_over", func(t *testing.T) {
		slow, fast := openBoardAudit(t, info, "slow", "lease"), openBoardAudit(t, info, "fast", "lease")
		id := mustCreate(t, slow, CreateInput{Title: "long job"}).ID
		renewed := mustCreate(t, slow, CreateInput{Title: "renewed job"}).ID
		for _, claim := range []string{id, renewed} {
			if _, err := slow.Claim(ctx, claim); err != nil {
				t.Fatal(err)
			}
		}
		advanceBoardAuditClock(t, info, 20*time.Second)
		if err := slow.Heartbeat(ctx, renewed); err != nil {
			t.Fatal(err)
		}
		advanceBoardAuditClock(t, info, 20*time.Second)
		ready, err := fast.Ready(ctx, ListQuery{})
		if err != nil || !containsTaskID(ready, id) || containsTaskID(ready, renewed) {
			t.Fatalf("Ready = %+v, %v, want only the lapsed task %s", ready, err, id)
		}
		if _, err := fast.Claim(ctx, renewed); !errors.Is(err, ErrLostRace) {
			t.Fatalf("Claim of a renewed lease = %v, want ErrLostRace", err)
		}
		if _, err := fast.Claim(ctx, id); err != nil {
			t.Fatalf("Claim of a lapsed lease: %v", err)
		}
		if err := slow.Heartbeat(ctx, id); !errors.Is(err, ErrNotOwner) {
			t.Fatalf("stale Heartbeat = %v, want ErrNotOwner", err)
		}
		if err := slow.Release(ctx, id); !errors.Is(err, ErrNotOwner) {
			t.Fatalf("stale Release = %v, want ErrNotOwner", err)
		}
		if err := slow.Close(ctx, id, CloseInput{}); !errors.Is(err, ErrLostRace) {
			t.Fatalf("stale Close = %v, want ErrLostRace", err)
		}
		if err := fast.Close(ctx, id, CloseInput{}); err != nil {
			t.Fatal(err)
		}
		if err := slow.Close(ctx, renewed, CloseInput{}); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("concurrent_edits_lose_nothing", func(t *testing.T) {
		const writers = 6
		stores := make([]*Board, writers)
		for w := range stores {
			// One owner: the board lets only a message's author edit it.
			stores[w] = openBoardAudit(t, info, "editor", "edits")
		}
		id := mustCreate(t, stores[0], CreateInput{Title: "start", Description: "body", Labels: []string{"keep"}}).ID
		var won atomic.Int64
		eachBoardAudit(writers, writers*4, func(w, i int) {
			tag := fmt.Sprintf("tag-%d", i)
			if err := stores[w].AddLabel(ctx, id, tag); err != nil {
				t.Errorf("AddLabel: %v", err)
			}
			if err := stores[w].SetMetadata(ctx, id, tag, tag); err != nil {
				t.Errorf("SetMetadata: %v", err)
			}
			cur, err := stores[w].Get(ctx, id)
			if err != nil {
				t.Errorf("Get: %v", err)
				return
			}
			desc := cur.Description + "\n" + tag
			switch _, err := stores[w].Update(ctx, id, UpdateInput{Description: &desc}); {
			case err == nil:
				won.Add(1)
			case !errors.Is(err, ErrLostRace):
				t.Errorf("Update: %v, want ErrLostRace", err)
			}
		})
		got, err := stores[0].Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < writers*4; i++ {
			tag := fmt.Sprintf("tag-%d", i)
			if !slices.Contains(got.Labels, tag) || got.Metadata[tag] != tag {
				t.Errorf("lost %s: labels %q", tag, got.Labels)
			}
		}
		if won.Load() == 0 || got.Title != "start" || !slices.Contains(got.Labels, "keep") {
			t.Errorf("won %d edits, task %+v", won.Load(), got)
		}
	})

	t.Run("lost_responses", func(t *testing.T) {
		proxy := newBoardAuditProxy(t, info)
		store := openBoardAudit(t, proxy.info, "flaky", "lost")
		id := mustCreate(t, store, CreateInput{Title: "x"}).ID
		proxy.lose("/claim")
		if _, err := store.Claim(ctx, id); err == nil {
			t.Fatal("Claim hid the lost response")
		}
		if _, err := store.Claim(ctx, id); err != nil {
			t.Fatalf("retried Claim: %v", err)
		}
		proxy.lose("/complete")
		if err := store.Close(ctx, id, CloseInput{Reason: "done"}); err == nil {
			t.Fatal("Close hid the lost response")
		}
		if err := store.Close(ctx, id, CloseInput{Reason: "done"}); err != nil {
			t.Fatalf("retried Close: %v", err)
		}
		// Without a claim, Close takes one; the same must hold.
		id = mustCreate(t, store, CreateInput{Title: "y"}).ID
		proxy.lose("/complete")
		if err := store.Close(ctx, id, CloseInput{}); err == nil {
			t.Fatal("Close hid the lost response")
		}
		if err := store.Close(ctx, id, CloseInput{}); err != nil {
			t.Fatalf("retried Close without a claim: %v", err)
		}
	})

	t.Run("text_and_labels_round_trip", func(t *testing.T) {
		store := openBoardAudit(t, info, "writer", "text")
		desc := "    indented code\n\n- ünï 界 😀 <b> & \"q\"\n  - nested"
		long := strings.Repeat("界", 200)
		task := mustCreate(t, store, CreateInput{
			Title: "título 界", Description: desc,
			Labels: []string{"two words", "UPPER", "a=b=c", "x="}, Metadata: map[string]string{"k": long},
		})
		title := "renamed"
		if _, err := store.Update(ctx, task.ID, UpdateInput{Title: &title}); err != nil {
			t.Fatal(err)
		}
		got, err := store.Get(ctx, task.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Title != title || got.Description != desc || got.Metadata["k"] != long {
			t.Errorf("read back %q, %q, %d metadata bytes", got.Title, got.Description, len(got.Metadata["k"]))
		}
		if want := []string{"UPPER", "a=b=c", "two words", "x="}; !slices.Equal(got.Labels, want) {
			t.Errorf("labels = %q, want %q", got.Labels, want)
		}
		for _, label := range got.Labels {
			if err := store.RemoveLabel(ctx, task.ID, label); err != nil {
				t.Errorf("RemoveLabel(%q): %v", label, err)
			}
		}
		if got, err := store.Get(ctx, task.ID); err != nil || len(got.Labels) != 0 {
			t.Errorf("labels left: %q, %v", got.Labels, err)
		}
	})

	t.Run("unknown_ids_are_not_found", func(t *testing.T) {
		store := openBoardAudit(t, info, "lookup", "ids")
		task := mustCreate(t, store, CreateInput{Title: "x"})
		reply, err := store.backend.PostReply(ctx, task.ID, BoardReplyRequest{Text: "hi"})
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{"99999999", "nope", "0" + task.ID, "a b%2F", reply.ID} {
			calls := map[string]error{
				"Release":     store.Release(ctx, id),
				"Heartbeat":   store.Heartbeat(ctx, id),
				"Close":       store.Close(ctx, id, CloseInput{}),
				"AddLabel":    store.AddLabel(ctx, id, "x"),
				"AddComment":  store.AddComment(ctx, id, "x"),
				"AddDepOn":    store.AddDependency(ctx, id, task.ID),
				"SetMetadata": store.SetMetadata(ctx, id, "k", "v"),
			}
			_, calls["Get"] = store.Get(ctx, id)
			_, calls["Claim"] = store.Claim(ctx, id)
			_, calls["Comments"] = store.Comments(ctx, id)
			for name, err := range calls {
				if !errors.Is(err, ErrNotFound) {
					t.Errorf("%s(%q) = %v, want ErrNotFound", name, id, err)
				}
			}
		}
		if got, err := store.Get(ctx, task.ID); err != nil || got.Status != StatusOpen || len(got.Labels) != 0 {
			t.Errorf("task changed through another id: %+v, %v", got, err)
		}
	})

	t.Run("bad_token_is_reported_without_leaking", func(t *testing.T) {
		bad := info
		bad.Token = "wrong-secret-token"
		_, err := openBoardAudit(t, bad, "x", "work").List(ctx, ListQuery{})
		var apiErr *BoardAPIError
		if !errors.As(err, &apiErr) || apiErr.Status != 401 || strings.Contains(err.Error(), bad.Token) {
			t.Fatalf("List = %v, want a 401 without the token", err)
		}
	})

	t.Run("lists_past_one_page", func(t *testing.T) {
		const extra = boardPageLimit + 20
		store := openBoardAudit(t, info, "pager", "pages")
		eachBoardAudit(8, extra, func(_, i int) {
			if _, err := store.Create(ctx, CreateInput{Title: fmt.Sprintf("task %d", i)}); err != nil {
				t.Errorf("Create: %v", err)
			}
		})
		tasks, err := store.List(ctx, ListQuery{})
		if err != nil || len(tasks) != extra {
			t.Fatalf("List = %d tasks, %v, want %d", len(tasks), err, extra)
		}
		if ready, err := store.Ready(ctx, ListQuery{}); err != nil || len(ready) != extra {
			t.Fatalf("Ready = %d tasks, %v, want %d", len(ready), err, extra)
		}
		id := tasks[0].ID
		eachBoardAudit(8, extra, func(_, i int) {
			if err := store.AddComment(ctx, id, fmt.Sprintf("comment %d", i)); err != nil {
				t.Errorf("AddComment: %v", err)
			}
		})
		comments, err := store.Comments(ctx, id)
		bodies := map[string]bool{}
		for _, c := range comments {
			bodies[c.Body] = true
		}
		if err != nil || len(comments) != extra || len(bodies) != extra {
			t.Fatalf("Comments = %d (%d distinct), %v, want %d", len(comments), len(bodies), err, extra)
		}
	})
}
