package taskstore

import (
	"context"
	"errors"
	"sync"
)

// commentHydrationConcurrency bounds the per-task comment requests HTTP
// adapters without a bulk comment endpoint issue at once while hydrating
// ListQuery.IncludeComments.
const commentHydrationConcurrency = 8

// hydrateCommentsConcurrently fills tasks[i].Comments for every task whose
// reply count in counts is non-zero, calling fetch for at most limit tasks at a
// time. A task that fetch reports as [ErrNotFound] (deleted between the list
// and the fetch) keeps nil comments. The first other error cancels the
// remaining fetches and is returned; tasks then hold whatever comments were
// already fetched.
func hydrateCommentsConcurrently(
	ctx context.Context,
	tasks []Task,
	counts map[string]int,
	limit int,
	fetch func(context.Context, string) ([]Comment, error),
) error {
	if limit < 1 {
		limit = 1
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
		stopped  error
		sem      = make(chan struct{}, limit)
	)
	fail := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}
loop:
	for i := range tasks {
		if counts[tasks[i].ID] == 0 {
			continue
		}
		if err := ctx.Err(); err != nil {
			stopped = err
			break
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			stopped = ctx.Err()
			break loop
		}
		if err := ctx.Err(); err != nil {
			<-sem
			stopped = err
			break
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			comments, err := fetch(ctx, tasks[i].ID)
			if err != nil {
				if !errors.Is(err, ErrNotFound) {
					fail(err)
				}
				return
			}
			// Each goroutine owns a distinct index, so no lock is needed.
			tasks[i].Comments = comments
		}(i)
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	// A caller cancellation that stopped the loop before any fetch failed is
	// still an error: the result would silently miss comments.
	return stopped
}
