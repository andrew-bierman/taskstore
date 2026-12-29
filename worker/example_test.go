package worker_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/andrew-bierman/taskstore"
	"github.com/andrew-bierman/taskstore/worker"
)

// This example works through the ready tasks of a br repository until it is
// interrupted. It is compiled but not run, since it needs a tracker.
func ExampleRun() {
	store, err := taskstore.Open(taskstore.Config{
		Adapter: taskstore.AdapterBRSQLite,
		Path:    ".",
		Actor:   "worker-1",
	})
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	err = worker.Run(ctx, store, worker.Options{
		Query:             taskstore.ListQuery{Labels: []string{"agent"}},
		Concurrency:       2,
		HeartbeatInterval: 10 * time.Second,
		Handler: func(ctx context.Context, task taskstore.Task) (string, error) {
			if err := store.AddComment(ctx, task.ID, "Processed by worker"); err != nil {
				return "", fmt.Errorf("comment: %w", err)
			}
			return "completed by worker", nil
		},
		OnEvent: func(e worker.Event) {
			log.Printf("%s %s: %v", e.Kind, e.TaskID, e.Err)
		},
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
