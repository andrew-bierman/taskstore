package memstore_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/andrew-bierman/taskstore"
	"github.com/andrew-bierman/taskstore/memstore"
)

func Example() {
	ctx := context.Background()
	store := memstore.New(
		memstore.WithActor("worker-1"),
		memstore.WithIDPrefix("demo-"),
		memstore.WithClock(func() time.Time {
			return time.Date(2026, 1, 2, 15, 4, 5, 0, time.UTC)
		}),
	)

	task, err := store.Create(ctx, taskstore.CreateInput{Title: "Ship release notes"})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(task.ID, task.Status, task.CreatedAt.Format(time.RFC3339))

	if _, err := store.Claim(ctx, task.ID); err != nil {
		log.Fatal(err)
	}

	// Another worker on the same tasks loses the claim.
	_, err = store.As("worker-2").Claim(ctx, task.ID)
	var lost *taskstore.LostRaceError
	if errors.As(err, &lost) {
		fmt.Println("held by", lost.Owner)
	}

	if err := store.Close(ctx, task.ID, taskstore.CloseInput{Reason: "published"}); err != nil {
		log.Fatal(err)
	}
	closed, err := store.Get(ctx, task.ID)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(closed.Status, closed.CloseReason)
	// Output:
	// demo-1 open 2026-01-02T15:04:05Z
	// held by worker-1
	// closed published
}
