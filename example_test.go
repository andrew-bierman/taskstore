package taskstore_test

import (
	"errors"
	"fmt"
	"os"

	"github.com/andrew-bierman/taskstore"
)

func ExampleResolveConfig() {
	cfg := taskstore.ResolveConfig(taskstore.Config{
		Actor: "worker-1",
	})
	fmt.Println(cfg.Adapter)
	fmt.Println(cfg.Path)
	fmt.Println(cfg.Timeout)
	// Output:
	// br-sqlite
	// .
	// 30s
}

func ExampleLostRaceError() {
	err := fmt.Errorf("claim task: %w", &taskstore.LostRaceError{
		ID:    "ts-42",
		Owner: "worker-b",
	})
	fmt.Println("lost race:", errors.Is(err, taskstore.ErrLostRace))
	var lost *taskstore.LostRaceError
	if errors.As(err, &lost) {
		fmt.Println("holder:", lost.Owner)
	}
	// Output:
	// lost race: true
	// holder: worker-b
}

func ExampleOpen() {
	// Unknown adapter kinds fail with ErrInvalidConfig.
	_, err := taskstore.Open(taskstore.Config{
		Adapter: "unknown",
	})
	fmt.Println("invalid config:", errors.Is(err, taskstore.ErrInvalidConfig))

	// Validating a command adapter resolves the executable without invoking it.
	exe, err := os.Executable()
	if err != nil {
		panic(err)
	}
	store, err := taskstore.Open(taskstore.Config{
		Adapter: taskstore.AdapterCommand,
		Command: []string{exe},
		Actor:   "worker-1",
	})
	if err != nil {
		panic(err)
	}
	fmt.Printf("opened: %T\n", store)
	// Output:
	// invalid config: true
	// opened: *taskstore.Command
}

func ExampleNewBoard() {
	store, err := taskstore.NewBoard(taskstore.Config{
		Actor: "worker-1",
		Board: &taskstore.BoardConfig{
			URL:     "https://board.example.com/api/board",
			Token:   "example-token",
			Channel: "work",
		},
	})
	if err != nil {
		panic(err)
	}
	fmt.Printf("opened: %T\n", store)
	// Output:
	// opened: *taskstore.Board
}
