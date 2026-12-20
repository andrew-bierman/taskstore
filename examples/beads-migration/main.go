// Command beads-migration demonstrates a worker loop migrating from direct
// bd/br CLI wrappers to taskstore's backend-neutral TaskStore interface.
//
// Run against a repository initialized with br (default) or any tracker
// configured in a YAML/JSON file:
//
//	go run ./examples/beads-migration -path /path/to/repo -actor worker-1
//	go run ./examples/beads-migration -config taskstore.yaml
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/andrew-bierman/taskstore"
)

func main() {
	configPath := flag.String("config", "", "optional YAML/JSON config file with a task_store block")
	repoPath := flag.String("path", ".", "path to tracker repository (used when -config is empty)")
	actor := flag.String("actor", "worker-1", "actor name recorded on claims and comments")
	label := flag.String("label", "", "optional label filter for Ready queries")
	flag.Parse()

	cfg, err := loadWorkerConfig(*configPath, *repoPath, *actor)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	store, err := taskstore.Open(cfg)
	if err != nil {
		log.Fatalf("open taskstore (%s): %v", cfg.Adapter, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	caps, err := store.Capabilities(ctx)
	if err != nil {
		log.Fatalf("capabilities: %v", err)
	}
	fmt.Printf("opened adapter=%s actor=%s atomic_claim=%v cross_host_claim=%v\n",
		cfg.Adapter, cfg.Actor, caps.AtomicClaim, caps.CrossHostClaim)

	query := taskstore.ListQuery{Limit: 10}
	if *label != "" {
		query.Labels = []string{*label}
	}

	ready, err := store.Ready(ctx, query)
	if err != nil {
		log.Fatalf("ready: %v", err)
	}
	if len(ready) == 0 {
		fmt.Println("no ready tasks found")
		return
	}

	// Walk ready tasks until this worker wins a claim.
	var claimed taskstore.Task
	var won bool
	for _, candidate := range ready {
		task, err := store.Claim(ctx, candidate.ID)
		if err != nil {
			if errors.Is(err, taskstore.ErrLostRace) {
				var lost *taskstore.LostRaceError
				if errors.As(err, &lost) && lost.Owner != "" {
					fmt.Printf("skipping %s: already claimed by %q\n", lost.ID, lost.Owner)
				} else {
					fmt.Printf("skipping %s: lost claim race\n", candidate.ID)
				}
				continue
			}
			log.Fatalf("claim %s: %v", candidate.ID, err)
		}
		claimed = task
		won = true
		break
	}
	if !won {
		fmt.Println("all ready tasks were claimed by other workers")
		return
	}
	fmt.Printf("claimed %s (%s)\n", claimed.ID, claimed.Title)

	// Optional metadata writes degrade gracefully on adapters like br-sqlite or tk.
	if err := store.SetMetadata(ctx, claimed.ID, "worker_started_at", time.Now().UTC().Format(time.RFC3339)); err != nil && !errors.Is(err, taskstore.ErrUnsupported) {
		log.Printf("set metadata on %s: %v", claimed.ID, err)
	}

	// Verify ownership before doing work (or periodically during long-running jobs).
	if err := store.Heartbeat(ctx, claimed.ID); err != nil {
		if errors.Is(err, taskstore.ErrNotOwner) {
			log.Fatalf("lost ownership of %s before completion: %v", claimed.ID, err)
		}
		log.Fatalf("heartbeat %s: %v", claimed.ID, err)
	}

	if err := store.AddComment(ctx, claimed.ID, "Processed by worker"); err != nil {
		relCtx, relCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		if relErr := store.Release(relCtx, claimed.ID); relErr != nil {
			log.Printf("release %s after comment failure: %v", claimed.ID, relErr)
		}
		relCancel()
		log.Fatalf("add comment on %s: %v", claimed.ID, err)
	}

	// Guard Close with claimed.Assignee so a stale worker never closes another
	// worker's task, while remaining compatible with adapters like tk where
	// Claim leaves Assignee empty.
	if err := store.Close(ctx, claimed.ID, taskstore.CloseInput{
		Reason:     "completed by worker",
		IfAssignee: claimed.Assignee,
	}); err != nil {
		log.Fatalf("close %s: %v", claimed.ID, err)
	}
	fmt.Printf("closed %s\n", claimed.ID)
}

func loadWorkerConfig(configPath, repoPath, actor string) (taskstore.Config, error) {
	if configPath != "" {
		return taskstore.LoadConfig(configPath)
	}
	// Start on Beads with zero storage migration: AdapterBRSQLite (default)
	// or AdapterBDDolt work directly against an existing .beads/ repository.
	return taskstore.Config{
		Adapter: taskstore.AdapterBRSQLite,
		Path:    repoPath,
		Actor:   actor,
		Timeout: 15 * time.Second,
	}, nil
}
