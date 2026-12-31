// Package worker runs a pool of workers on top of any [taskstore.TaskStore]:
// it claims ready tasks, keeps the claims alive, and closes or releases them.
//
// # Usage
//
// [Run] is the whole loop:
//
//	err := worker.Run(ctx, store, worker.Options{
//		Concurrency: 4,
//		Handler: func(ctx context.Context, task taskstore.Task) (string, error) {
//			return "done", doWork(ctx, task)
//		},
//	})
//
// To control the loop yourself, use the parts. Claim a task, keep it alive
// while working under the lease's context, and stop the lease before closing:
//
//	task, err := worker.ClaimNext(ctx, store, taskstore.ListQuery{})
//	// handle err; worker.ErrNoTask means there is nothing to do
//	lease := worker.KeepAlive(ctx, store, task.ID, 10*time.Second, 3)
//	workErr := doWork(lease.Context(), task)
//	lease.Stop()
//	// lease.Err() != nil: the task is no longer yours, do not close it
//
// # Heartbeats
//
// What a heartbeat does depends on the adapter:
//
//   - On a board it renews the claim's lease. Without heartbeats the lease runs
//     out during a long handler and another worker may take the task, so the
//     heartbeat interval must be well below the configured lease.
//   - On an external command adapter it is whatever the command implements.
//   - On the other built-in adapters (br, bd, tk, gh-projects, omnigent) claims
//     never expire and a heartbeat only reads the task again. It still notices
//     when someone else closed, released, or took over the task. tk records no
//     claimant, so there it only notices that the ticket is not in progress.
//
// Because claims on those adapters never expire, a task held by a process that
// was killed, or given up after repeated heartbeat failures, stays in progress
// until someone releases it.
//
// # Delivery
//
// Run is at-least-once. A task is handled again when its handler fails, when
// its result could not be recorded, or when its lease was lost while the
// handler was still running, so handlers should be idempotent. Give every
// process its own Actor: several adapters let the same actor claim a task it
// already holds, and cannot tell two processes sharing one apart.
package worker
